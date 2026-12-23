"""
VoltVibe shared configuration.

Holds broker settings, the MQTT topic namespace, grid constants, node
definitions and the damped game-theory hyper-parameters, plus a few tiny pure
helper functions (best response, damping, price update) that every process
imports so the maths lives in exactly one place.
"""
from __future__ import annotations

import math
import os
import time

import paho.mqtt.client as mqtt

# --------------------------------------------------------------------------- #
# MQTT broker + topic namespace
# --------------------------------------------------------------------------- #
BASE_TOPIC = os.getenv("VOLTVIBE_BASE_TOPIC", "voltvibe/campus_grid_01").strip("/")


def _build_broker_list() -> list[tuple[str, int]]:
    """Broker preference order. Override first choice with VOLTVIBE_BROKER=host[:port]."""
    brokers: list[tuple[str, int]] = []
    custom = os.getenv("VOLTVIBE_BROKER", "").strip()
    if custom:
        host, _, port = custom.partition(":")
        brokers.append((host, int(port) if port else 1883))
    brokers += [
        ("broker.emqx.io", 1883),
        ("broker.hivemq.com", 1883),
        ("localhost", 1883),
    ]
    unique: list[tuple[str, int]] = []
    for b in brokers:
        if b not in unique:
            unique.append(b)
    return unique


BROKERS = _build_broker_list()
MQTT_KEEPALIVE_S = 30

TOPIC_SOLAR = f"{BASE_TOPIC}/control/solar_factor"
TOPIC_MARKET_STATE = f"{BASE_TOPIC}/market/state"
TOPIC_BID_WILDCARD = f"{BASE_TOPIC}/nodes/+/bid"
TOPIC_ALL = f"{BASE_TOPIC}/#"


def bid_topic(node_id: str) -> str:
    return f"{BASE_TOPIC}/nodes/{node_id}/bid"


# --------------------------------------------------------------------------- #
# Grid / supply constants (kW)
# --------------------------------------------------------------------------- #
S_BASE_KW = 170.0         # grid import + battery floor, always available
S_SOLAR_MAX_KW = 270.0    # rooftop PV at 100 % solar_factor (440 kW total)
DEFAULT_SOLAR_FACTOR = 1.0
PRICE_UNIT = "$/kWh"

# --------------------------------------------------------------------------- #
# Campus IoT nodes (10 rooms, 4 priority tiers).
# baseline_kw = nominal (unconstrained) demand = max_kw  ->  430 kW total.
# --------------------------------------------------------------------------- #
PRIORITY_ORDER = ["CRITICAL", "MEDIUM", "LOW", "FLEXIBLE"]

NODES: dict[str, dict] = {
    "server_room": {
        "label": "Data Center / Server Room", "short": "Data Center", "priority": "CRITICAL",
        "min_kw": 40.0, "max_kw": 50.0, "alpha": 130.0,
    },
    "medical_clinic": {
        "label": "Campus Medical Clinic", "short": "Med Clinic", "priority": "CRITICAL",
        "min_kw": 25.0, "max_kw": 30.0, "alpha": 115.0,
    },
    "library_archive": {
        "label": "Central Library & Archive", "short": "Library", "priority": "MEDIUM",
        "min_kw": 20.0, "max_kw": 40.0, "alpha": 68.0,
    },
    "research_lab": {
        "label": "AI & Robotics Research Lab", "short": "Research Lab", "priority": "MEDIUM",
        "min_kw": 15.0, "max_kw": 45.0, "alpha": 60.0,
    },
    "admin_block": {
        "label": "Admin & Lecture Halls", "short": "Admin/Lectures", "priority": "MEDIUM",
        "min_kw": 15.0, "max_kw": 45.0, "alpha": 50.0,
    },
    "cafeteria_kitchen": {
        "label": "Student Cafeteria & Cold Storage", "short": "Cafeteria", "priority": "LOW",
        "min_kw": 12.0, "max_kw": 40.0, "alpha": 38.0,
    },
    "hostel_hvac": {
        "label": "Hostel Wing A & B HVAC", "short": "Hostel HVAC", "priority": "LOW",
        "min_kw": 10.0, "max_kw": 55.0, "alpha": 30.0,
    },
    "sports_complex": {
        "label": "Indoor Sports & Gym Lighting", "short": "Sports/Gym", "priority": "LOW",
        "min_kw": 5.0, "max_kw": 35.0, "alpha": 24.0,
    },
    "ev_chargers": {
        "label": "Campus EV Charging Bay", "short": "EV Chargers", "priority": "FLEXIBLE",
        "min_kw": 0.0, "max_kw": 50.0, "alpha": 18.0,
    },
    "water_pumps": {
        "label": "Smart Irrigation & Water Pumps", "short": "Water Pumps", "priority": "FLEXIBLE",
        "min_kw": 0.0, "max_kw": 40.0, "alpha": 14.0,
    },
}
for _spec in NODES.values():
    _spec["baseline_kw"] = _spec["max_kw"]

# --------------------------------------------------------------------------- #
# Game-theory / market hyper-parameters
# --------------------------------------------------------------------------- #
ROUND_INTERVAL_S = 1.5    # one clearing round
P_MIN = 0.30              # price floor ($/kWh)
P_MAX = 20.0              # safety ceiling
P_INITIAL = 1.0
ETA = 2.0                 # price step size (damped gradient gain)
LAMBDA = 0.5              # agent inertial damping  x <- (1-L) x + L x*
SAFETY_MARGIN = 0.01      # price targets 99 % of S(t) so demand settles just under supply

# "declared": coordinator prices off each agent's declared best response x*_i(p^k)
#             (reported as target_kw) -> price converges in ~4-6 rounds, monotone.
# "physical": coordinator prices off the smoothed load x_i^(k) (demand_kw) -> the
#             price loop inherits the agents' inertia and needs ~10-13 rounds.
PRICE_SIGNAL = os.getenv("VOLTVIBE_PRICE_SIGNAL", "declared").lower()

# Convergence band on the *physical* aggregate demand, relative to S_eff
TOL_BELOW = 0.02          # demand may sit up to 2 % under the target
TOL_ABOVE = 0.005         # ... and at most 0.5 % over it (still <= S(t))
PRICE_TOL = 0.02          # |dp| / p below 2 % per round
STABLE_ROUNDS = 1         # consecutive in-band rounds required

BID_STALE_S = 8.0         # ignore bids older than this
HISTORY_POINTS = 240
LOG_MAX_LINES = 800
LOG_DISPLAY_LINES = 120


# --------------------------------------------------------------------------- #
# Pure helpers (shared by all processes)
# --------------------------------------------------------------------------- #
def now() -> float:
    return time.time()


def stamp() -> str:
    return time.strftime("%H:%M:%S")


def supply_kw(solar_factor: float) -> float:
    """S(t) = S_base + S_solar_max * solar_factor."""
    sf = min(1.0, max(0.0, float(solar_factor)))
    return S_BASE_KW + S_SOLAR_MAX_KW * sf


def best_response(alpha: float, price: float, x_min: float, x_max: float) -> float:
    """argmax alpha*ln(1+x) - p*x  ->  clip(alpha/p - 1, x_min, x_max)."""
    p = max(float(price), 1e-6)
    return min(x_max, max(x_min, alpha / p - 1.0))


def damped_step(x_now: float, x_star: float, lam: float = LAMBDA) -> float:
    """Inertial damping: x <- (1-lam) x + lam x*."""
    return (1.0 - lam) * x_now + lam * x_star


def net_utility(alpha: float, x: float, price: float) -> float:
    return alpha * math.log1p(x) - price * x


def price_update(price: float, demand: float, supply: float) -> float:
    """p+ = max(p_min, p + eta * (D - S_eff) / S_eff), S_eff = S (1 - safety)."""
    s_eff = max(supply * (1.0 - SAFETY_MARGIN), 1e-6)
    return min(P_MAX, max(P_MIN, price + ETA * (demand - s_eff) / s_eff))


# --------------------------------------------------------------------------- #
# Broker connection helper (tries every configured broker in order)
# --------------------------------------------------------------------------- #
def connect_with_fallback(client: mqtt.Client, keepalive: int = MQTT_KEEPALIVE_S) -> tuple[str, int]:
    """Connect `client` to the first reachable broker; raises ConnectionError if none."""
    errors = []
    for host, port in BROKERS:
        try:
            client.connect(host, port, keepalive)
            return host, port
        except Exception as exc:  # OSError, gaierror, timeouts ...
            errors.append(f"{host}:{port} ({exc})")
    raise ConnectionError("no MQTT broker reachable: " + "; ".join(errors))
