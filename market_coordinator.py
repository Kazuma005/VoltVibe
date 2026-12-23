"""
VoltVibe market coordinator: grid + solar supply simulator and congestion-price ticker.

Every ROUND_INTERVAL_S seconds it:
  1. computes S(t) = S_base + S_solar_max * solar_factor,
  2. aggregates the latest agent bids,
  3. applies the damped gradient price update, and
  4. publishes the market state to BASE_TOPIC/market/state.
"""
from __future__ import annotations

import json
import signal
import threading
import time
import uuid

import paho.mqtt.client as mqtt

import config


class MarketCoordinator:
    def __init__(self) -> None:
        self.lock = threading.Lock()
        self.stop_event = threading.Event()
        self.connected = threading.Event()

        self.bids: dict[str, dict] = {}
        self.solar_factor = config.DEFAULT_SOLAR_FACTOR
        self.price = config.P_INITIAL
        self.round = 0
        self.neg_round = 0
        self.last_supply: float | None = None
        self.stable = 0
        self.converged = False

        self.client = mqtt.Client(
            mqtt.CallbackAPIVersion.VERSION2,
            client_id=f"voltvibe_market_{uuid.uuid4().hex[:6]}",
        )
        self.client.on_connect = self.on_connect
        self.client.on_disconnect = self.on_disconnect
        self.client.on_message = self.on_message
        self.client.reconnect_delay_set(min_delay=1, max_delay=10)

    # ------------------------------------------------------------------ MQTT
    def on_connect(self, client, userdata, flags, reason_code, properties):
        if reason_code.is_failure:
            print(f"[{config.stamp()}] [market] connect refused: {reason_code}")
            return
        client.subscribe([(config.TOPIC_SOLAR, 1), (config.TOPIC_BID_WILDCARD, 0)])
        self.connected.set()
        print(f"[{config.stamp()}] [market] connected, subscribed to solar + bids")

    def on_disconnect(self, client, userdata, disconnect_flags, reason_code, properties):
        self.connected.clear()
        print(f"[{config.stamp()}] [market] disconnected ({reason_code})")

    def on_message(self, client, userdata, msg):
        raw = msg.payload.decode("utf-8", errors="replace").strip()
        try:
            if msg.topic == config.TOPIC_SOLAR:
                self._handle_solar(raw)
            else:
                self._handle_bid(msg.topic, raw)
        except Exception as exc:  # never let a bad packet kill the network thread
            print(f"[{config.stamp()}] [market] bad packet on {msg.topic}: {exc}")

    def _handle_solar(self, raw: str) -> None:
        try:
            value = float(raw)
        except ValueError:
            data = json.loads(raw)
            value = float(data["solar_factor"] if isinstance(data, dict) else data)
        value = min(1.0, max(0.0, value))
        with self.lock:
            self.solar_factor = value
        print(f"[{config.stamp()}] [market] solar_factor -> {value:.2f}")

    def _handle_bid(self, topic: str, raw: str) -> None:
        data = json.loads(raw)
        node_id = data.get("node_id") or topic.split("/")[-2]
        if node_id not in config.NODES:
            return
        demand = float(data["demand_kw"])
        target = float(data.get("target_kw", demand))
        with self.lock:
            self.bids[node_id] = {"demand": demand, "target": target, "ts": time.time()}

    # ------------------------------------------------------------- clearing
    def tick(self) -> dict:
        """One synchronous clearing round. Returns the state dict that was published."""
        with self.lock:
            supply = config.supply_kw(self.solar_factor)
            if self.last_supply is None or abs(supply - self.last_supply) > 1e-6:
                self.neg_round = 0
                self.stable = 0
                self.converged = False
            self.last_supply = supply
            self.neg_round += 1
            self.round += 1

            fresh = {n: b for n, b in self.bids.items()
                     if time.time() - b["ts"] <= config.BID_STALE_S}
            physical = sum(b["demand"] for b in fresh.values())
            declared = sum(b["target"] for b in fresh.values())
            signal_demand = declared if config.PRICE_SIGNAL == "declared" else physical

            old_price = self.price
            if fresh:
                self.price = config.price_update(old_price, signal_demand, supply)

            s_eff = supply * (1.0 - config.SAFETY_MARGIN)
            gap = (physical - s_eff) / s_eff
            in_band = -config.TOL_BELOW <= gap <= config.TOL_ABOVE
            at_floor = self.price <= config.P_MIN + 1e-9 and gap <= config.TOL_ABOVE
            price_calm = abs(self.price - old_price) <= config.PRICE_TOL * max(old_price, 1e-9)
            ok = bool(fresh) and (in_band or at_floor) and price_calm
            self.stable = self.stable + 1 if ok else 0
            self.converged = self.stable >= config.STABLE_ROUNDS

            state = {
                "ts": round(time.time(), 3),
                "round": self.round,
                "negotiation_round": self.neg_round,
                "supply_kw": round(supply, 2),
                "solar_factor": round(self.solar_factor, 3),
                "total_demand_kw": round(physical, 2),
                "declared_demand_kw": round(declared, 2),
                "margin_kw": round(supply - physical, 2),
                "price": round(self.price, 4),
                "prev_price": round(old_price, 4),
                "equilibrium": "CONVERGED" if self.converged else "NEGOTIATING",
                "nodes_reporting": len(fresh),
            }
        self.client.publish(config.TOPIC_MARKET_STATE, json.dumps(state), qos=0, retain=True)
        print(
            f"[{config.stamp()}] [market] round {state['round']:>4} (neg {state['negotiation_round']:>2}) "
            f"S={state['supply_kw']:6.1f} D={state['total_demand_kw']:6.1f} "
            f"p={state['price']:.3f} {state['equilibrium']}"
        )
        return state

    # ------------------------------------------------------------ lifecycle
    def run(self) -> None:
        while not self.stop_event.is_set():
            try:
                host, port = config.connect_with_fallback(self.client)
                print(f"[{config.stamp()}] [market] broker {host}:{port}")
                break
            except ConnectionError as exc:
                print(f"[{config.stamp()}] [market] {exc}; retrying in 3 s")
                self.stop_event.wait(3.0)
        if self.stop_event.is_set():
            return
        self.client.loop_start()
        try:
            while not self.stop_event.is_set():
                if self.connected.is_set():
                    self.tick()
                self.stop_event.wait(config.ROUND_INTERVAL_S)
        finally:
            self.shutdown()

    def shutdown(self) -> None:
        self.client.loop_stop()
        try:
            self.client.disconnect()
        except Exception:
            pass
        print(f"[{config.stamp()}] [market] stopped")


def main() -> None:
    coordinator = MarketCoordinator()
    signal.signal(signal.SIGINT, lambda *_: coordinator.stop_event.set())
    signal.signal(signal.SIGTERM, lambda *_: coordinator.stop_event.set())
    print(f"[market] base topic: {config.BASE_TOPIC} | price signal: {config.PRICE_SIGNAL}")
    coordinator.run()


if __name__ == "__main__":
    main()
