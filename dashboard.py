"""
VoltVibe real-time Streamlit dashboard (10 campus IoT rooms).

Run with:  streamlit run dashboard.py

A single background MQTT client lives in st.session_state (so Streamlit reruns never
spawn duplicates). The live panels refresh every second through st.fragment.
"""
from __future__ import annotations

import atexit
import json
import threading
import time
import uuid
from collections import deque
from datetime import datetime

import pandas as pd
import plotly.graph_objects as go
import streamlit as st
import paho.mqtt.client as mqtt
from plotly.subplots import make_subplots

import config

NODE_IDS = list(config.NODES.keys())
TIERS = config.PRIORITY_ORDER

# 10 high-contrast colours, one per room
COLORS = {
    "server_room": "#e6194b", "medical_clinic": "#f58231", "library_archive": "#9a6324",
    "research_lab": "#4363d8", "admin_block": "#42d4f4", "cafeteria_kitchen": "#ffe119",
    "hostel_hvac": "#3cb44b", "sports_complex": "#808080", "ev_chargers": "#911eb4",
    "water_pumps": "#f032e6",
}
TIER_COLORS = {"CRITICAL": "#d32f2f", "MEDIUM": "#1976d2", "LOW": "#f9a825", "FLEXIBLE": "#7b1fa2"}
TIER_EMOJI = {"CRITICAL": "🟥", "MEDIUM": "🟦", "LOW": "🟨", "FLEXIBLE": "🟪"}

LOG_FILTERS = ["All Packets", "Market Price Ticks Only", "Agent Bids Only"]
LOG_KIND_FOR_FILTER = {"Market Price Ticks Only": "market", "Agent Bids Only": "bid"}


# =========================================================================== #
# Background MQTT client (thread-safe)
# =========================================================================== #
class DashboardMQTT:
    def __init__(self) -> None:
        self.lock = threading.Lock()
        self.stop_event = threading.Event()
        self.status = "connecting"
        self.broker = ""
        self.market: dict | None = None
        self.nodes: dict[str, dict] = {}
        self.history: deque = deque(maxlen=config.HISTORY_POINTS)
        self.log: deque = deque(maxlen=config.LOG_MAX_LINES)  # (kind, line)
        self.packets = 0

        self.client = mqtt.Client(
            mqtt.CallbackAPIVersion.VERSION2,
            client_id=f"voltvibe_dashboard_{uuid.uuid4().hex[:6]}",
        )
        self.client.on_connect = self.on_connect
        self.client.on_disconnect = self.on_disconnect
        self.client.on_message = self.on_message
        self.client.reconnect_delay_set(min_delay=1, max_delay=10)
        self.thread = threading.Thread(target=self._run, name="dashboard-mqtt", daemon=True)

    # ---- callbacks -------------------------------------------------------- #
    def on_connect(self, client, userdata, flags, reason_code, properties):
        if reason_code.is_failure:
            return
        client.subscribe(config.TOPIC_ALL, qos=0)
        with self.lock:
            self.status = "connected"
            self.log.append(("system", f"[{config.stamp()}] CONNECTED  {self.broker}  subscribed {config.TOPIC_ALL}"))

    def on_disconnect(self, client, userdata, disconnect_flags, reason_code, properties):
        with self.lock:
            self.status = "connecting"

    def on_message(self, client, userdata, msg):
        raw = msg.payload.decode("utf-8", errors="replace")
        short_topic = msg.topic.removeprefix(config.BASE_TOPIC + "/")
        data = None
        try:
            data = json.loads(raw)
        except ValueError:
            pass
        with self.lock:
            self.packets += 1
            if msg.topic == config.TOPIC_MARKET_STATE and isinstance(data, dict):
                self.market = data
                self.history.append({
                    "t": datetime.fromtimestamp(data.get("ts", time.time())),
                    "supply": data.get("supply_kw", 0.0),
                    "demand": data.get("total_demand_kw", 0.0),
                    "price": data.get("price", 0.0),
                    "nodes": {n: v.get("demand_kw", 0.0) for n, v in self.nodes.items()},
                })
                kind = "market"
                line = (f"[{config.stamp()}] {short_topic:<30} round={data.get('round')} "
                        f"price=${data.get('price', 0):.3f} D={data.get('total_demand_kw')} "
                        f"S={data.get('supply_kw')} {data.get('equilibrium')}")
            elif "/nodes/" in msg.topic and isinstance(data, dict) and data.get("node_id") in config.NODES:
                self.nodes[data["node_id"]] = data
                kind = "bid"
                line = (f"[{config.stamp()}] {short_topic:<30} x={data.get('demand_kw')} kW "
                        f"(target {data.get('target_kw')}, shed {data.get('shed_kw')}) {data.get('status')}")
            else:
                kind = "control"
                line = f"[{config.stamp()}] {short_topic:<30} {raw[:120]}"
            self.log.append((kind, line))

    # ---- publishing ------------------------------------------------------- #
    def publish_solar(self, pct: int) -> bool:
        factor = min(1.0, max(0.0, pct / 100.0))
        info = self.client.publish(config.TOPIC_SOLAR, f"{factor:.2f}", qos=1)
        with self.lock:
            topic = config.TOPIC_SOLAR.removeprefix(config.BASE_TOPIC + "/")
            self.log.append(("control", f"[{config.stamp()}] PUBLISH {topic:<30} {factor:.2f}"))
        return info.rc == mqtt.MQTT_ERR_SUCCESS

    # ---- lifecycle -------------------------------------------------------- #
    def _run(self) -> None:
        while not self.stop_event.is_set():
            try:
                host, port = config.connect_with_fallback(self.client)
                with self.lock:
                    self.broker = f"{host}:{port}"
                self.client.loop_start()
                return
            except ConnectionError:
                self.stop_event.wait(2.0)

    def start(self) -> None:
        self.thread.start()

    def stop(self) -> None:
        self.stop_event.set()
        try:
            self.client.loop_stop()
            self.client.disconnect()
        except Exception:
            pass

    def snapshot(self) -> dict:
        with self.lock:
            return {
                "status": self.status,
                "broker": self.broker,
                "market": dict(self.market) if self.market else None,
                "nodes": {k: dict(v) for k, v in self.nodes.items()},
                "history": list(self.history),
                "log": list(self.log),
                "packets": self.packets,
            }


# =========================================================================== #
# Streamlit helpers
# =========================================================================== #
def show_plotly(fig: go.Figure, key: str) -> None:
    try:
        st.plotly_chart(fig, width="stretch", key=key)
    except TypeError:  # older Streamlit
        st.plotly_chart(fig, use_container_width=True, key=key)


def show_table(df: pd.DataFrame, column_config: dict | None = None, height: int | None = None) -> None:
    try:
        st.dataframe(df, hide_index=True, width="stretch",
                     column_config=column_config, height=height)
    except TypeError:
        st.dataframe(df, hide_index=True, use_container_width=True,
                     column_config=column_config, height=height)


def get_mqtt() -> DashboardMQTT:
    return st.session_state["mqtt"]


def on_slider_change() -> None:
    get_mqtt().publish_solar(st.session_state["solar_pct"])


def apply_preset(pct: int) -> None:
    st.session_state["solar_pct"] = pct
    get_mqtt().publish_solar(pct)


# =========================================================================== #
# Derived data
# =========================================================================== #
def node_view(nid: str, nodes: dict) -> dict | None:
    """Normalised, key-safe view of one agent's latest telemetry (None if not reporting yet)."""
    d = nodes.get(nid)
    if not d:
        return None
    spec = config.NODES[nid]
    base = float(d.get("baseline_kw", spec["baseline_kw"])) or 1.0
    x = float(d.get("demand_kw", 0.0))
    shed = float(d.get("shed_kw", max(0.0, base - x)))
    if shed < 0.5:
        status = "🟢 FULL LOAD"
    elif x <= spec["min_kw"] + 0.5:
        status = "🔴 AT FLOOR"
    else:
        status = f"🟡 THROTTLED (-{100.0 * shed / base:.0f}%)"
    return {
        "x": x, "base": base, "shed": shed, "status": status,
        "active_pct": min(100.0, 100.0 * x / base),
        "shed_pct": min(100.0, 100.0 * shed / base),
        "utility": float(d.get("utility_net", 0.0)),
    }


def tier_stats(nodes: dict) -> dict[str, dict]:
    out = {t: {"baseline": 0.0, "drawn": 0.0, "shed": 0.0} for t in TIERS}
    for nid, spec in config.NODES.items():
        v = node_view(nid, nodes)
        if v is None:
            continue
        s = out[spec["priority"]]
        s["baseline"] += v["base"]
        s["drawn"] += v["x"]
        s["shed"] += v["shed"]
    return out


def narrative(market: dict, nodes: dict) -> tuple[str, str]:
    """Plain-English description of what the grid is doing right now: (level, text)."""
    reporting = sum(1 for n in NODE_IDS if n in nodes)
    if reporting < len(NODE_IDS):
        return "info", f"⏳ Waiting for edge agents: {reporting}/{len(NODE_IDS)} rooms are reporting."

    t = tier_stats(nodes)

    def shed(tier: str) -> float:
        return 100.0 * t[tier]["shed"] / t[tier]["baseline"] if t[tier]["baseline"] else 0.0

    solar = market.get("solar_factor", 1.0) * 100
    price = market.get("price", 0.0)
    prev = market.get("prev_price", price)
    supply = market.get("supply_kw", 0.0)
    demand = market.get("total_demand_kw", 0.0)
    rnd = market.get("negotiation_round", 0)
    total_shed = sum(s["shed"] for s in t.values())
    flex_names = ", ".join(config.NODES[n]["short"] for n in NODE_IDS if config.NODES[n]["priority"] == "FLEXIBLE")

    if market.get("equilibrium") == "CONVERGED":
        if total_shed < 0.01 * sum(s["baseline"] for s in t.values()):
            return "success", (
                f"✅ Plenty of power: solar is at {solar:.0f}%, so supply is {supply:.0f} kW for {demand:.0f} kW of demand. "
                f"The congestion price rests at its floor of ${price:.2f}/kWh and every room runs at full load.")
        return "success", (
            f"✅ Nash Equilibrium Reached: solar is at {solar:.0f}%, so the congestion price settled at ${price:.2f}/kWh. "
            f"Flexible loads ({flex_names}) voluntarily shed {shed('FLEXIBLE'):.0f}% of their load, "
            f"Low-priority rooms shed {shed('LOW'):.0f}% and Medium rooms {shed('MEDIUM'):.0f}%, "
            f"while Critical rooms stayed at {100 - shed('CRITICAL'):.0f}% of baseline. "
            f"Demand ({demand:.0f} kW) now fits under supply ({supply:.0f} kW).")

    if demand > supply:
        if price > prev * 1.005:
            move = f"The congestion price is rising (${prev:.2f} → ${price:.2f}/kWh) and every room is cutting its own load step by step."
        elif price < prev * 0.995:
            move = f"The congestion price is easing (${prev:.2f} → ${price:.2f}/kWh) as demand falls back toward supply."
        else:
            move = (f"The congestion price has already found its level (${price:.2f}/kWh); rooms are still ramping "
                    f"their load down because real loads have inertia.")
        return "warning", (
            f"⚠️ Negotiating (round {rnd}): demand ({demand:.0f} kW) is above supply ({supply:.0f} kW) at solar {solar:.0f}%. {move}")
    return "info", (
        f"🔄 Negotiating (round {rnd}): price is ${price:.2f}/kWh, demand ({demand:.0f} kW) is under supply "
        f"({supply:.0f} kW) and the agents are fine-tuning toward equilibrium.")


# =========================================================================== #
# Panels
# =========================================================================== #
def render_room_cards(nodes: dict) -> None:
    st.subheader("Live Campus Rooms Overview (10 IoT Agents)")
    for row in range(2):
        cols = st.columns(5)
        for col, nid in zip(cols, NODE_IDS[row * 5:(row + 1) * 5]):
            spec = config.NODES[nid]
            colour = TIER_COLORS[spec["priority"]]
            v = node_view(nid, nodes)
            with col:
                with st.container(border=True):
                    st.markdown(f"**{spec['label']}**")
                    st.markdown(
                        f"<span style='background:{colour};color:#fff;padding:2px 10px;border-radius:12px;"
                        f"font-size:0.75rem;font-weight:700;'>{spec['priority']}</span>",
                        unsafe_allow_html=True)
                    if v is None:
                        st.markdown("**— / — kW**")
                        st.progress(0.0, text="waiting for agent...")
                        st.markdown("⚪ OFFLINE")
                        continue
                    st.markdown(f"**{v['x']:.1f} / {v['base']:.1f} kW**")
                    st.progress(min(1.0, max(0.0, v["active_pct"] / 100.0)),
                                text=f"{v['active_pct']:.0f}% of baseline active")
                    st.markdown(v["status"])


def render_timeline(history: list[dict]) -> None:
    st.subheader("Supply vs. Demand and the Congestion Price")
    if len(history) < 2:
        st.caption("Collecting data...")
        return
    times = [h["t"] for h in history]
    fig = make_subplots(specs=[[{"secondary_y": True}]])
    for nid in NODE_IDS:
        fig.add_trace(go.Scatter(
            x=times, y=[h["nodes"].get(nid, 0.0) for h in history],
            name=config.NODES[nid]["short"], mode="lines", stackgroup="demand",
            line=dict(width=0.5, color=COLORS[nid]), fillcolor=COLORS[nid],
        ), secondary_y=False)
    fig.add_trace(go.Scatter(
        x=times, y=[h["supply"] for h in history], name="Supply capacity S(t)",
        mode="lines", line=dict(color="black", width=3, dash="dash"),
    ), secondary_y=False)
    fig.add_trace(go.Scatter(
        x=times, y=[h["price"] for h in history], name="Congestion price (right axis)",
        mode="lines+markers", line=dict(color="#111111", width=3), marker=dict(size=5),
    ), secondary_y=True)
    top = max(max(h["supply"] for h in history), max(h["demand"] for h in history)) * 1.12
    price_top = max(max(h["price"] for h in history) * 1.25, config.P_MIN * 3)
    fig.update_yaxes(title_text="Power (kW)", range=[0, top], secondary_y=False)
    fig.update_yaxes(title_text=f"Price ({config.PRICE_UNIT})", range=[0, price_top],
                     showgrid=False, secondary_y=True)
    fig.update_layout(height=430, margin=dict(l=10, r=10, t=10, b=10),
                      legend=dict(orientation="h", y=-0.2), hovermode="x unified")
    show_plotly(fig, "chart_timeline")
    st.caption("Stacked colours = each room's demand. Dashed line = supply. Black line = price: it jumps when "
               "supply drops and flattens once total demand slides back under the dashed line.")


def render_node_chart(nodes: dict) -> None:
    st.subheader("Per-Room Load Shedding")
    ordered = [n for n in NODE_IDS if n in nodes]
    views = {n: node_view(n, nodes) for n in ordered}
    labels = [config.NODES[n]["short"] for n in ordered]
    bar = go.Figure()
    bar.add_bar(x=labels, y=[views[n]["base"] for n in ordered],
                name="Baseline demand", marker_color="#b0b7c3")
    bar.add_bar(x=labels, y=[views[n]["x"] for n in ordered],
                name="Negotiated demand", marker_color=[COLORS[n] for n in ordered],
                marker_line_color="#333", marker_line_width=1)
    bar.update_layout(barmode="group", height=360, yaxis_title="kW",
                      margin=dict(l=10, r=10, t=10, b=10), legend=dict(orientation="h", y=-0.3))
    show_plotly(bar, "chart_nodes")


def render_tier_chart(nodes: dict) -> None:
    st.subheader("Power Allocation by Priority Tier")
    t = tier_stats(nodes)
    drawn = [t[k]["drawn"] for k in TIERS]
    shed = [t[k]["shed"] for k in TIERS]
    pct = [100.0 * t[k]["shed"] / t[k]["baseline"] if t[k]["baseline"] else 0.0 for k in TIERS]
    fig = go.Figure()
    fig.add_bar(y=TIERS, x=drawn, orientation="h", name="Power drawn (kW)",
                marker_color=[TIER_COLORS[k] for k in TIERS],
                text=[f"{d:.0f} kW" for d in drawn], textposition="inside")
    fig.add_bar(y=TIERS, x=shed, orientation="h", name="Power shed (kW)",
                marker=dict(color="#cfd8dc", pattern=dict(shape="/")),
                text=[f"{s:.0f} kW shed ({p:.0f}%)" for s, p in zip(shed, pct)], textposition="auto")
    fig.update_layout(barmode="stack", height=360, xaxis_title="kW",
                      yaxis=dict(autorange="reversed"),
                      margin=dict(l=10, r=10, t=10, b=10), legend=dict(orientation="h", y=-0.3))
    show_plotly(fig, "chart_tiers")


def render_table(nodes: dict) -> None:
    st.subheader("Live Telemetry")
    present = [n for n in NODE_IDS if n in nodes]
    present.sort(key=lambda n: (TIERS.index(config.NODES[n]["priority"]), NODE_IDS.index(n)))
    rows = []
    for n in present:
        spec, v = config.NODES[n], node_view(n, nodes)
        rows.append({
            "Room": spec["label"],
            "Priority": f"{TIER_EMOJI[spec['priority']]} {spec['priority']}",
            "Baseline kW": round(v["base"], 1),
            "Negotiated kW": round(v["x"], 1),
            "Active Load %": round(v["active_pct"], 1),
            "Shed %": round(v["shed_pct"], 1),
            "Net Utility": round(v["utility"], 1),
            "Status": v["status"],
        })
    if not rows:
        st.caption("Waiting for agent telemetry (run building_agents.py)...")
        return
    pct_col = lambda name: st.column_config.ProgressColumn(  # noqa: E731
        name, min_value=0, max_value=100, format="%.0f%%")
    show_table(pd.DataFrame(rows),
               column_config={"Active Load %": pct_col("Active Load %"), "Shed %": pct_col("Shed %")},
               height=(len(rows) + 1) * 35 + 3)


def render_log(log: list[tuple[str, str]]) -> None:
    st.subheader("Live MQTT Negotiation & Packet Log")
    choice = st.selectbox("Show", LOG_FILTERS, key="log_filter")
    kind = LOG_KIND_FOR_FILTER.get(choice)
    lines = [ln for k, ln in log if kind is None or k == kind]
    lines = lines[-config.LOG_DISPLAY_LINES:]
    with st.container(height=320):
        st.code("\n".join(reversed(lines)) or "no matching packets yet", language="text")


# =========================================================================== #
# Live panels (rerun every second)
# =========================================================================== #
def render_live() -> None:
    snap = get_mqtt().snapshot()

    if snap["status"] != "connected":
        st.info("Connecting to MQTT Broker...")
        return
    st.caption(f"Broker: {snap['broker']}  |  topic: {config.BASE_TOPIC}/#  |  packets seen: {snap['packets']}")

    market = snap["market"]
    if market is None:
        st.info("Connected to the broker. Waiting for the market coordinator (run market_coordinator.py)...")
        return
    if time.time() - market.get("ts", 0) > 8:
        st.warning("No fresh market state for 8 s. Is market_coordinator.py running?")

    nodes = snap["nodes"]

    # ---- KPI row ---------------------------------------------------------- #
    k1, k2, k3, k4, k5 = st.columns(5)
    k1.metric("Available Supply", f"{market['supply_kw']:.1f} kW",
              delta=f"solar {market['solar_factor'] * 100:.0f}%", delta_color="off")
    k2.metric("Total Active Demand", f"{market['total_demand_kw']:.1f} kW")
    margin = market["supply_kw"] - market["total_demand_kw"]
    k3.metric("Grid Stability Margin", f"{margin:+.1f} kW",
              delta="stable" if margin >= 0 else "OVERLOAD",
              delta_color="normal" if margin >= 0 else "inverse")
    k4.metric(f"Clearing Price ({config.PRICE_UNIT})", f"${market['price']:.3f}")
    converged = market.get("equilibrium") == "CONVERGED"
    k5.metric("Nash Equilibrium", "CONVERGED" if converged else "NEGOTIATING",
              delta=f"negotiation round {market.get('negotiation_round', 0)}", delta_color="off")

    # ---- plain-English banner -------------------------------------------- #
    level, text = narrative(market, nodes)
    {"success": st.success, "warning": st.warning}.get(level, st.info)(text)

    # ---- room cards -------------------------------------------------------- #
    render_room_cards(nodes)

    # ---- dual-axis timeline ----------------------------------------------- #
    render_timeline(snap["history"])

    # ---- per-room + tier charts ---------------------------------------- #
    if nodes:
        left, right = st.columns([3, 2])
        with left:
            render_node_chart(nodes)
        with right:
            render_tier_chart(nodes)

    render_table(nodes)
    render_log(snap["log"])


# =========================================================================== #
# Page
# =========================================================================== #
st.set_page_config(page_title="VoltVibe Microgrid", page_icon="⚡", layout="wide")

if "mqtt" not in st.session_state:
    client = DashboardMQTT()
    client.start()
    st.session_state["mqtt"] = client
    atexit.register(client.stop)
st.session_state.setdefault("solar_pct", 100)

st.title("Game-Theoretic P2P Load Balancing")
st.caption("Ten autonomous campus IoT agents negotiate over MQTT until they reach a Nash Equilibrium.")

with st.expander("How to read this dashboard (30-second explainer)"):
    st.markdown(
        "- **Every room is its own agent.** It decides how much power to draw by weighing how much it values "
        "power against the current price.\n"
        "- **The market coordinator never cuts anyone off.** It only publishes a *congestion price* that rises when "
        "demand exceeds supply.\n"
        "- **Rooms that value power less (FLEXIBLE, LOW) shed first;** CRITICAL rooms barely move.\n"
        "- **Try it:** drag the solar slider or press a scenario button, then watch the price spike, the rooms "
        "throttle, and the banner announce the Nash Equilibrium.")

with st.sidebar:
    st.header("Grid Controls")
    st.slider("Solar Generation / Cloud Cover (%)", 0, 100, key="solar_pct",
              on_change=on_slider_change,
              help="100 % = full rooftop PV output, 0 % = no solar. Published to the solar_factor topic.")
    st.subheader("Scenarios")
    for label, pct in (("Clear Sunny Day (100%)", 100),
                       ("Sudden Monsoon Cloud Cover (35%)", 35),
                       ("Grid Emergency / Night Peak (10%)", 10)):
        try:
            st.button(label, on_click=apply_preset, args=(pct,), width="stretch", key=f"preset_{pct}")
        except TypeError:
            st.button(label, on_click=apply_preset, args=(pct,), use_container_width=True, key=f"preset_{pct}")

if hasattr(st, "fragment"):
    st.fragment(run_every="1s")(render_live)()
else:  # very old Streamlit: simple refresh loop
    render_live()
    time.sleep(1)
    st.rerun()
