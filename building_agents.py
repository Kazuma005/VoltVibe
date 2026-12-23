"""
VoltVibe edge agents: five autonomous campus IoT nodes, one thread + one MQTT client each.

Each agent listens to BASE_TOPIC/market/state, computes its closed-form best response
to the announced price, applies inertial damping and publishes its new bid as JSON
to BASE_TOPIC/nodes/{node_id}/bid.
"""
from __future__ import annotations

import json
import signal
import threading
import time
import uuid

import paho.mqtt.client as mqtt

import config


class BuildingAgent(threading.Thread):
    def __init__(self, node_id: str, spec: dict) -> None:
        super().__init__(name=f"agent-{node_id}", daemon=True)
        self.node_id = node_id
        self.spec = spec
        self.lock = threading.Lock()
        self.stop_event = threading.Event()
        self.connected = threading.Event()

        self.x = spec["baseline_kw"]       # current (smoothed) demand, starts at nominal load
        self.target = spec["baseline_kw"]  # last undamped best response x*
        self.price = config.P_INITIAL
        self.round = 0

        self.client = mqtt.Client(
            mqtt.CallbackAPIVersion.VERSION2,
            client_id=f"voltvibe_{node_id}_{uuid.uuid4().hex[:6]}",
        )
        self.client.on_connect = self.on_connect
        self.client.on_disconnect = self.on_disconnect
        self.client.on_message = self.on_message
        self.client.reconnect_delay_set(min_delay=1, max_delay=10)

    # ------------------------------------------------------------------ MQTT
    def on_connect(self, client, userdata, flags, reason_code, properties):
        if reason_code.is_failure:
            print(f"[{config.stamp()}] [{self.node_id}] connect refused: {reason_code}")
            return
        client.subscribe(config.TOPIC_MARKET_STATE, qos=0)
        self.connected.set()
        self.publish_bid()  # announce nominal demand immediately

    def on_disconnect(self, client, userdata, disconnect_flags, reason_code, properties):
        self.connected.clear()

    def on_message(self, client, userdata, msg):
        try:
            state = json.loads(msg.payload.decode("utf-8"))
            price = float(state["price"])
            rnd = int(state.get("round", 0))
        except (ValueError, KeyError, TypeError):
            return
        with self.lock:
            self.price = price
            self.round = rnd
            self.target = config.best_response(
                self.spec["alpha"], price, self.spec["min_kw"], self.spec["max_kw"]
            )
            self.x = config.damped_step(self.x, self.target, config.LAMBDA)
        self.publish_bid()

    # ------------------------------------------------------------ telemetry
    def build_payload(self) -> dict:
        with self.lock:
            x, target, price, rnd = self.x, self.target, self.price, self.round
        baseline = self.spec["baseline_kw"]
        shed = max(0.0, baseline - x)
        if shed < 0.5:
            status = "FULL_LOAD"
        elif x <= self.spec["min_kw"] + 0.5:
            status = "AT_MINIMUM"
        else:
            status = "THROTTLED"
        return {
            "node_id": self.node_id,
            "priority": self.spec["priority"],
            "demand_kw": round(x, 3),
            "target_kw": round(target, 3),
            "baseline_kw": round(baseline, 3),
            "shed_kw": round(shed, 3),
            "utility_net": round(config.net_utility(self.spec["alpha"], x, price), 3),
            "price": round(price, 4),
            "round": rnd,
            "status": status,
            "ts": round(time.time(), 3),
        }

    def publish_bid(self) -> None:
        self.client.publish(config.bid_topic(self.node_id), json.dumps(self.build_payload()), qos=0)

    # ------------------------------------------------------------ lifecycle
    def run(self) -> None:
        while not self.stop_event.is_set():
            try:
                config.connect_with_fallback(self.client)
                break
            except ConnectionError as exc:
                print(f"[{config.stamp()}] [{self.node_id}] {exc}; retrying in 3 s")
                self.stop_event.wait(3.0)
        if self.stop_event.is_set():
            return
        self.client.loop_start()
        try:
            while not self.stop_event.wait(5.0):
                if self.connected.is_set():
                    self.publish_bid()  # heartbeat keeps the bid fresh for the coordinator
        finally:
            self.client.loop_stop()
            try:
                self.client.disconnect()
            except Exception:
                pass

    def stop(self) -> None:
        self.stop_event.set()


def main() -> None:
    agents = [BuildingAgent(node_id, spec) for node_id, spec in config.NODES.items()]
    stop = threading.Event()
    signal.signal(signal.SIGINT, lambda *_: stop.set())
    signal.signal(signal.SIGTERM, lambda *_: stop.set())

    print(f"[agents] base topic: {config.BASE_TOPIC}; starting {len(agents)} edge agents")
    for agent in agents:
        agent.start()
    try:
        while not stop.wait(1.0):
            pass
    finally:
        print("[agents] shutting down ...")
        for agent in agents:
            agent.stop()
        for agent in agents:
            agent.join(timeout=3.0)
        print("[agents] stopped")


if __name__ == "__main__":
    main()
