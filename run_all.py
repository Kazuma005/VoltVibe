"""
VoltVibe one-command launcher.

Starts the market coordinator, the five building agents and the Streamlit dashboard,
and shuts every child process down cleanly on Ctrl+C.

    python run_all.py
"""
from __future__ import annotations

import signal
import subprocess
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parent
PY = sys.executable

COMMANDS = [
    ("market   ", [PY, "market_coordinator.py"], 1.0),
    ("agents   ", [PY, "building_agents.py"], 1.0),
    ("dashboard", [PY, "-m", "streamlit", "run", "dashboard.py"], 0.0),
]


def terminate_all(procs: list[tuple[str, subprocess.Popen]]) -> None:
    for name, proc in reversed(procs):
        if proc.poll() is None:
            print(f"[run_all] stopping {name.strip()} ...")
            proc.terminate()
    deadline = time.time() + 6.0
    for name, proc in procs:
        remaining = max(0.1, deadline - time.time())
        try:
            proc.wait(timeout=remaining)
        except subprocess.TimeoutExpired:
            print(f"[run_all] force-killing {name.strip()}")
            proc.kill()
            proc.wait()


def main() -> int:
    # Make Ctrl+C / SIGTERM always trigger the clean-shutdown path (even if inherited as ignored).
    signal.signal(signal.SIGINT, signal.default_int_handler)
    signal.signal(signal.SIGTERM, lambda *_: (_ for _ in ()).throw(KeyboardInterrupt()))
    procs: list[tuple[str, subprocess.Popen]] = []
    try:
        for name, cmd, delay in COMMANDS:
            print(f"[run_all] starting {name.strip()}: {' '.join(cmd[1:])}")
            procs.append((name, subprocess.Popen(cmd, cwd=ROOT)))
            time.sleep(delay)
        print("[run_all] all processes running. Press Ctrl+C to stop.")
        while True:
            for name, proc in procs:
                code = proc.poll()
                if code is not None:
                    print(f"[run_all] {name.strip()} exited with code {code}; shutting down")
                    return code or 1
            time.sleep(1.0)
    except KeyboardInterrupt:
        print("\n[run_all] Ctrl+C received")
        return 0
    finally:
        terminate_all(procs)
        print("[run_all] all processes stopped")


if __name__ == "__main__":
    sys.exit(main())
