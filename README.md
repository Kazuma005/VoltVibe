# VoltVibe: Game-Theoretic Peer-to-Peer Load Balancing for Smart Microgrids

A 100 % Python IoT simulation of an autonomous campus microgrid. Ten campus rooms are
independent **MQTT edge agents**. When solar output drops, no central kill-switch cuts power.
A market coordinator publishes a **congestion price**, every agent responds with its own
utility-maximising demand, and the system settles at a **Nash Equilibrium**. Critical loads
(data center, clinic) keep their power while flexible loads (EV chargers, water pumps) shed
voluntarily.

## Setup

```bash
python -m venv .venv && source .venv/bin/activate     # Windows: .venv\Scripts\activate
pip install -r requirements.txt
python run_all.py                                      # starts everything, Ctrl+C stops it
```

Or run the three pieces in separate terminals:

```bash
python market_coordinator.py
python building_agents.py
streamlit run dashboard.py
```

| Setting | How |
|---|---|
| Broker | Default `broker.emqx.io:1883`, then `broker.hivemq.com`, then `localhost`. Force one with `VOLTVIBE_BROKER=localhost:1883`. |
| Topic namespace | `BASE_TOPIC` in `config.py` (default `voltvibe/campus_grid_01`), or env `VOLTVIBE_BASE_TOPIC`. Change it if two people share a public broker. |
| Price signal | `PRICE_SIGNAL` in `config.py` (`declared` default, `physical` strict). See "Convergence". |

## The 10 campus nodes

Baseline (nominal) demand is each room's `max_kw`, **430 kW in total**.

| # | Node id | Room | Tier | Min kW | Max kW | alpha |
|---|---|---|---|---|---|---|
| 1 | `server_room` | Data Center / Server Room | CRITICAL | 40 | 50 | 130 |
| 2 | `medical_clinic` | Campus Medical Clinic | CRITICAL | 25 | 30 | 115 |
| 3 | `library_archive` | Central Library & Archive | MEDIUM | 20 | 40 | 68 |
| 4 | `research_lab` | AI & Robotics Research Lab | MEDIUM | 15 | 45 | 60 |
| 5 | `admin_block` | Admin & Lecture Halls | MEDIUM | 15 | 45 | 50 |
| 6 | `cafeteria_kitchen` | Student Cafeteria & Cold Storage | LOW | 12 | 40 | 38 |
| 7 | `hostel_hvac` | Hostel Wing A & B HVAC | LOW | 10 | 55 | 30 |
| 8 | `sports_complex` | Indoor Sports & Gym Lighting | LOW | 5 | 35 | 24 |
| 9 | `ev_chargers` | Campus EV Charging Bay | FLEXIBLE | 0 | 50 | 18 |
| 10 | `water_pumps` | Smart Irrigation & Water Pumps | FLEXIBLE | 0 | 40 | 14 |

**Supply:** S(t) = 170 kW base + 270 kW solar x solar_factor, so **440 kW at 100 % solar**.

| Scenario (sidebar) | Solar | Supply S(t) | vs. 430 kW baseline |
|---|---|---|---|
| Clear Sunny Day | 100 % | 440 kW | 10 kW spare, price at the floor |
| Sudden Monsoon Cloud Cover | 35 % | 264.5 kW | shortfall of 165.5 kW |
| Grid Emergency / Night Peak | 10 % | 197 kW | shortfall of 233 kW |

The sum of all minimums is 142 kW, so even the 10 % scenario is feasible.

## Reading the dashboard

Top to bottom, so you can narrate it during a presentation:

1. **KPI row**: supply, total demand, stability margin, clearing price, and the `CONVERGED` /
   `NEGOTIATING` Nash indicator.
2. **Live narrative banner**: one plain-English sentence (green = equilibrium, yellow = demand
   still above supply, blue = fine-tuning) saying what the grid is doing and who shed how much.
3. **Live Campus Rooms Overview**: 2 x 5 grid of room cards with a priority pill (red CRITICAL,
   blue MEDIUM, amber LOW, purple FLEXIBLE), `kW now / kW baseline`, an active-load progress bar,
   and a status of FULL LOAD, THROTTLED (-xx %) or AT FLOOR.
4. **Supply vs. Demand and the Congestion Price**: stacked per-room demand, the dashed supply
   line S(t), and the price on a right-hand axis. The price jumps when supply drops and flattens
   as total demand slides back under the dashed line.
5. **Per-Room Load Shedding** (baseline vs. negotiated) next to **Power Allocation by Priority
   Tier** (kW drawn vs. kW shed per tier), which shows critical infrastructure being protected.
6. **Live Telemetry table**, sorted CRITICAL first, with progress bars for Active Load % and Shed %.
7. **MQTT packet log** with a filter: All Packets, Market Price Ticks Only, Agent Bids Only.

## Architecture

```
                         MQTT broker (broker.emqx.io / hivemq / localhost)
                                 voltvibe/campus_grid_01/...
   +----------------------+              |              +-------------------------+
   |  dashboard.py        |--- control/solar_factor --->|                         |
   |  (Streamlit + 1      |              |              |  market_coordinator.py  |
   |   MQTT thread)       |<--- market/state -----------|  S(t) = 170 + 270 * f   |
   |                      |<--- nodes/+/bid ------+     |  price tick every 1.5 s |
   +----------------------+              |        |     +-----------+-------------+
                                         |        |                 ^
        market/state (price p, round) ---+        |                 | nodes/+/bid
              |                                   |                 |
              v                                   |                 |
   +-----------------------------------------------------------------+------+
   |  building_agents.py  (10 threads, 10 independent paho clients)          |
   |  server_room | medical_clinic | library_archive | research_lab | ...     |
   |  x* = clip(alpha/p - 1, min, max);  x <- (1-L) x + L x*;  publish bid   |
   +-------------------------------------------------------------------------+
```

Topics (all under `BASE_TOPIC`): `control/solar_factor` (dashboard to coordinator),
`market/state` (coordinator to everyone, retained), `nodes/{node_id}/bid` (agent telemetry).

## Mathematical formulation

**Agent utility.** Node *i* chooses demand x_i in [x_i,min , x_i,max] to maximise

    U_i(x_i) = alpha_i * ln(1 + x_i) - p * x_i

The first term is a concave, diminishing-returns benefit (alpha_i encodes priority: 130 for the
data center, 14 for the water pumps). The second is the cost at the announced price p. Setting
U_i'(x) = alpha_i / (1 + x) - p = 0 gives the closed-form best response

    x_i*(p) = clip( alpha_i / p - 1 ,  x_i,min ,  x_i,max )

**Inertial damping.** x_i(k+1) = (1 - L) x_i(k) + L x_i*(p(k)), with L = 0.5. This mimics real
load inertia and keeps the agents from jumping around.

**Congestion price.** The coordinator raises the price when demand exceeds supply:

    p(k+1) = max( p_min ,  p(k) + eta * ( D(k) - S_eff ) / S_eff ),    D = sum_i x_i,   S_eff = 0.99 * S(t),   eta = 2.0

**Supply.** S(t) = S_base + S_solar_max * solar_factor = 170 + 270 * solar_factor kW.

**Nash Equilibrium.** A fixed point (x*, p*) satisfies two things: (a) every agent plays its
best response to p*, so no room can gain by changing its demand alone; (b) either
sum x_i* = S_eff, or p* = p_min and sum x_i* < S_eff. These are exactly the KKT conditions of
the welfare problem

    max  sum_i alpha_i ln(1 + x_i)   s.t.  sum_i x_i <= S,   x_min <= x <= x_max

with p* as the Lagrange multiplier of the capacity constraint. The objective is strictly
concave, so the equilibrium is **unique**, and it maximises total welfare. The price plays
the role of a decentralised dual-ascent step. A congested grid forces demand down by raising
p; a slack grid lowers p.

## Convergence: what was measured

Tested end to end with all 10 agents on a local broker (the sandbox could not reach the public ones).

| Transition | Price reaches its new level | Status flips to CONVERGED | Settled price | Final demand vs. S(t) |
|---|---|---|---|---|
| 100 % to 35 % solar | within 1 to 3 rounds | about round 7 (about 10 s) | $1.57/kWh | 261.9 vs. 264.5 kW |
| 35 % to 10 % solar | within 1 to 3 rounds | about round 7 | $2.45/kWh | 195.1 vs. 197 kW |
| 10 % to 100 % solar | 3 rounds (hits the $0.30 floor) | about round 6 | $0.30/kWh | 430 vs. 440 kW |

(The CONVERGED rounds come from a simulation of the same dynamics; the prices and demands are
from the live run.) At 35 % the equilibrium has the flexible loads shedding about 80 %, low
rooms about 57 %, medium rooms about 17 % and critical rooms 0 %. At 10 % it is about 88 %,
73 %, 47 % and 0 %.

Notes you should know about:

* **Price signal.** With strictly `p + eta*(sum of damped x)`, the price loop inherits the agents'
  inertia, the loop has a fixed determinant of 1 - L = 0.5, and the best possible decay is about
  0.71 per round (10 to 13 rounds). To converge faster, the coordinator prices off each
  agent's *declared* best response x_i* (`target_kw` in the bid), while the physical load
  `demand_kw` still follows the damped update. Set `PRICE_SIGNAL = "physical"` (or env
  `VOLTVIBE_PRICE_SIGNAL=physical`) for the literal formula.
* **Safety margin.** The price targets 99 % of S(t) so demand lands just under the capacity line.
* **Transient overshoot.** During the first rounds after a sudden solar drop the *physical* load is
  still ramping down, so total demand briefly sits above supply (roughly 6 to 9 s). After
  convergence it never breaches supply. This is real inertia, not a bug.
* **eta = 2.0.** I re-tuned it for 10 nodes. At 2.5 the price overshot its target by about 20 %
  on the 100 % to 35 % drop; at 2.0 it moves monotonically.

## Viva Q&A talking points

1. **Why game theory instead of a central cut-off?** A kill-switch needs global knowledge and
   ignores how much each load values its power. Here each room decides for itself, and the
   price carries the scarcity information. The result is welfare-optimal and shedding is
   proportional to willingness to pay, so critical loads (alpha 130, 115) never move while EV
   chargers and water pumps (alpha 18, 14) absorb most of the cut.

2. **Why a logarithmic utility?** It is increasing and strictly concave (diminishing returns),
   which gives a unique best response, a closed form x* = alpha/p - 1, and a unique equilibrium.
   It is also the classic proportional-fairness utility used in network congestion control.

3. **Is this really a Nash Equilibrium, given agents are price takers?** Yes, in the congestion
   game sense with a shared capacity constraint. At (x*, p*) no agent can improve by deviating
   alone. Because the price equals the multiplier of the shared constraint, this is the
   *variational* (generalized) Nash Equilibrium. It coincides with the welfare optimum.

4. **Why damping and a small eta?** Undamped best response with a price feedback loop
   overshoots and oscillates (a high price makes everyone drop, the price falls, everyone jumps
   back). Damping (L = 0.5) and a gain eta = 2.0 keep the loop monotone. In the measured runs the
   price approaches the equilibrium without sign changes.

5. **Why MQTT, and how is the system made robust?** MQTT is lightweight pub/sub, ideal for
   constrained IoT edge devices and loose coupling: agents never talk to each other directly.
   Topics are namespaced with `BASE_TOPIC` so a public broker never mixes our traffic with
   anyone else's. paho-mqtt 2.x uses `CallbackAPIVersion.VERSION2`, clients reconnect
   automatically and re-subscribe in `on_connect`, bids older than 8 s are ignored (a dead agent
   stops counting), brokers fall back in order, and shared state is guarded by `threading.Lock`.

## Files

`config.py` (constants, 10 nodes, shared maths) · `market_coordinator.py` · `building_agents.py` ·
`dashboard.py` · `run_all.py` · `requirements.txt`
