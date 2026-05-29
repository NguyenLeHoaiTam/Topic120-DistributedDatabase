# Topic 120 — Multi-Stage Stream Pipeline: Weather Alert System

**Category 12 — Stream Processing & Real-Time Distributed DBs**  
**Course:** Distributed Database Systems  
**Dataset:** `Weather_Sensors` (Temp, Humidity, Pressure) — 50,000 simulated events across 10 Vietnamese provinces

---

## Overview

This project implements a **3-stage distributed stream processing pipeline** that simulates how weather sensor data flows through separate processing nodes in a real-time system.

```
[CSV / Stream]
     │
     ▼
┌─────────────┐     mp.Queue     ┌──────────────────┐     mp.Queue     ┌─────────────────────┐
│  Node A     │ ──────────────▶  │  Node B           │ ──────────────▶  │  Node C              │
│  Clean      │                  │  Transform         │                  │  Aggregate           │
│  remove     │                  │  Celsius → Fahr.   │                  │  Avg Temp/Humidity/  │
│  nulls      │                  │  normalize humidity │                  │  Pressure per County │
└─────────────┘                  └──────────────────┘                  └─────────────────────┘
  Process 1                         Process 2                              Process 3
  (node_clean.py)                   (node_transform.py)                    (node_aggregate.py)
```

Each node runs as a **separate Python process** via `multiprocessing`, simulating independent distributed nodes communicating over queues.

**Key metrics measured:**
- Per-stage latency: avg, median, P95, max (nanosecond precision)
- End-to-end latency: T_exit − T_entry
- Bottleneck identification
- Watermark-based late event handling (allowed lateness window)
- Tumbling window aggregation (30s and 60s variants)
- State checkpointing for crash recovery

---

## Project Structure

```
Topic120/
├── README.md                    ← This file
├── requirements.txt             ← Python dependencies
├── dashboard.py                 ← Streamlit interactive dashboard
│
├── src/
│   ├── generator.py             ← Generate weather_sensors.csv dataset
│   ├── main_30s.py              ← Run pipeline with 30-second tumbling windows
│   ├── main_60s.py              ← Run pipeline with 60-second tumbling windows
│   ├── node_clean.py            ← Stage 1: Remove nulls, deduplicate
│   ├── node_transform.py        ← Stage 2: Celsius→Fahrenheit, normalize humidity
│   ├── node_aggregate.py        ← Stage 3: Tumbling window aggregation per county
│   ├── watermark.py             ← Watermark processor for late event handling
│   ├── windowing.py             ← TumblingWindow with state serialization
│   ├── metrics.py               ← LatencyTracker with P95/bottleneck detection
│   ├── state_manager.py         ← JSON checkpoint save/load for each node
│   └── failure_sim.py           ← Node failure simulation (kills Node B mid-run)
│
├── data/
│   ├── weather_sensors.csv      ← Generated dataset (50,000 rows)
│   └── checkpoints/             ← Per-node JSON state checkpoints
│       ├── clean_30s.json
│       ├── transform_30s.json
│       ├── aggregate_30s.json
│       ├── clean_60s.json
│       ├── transform_60s.json
│       └── aggregate_60s.json
│
└── results/
    ├── report_30s.txt           ← Latency + aggregation report (30s windows)
    ├── report_60s.txt           ← Latency + aggregation report (60s windows)
    └── failure_log.txt          ← Output of failure simulation
```

---

## Requirements

- Python 3.9 or higher
- Tested on Python 3.10 / 3.11 / 3.12

Install dependencies:

```bash
pip install -r requirements.txt
```

**requirements.txt:**
```
pandas
matplotlib
numpy
streamlit
plotly
psutil
```

---

## How to Run

### Step 1 — Generate the dataset

```bash
python src/generator.py
```

Creates `data/weather_sensors.csv` with 50,000 weather sensor events:
- **Columns:** `event_id`, `event_time`, `arrival_time`, `temperature_C`, `humidity`, `pressure`, `county`, `sensor_id`
- **Counties:** 10 Vietnamese provinces (Hà Nội, TP Hồ Chí Minh, Đà Nẵng, Hải Phòng, Cần Thơ, Huế, Đà Lạt, Nha Trang, Vũng Tàu, Quảng Ninh)
- **Out-of-order events:** `event_time` is randomly offset ±30 seconds from `arrival_time` to simulate real-world network delay
- **Null rate:** ~3% of rows have null temperature, humidity, or pressure (for Stage 1 testing)

---

### Step 2 — Run the batch pipeline

**Option A — 60-second tumbling windows (recommended):**

```bash
python src/main_60s.py
```

**Option B — 30-second tumbling windows:**

```bash
python src/main_30s.py
```

Both scripts:
1. Spawn 3 separate OS processes (Node A, B, C)
2. Feed all 50,000 CSV rows through the pipeline
3. Print a latency analysis report identifying the bottleneck stage
4. Save the report to `results/report_60s.txt` or `results/report_30s.txt`
5. Save per-node state to `data/checkpoints/`

**Example output (60s window):**
```
============================================================
WEATHER ALERT PIPELINE - LATENCY ANALYSIS REPORT
============================================================
Total events: 50000  |  Wall-clock time: 214s  |  Throughput: 233 events/sec

  [1. Clean (remove nulls)]   Avg: 0.002 ms  P95: 0.004 ms
  [2. Transform (C->F)]       Avg: 0.004 ms  P95: 0.008 ms
  [3. Aggregate (avg/county)] Avg: 0.010 ms  P95: 0.021 ms

  >>> BOTTLENECK: [3. Aggregate (avg/county)] with avg 0.010 ms
```

---

### Step 3 — Run the Streamlit dashboard (interactive)

```bash
streamlit run dashboard.py
```

Then open `http://localhost:8501` in your browser.

The dashboard lets you:
- Adjust window size (30s or 60s)
- Adjust allowed lateness (0–60 seconds)
- Choose how many events to process (500–50,000)
- View pipeline stage statistics, window aggregation results, and temperature/humidity trend charts per county

---

### Step 4 — Run the failure simulation (Node B crash demo)

```bash
python src/failure_sim.py
```

This script demonstrates what happens when **Node B (Transform) is killed** after processing 500 events:

- Node B exits with `sys.exit(1)` (simulated crash / SIGKILL)
- Node C detects upstream silence via `queue.get(timeout=5s)`
- Node C saves its partial aggregation state to checkpoint
- A full failure log is saved to `results/failure_log.txt`
- The log shows how the system can recover by restarting Node B from its last checkpoint

This is the "failure case" scenario required for the screen recording proof.

---

## Pipeline Design Details

### Stage 1 — Clean (Node A)

- **Input:** raw event dict from CSV
- **Operations:** drop null fields (`temperature_C`, `humidity`, `pressure`), deduplicate by `event_id`
- **Output:** clean event dict forwarded to Node B
- **State:** `processed_count`, `dropped_count`, `seen_ids` → saved to `clean_*.json`

### Stage 2 — Transform (Node B)

- **Input:** clean event dict
- **Operations:**
  - `temperature_F = temperature_C × 9/5 + 32` (Celsius → Fahrenheit)
  - `humidity_normalized = humidity / 100` (0–100% → 0.0–1.0)
- **Output:** enriched event dict forwarded to Node C
- **State:** `processed_count` → saved to `transform_*.json`

### Stage 3 — Aggregate (Node C)

- **Input:** transformed event dict
- **Watermark check:** drops events older than `max_event_time − allowed_lateness`
- **Window:** TumblingWindow groups events by `county` and `window_key` (epoch-aligned)
- **Aggregations per county per window:** `avg_temperature_F`, `avg_humidity`, `avg_pressure`
- **Output:** list of window result rows to `result_queue`
- **State:** full window data + event times → saved to `aggregate_*.json`

### Inter-node Communication

Nodes communicate via `multiprocessing.Queue` (bounded, `maxsize=500`). A `None` sentinel signals end-of-stream. A separate `ready_queue` ensures all nodes are alive before the producer starts sending events.

### Watermark & Late Event Handling

```
watermark = max_event_time_seen − allowed_lateness
if event_time < watermark:
    DROP event  (too late to include in any window)
```

This follows the **event-time watermark** approach described in Özsu & Valduriez Chapter 22 (stream processing fundamentals).

### State Checkpointing

Every 500 events, each node serializes its current state to a JSON checkpoint file. On restart, nodes call `state_mgr.load()` and resume from the saved state. This allows partial crash recovery without reprocessing the entire dataset.

---

## Theoretical Background (Özsu & Valduriez)

| Concept | Implementation |
|---|---|
| Event-time vs processing-time | `event_time` vs `arrival_time` columns; watermark uses event-time |
| Watermark / late data handling | `WatermarkProcessor` class with configurable `allowed_lateness` |
| Tumbling windows | `TumblingWindow` with epoch-aligned `window_key` |
| Distributed state management | Per-node `StateManager` with JSON checkpoint files |
| Pipeline parallelism | 3 separate OS processes via `multiprocessing`; bounded queues |
| Bottleneck analysis | `LatencyTracker` with P95 and bottleneck identification |

---

## Grading Criteria Coverage

| Criterion | Status | Implementation |
|---|---|---|
| Correct use of Event-Time windowing | ✅ | `TumblingWindow` with watermark-based late event drop |
| State management & checkpointing | ✅ | JSON checkpoint every 500 events per node |
| High-resolution latency analysis | ✅ | `perf_counter_ns()`, avg/median/P95/max per stage |
| Bottleneck identification | ✅ | `identify_bottleneck()` in LatencyTracker |
| Robustness / failure handling | ✅ | `failure_sim.py` with timeout-based upstream crash detection |
| Dashboard / live visualization | ✅ | Streamlit + Plotly dashboard |
| Dataset correct (Temp/Humidity/Pressure) | ✅ | `weather_sensors.csv` with 10 Vietnamese counties |
| 3 distinct pipeline stages | ✅ | node_clean, node_transform, node_aggregate |
| Out-of-order event simulation | ✅ | event_time offset ±30s from arrival_time |
| Two window size variants | ✅ | main_30s.py and main_60s.py |

---

## Notes

- On Windows, `multiprocessing` requires the `if __name__ == '__main__':` guard — all entry-point scripts include this.
- On macOS (Python 3.8+), the default start method changed from `fork` to `spawn`. If you see issues, add `mp.set_start_method('fork')` at the top of `main_*.py`.
- The `data/checkpoints/` directory is created automatically. You can delete checkpoint files to force a fresh run.
- The dashboard runs the pipeline in a single process (no multiprocessing) for Streamlit compatibility, but the batch scripts (`main_30s.py`, `main_60s.py`) use true multi-process distribution.
