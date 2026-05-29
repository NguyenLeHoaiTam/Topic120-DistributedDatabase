import os
import sys
import time
import multiprocessing as mp
import pandas as pd

sys.path.insert(0, os.path.join(os.path.dirname(__file__)))

from node_clean import node_clean
from node_transform import node_transform
from node_aggregate import node_aggregate


def compute_stage_latency(timing_data, stage_name):
    entries = [t for t in timing_data if t['stage'] == stage_name]
    if not entries:
        return {}
    diffs = [e['exit'] - e['entry'] for e in entries]
    avg_ns = sum(diffs) / len(diffs)
    sorted_diffs = sorted(diffs)
    count = len(sorted_diffs)
    return {
        'avg_ms': round(avg_ns / 1_000_000, 3),
        'median_ms': round(sorted_diffs[count // 2] / 1_000_000, 3),
        'p95_ms': round(sorted_diffs[int(count * 0.95)] / 1_000_000, 3),
        'max_ms': round(max(diffs) / 1_000_000, 3),
        'count': count,
    }


def build_report(timing_data, total_events, elapsed_ns, window_size, window_results):
    lines = []
    lines.append('=' * 60)
    lines.append('WEATHER ALERT PIPELINE - LATENCY ANALYSIS REPORT')
    lines.append('=' * 60)
    lines.append(f'Total events: {total_events}')
    lines.append(f'Wall-clock time: {elapsed_ns/1e9:.3f}s')
    lines.append(f'Throughput: {round(total_events / (elapsed_ns / 1e9), 2)} events/sec')
    lines.append(f'Window size: {window_size}s')
    lines.append('')

    stages = {'clean': '1. Clean (remove nulls)',
              'transform': '2. Transform (C->F)',
              'aggregate': '3. Aggregate (avg/county)'}
    latencies = {}
    for sk, name in stages.items():
        lat = compute_stage_latency(timing_data, sk)
        latencies[sk] = lat
        if lat:
            lines.append(f'  [{name}]')
            lines.append(f'    Avg latency:    {lat["avg_ms"]:.3f} ms')
            lines.append(f'    Median latency: {lat["median_ms"]:.3f} ms')
            lines.append(f'    P95 latency:    {lat["p95_ms"]:.3f} ms')
            lines.append(f'    Max latency:    {lat["max_ms"]:.3f} ms')
            lines.append(f'    Events traced:  {lat["count"]}')
            lines.append('')

    if latencies:
        bottleneck_stage = max(latencies, key=lambda s: latencies[s].get('avg_ms', 0))
        bottleneck_name = stages[bottleneck_stage]
        bottleneck_lat = latencies[bottleneck_stage].get('avg_ms', 0)
        lines.append(f'  >>> BOTTLENECK: [{bottleneck_name}] with avg {bottleneck_lat:.3f} ms')
        lines.append('')

    lines.append('=' * 60)
    lines.append(f'WINDOW AGGREGATION RESULTS (window={window_size}s)')
    lines.append('=' * 60)
    lines.append(f'  Total county-window records: {len(window_results)}')
    lines.append('')
    if window_results:
        counties = sorted(set(r['county'] for r in window_results))
        lines.append(f'  Counties: {", ".join(counties)}')
        lines.append('')
        lines.append(f'  {"Window Start":<22s} {"County":<18s} {"Avg Temp(F)":<14s} {"Avg Humidity":<14s} {"Avg Pressure":<14s}')
        lines.append('  ' + '-' * 82)
        for wr in window_results[:30]:
            ws = wr['window_start'].strftime('%Y-%m-%d %H:%M:%S')
            af = wr.get('avg_temperature_F', 'N/A')
            ah = wr.get('avg_humidity', 'N/A')
            ap = wr.get('avg_pressure', 'N/A')
            lines.append(f'  {ws:<22s} {wr["county"]:<18s} {str(af):<14s} {str(ah):<14s} {str(ap):<14s}')
        if len(window_results) > 30:
            lines.append(f'  ... and {len(window_results) - 30} more records')
    lines.append('')
    lines.append('=' * 60)
    return '\n'.join(lines)


if __name__ == '__main__':
    mp.freeze_support()
    if hasattr(sys.stdout, 'reconfigure'):
        sys.stdout.reconfigure(encoding='utf-8')

    base_dir = os.path.join(os.path.dirname(__file__), '..')
    csv_path = os.path.join(base_dir, 'data', 'weather_sensors.csv')
    report_path = os.path.join(base_dir, 'results', 'report_60s.txt')
    chk_dir = os.path.join(base_dir, 'data', 'checkpoints')
    os.makedirs(chk_dir, exist_ok=True)
    os.makedirs(os.path.join(base_dir, 'results', 'charts'), exist_ok=True)

    WINDOW_SIZE = 60

    print('=' * 60)
    print(f'WEATHER ALERT PIPELINE - Window Size: {WINDOW_SIZE}s')
    print('=' * 60)
    print('Stages: [1] Clean nulls, [2] Transform C->F, [3] Aggregate per County')
    print('Distribution: 3 nodes via multiprocessing')
    print('=' * 60)

    logs = pd.read_csv(csv_path)
    logs['event_time'] = pd.to_datetime(logs['event_time'])
    logs['arrival_time'] = pd.to_datetime(logs['arrival_time'])

    mgr = mp.Manager()
    tl = mgr.list()

    q1 = mp.Queue(maxsize=500)
    q2 = mp.Queue(maxsize=500)
    q3 = mp.Queue(maxsize=500)
    rq = mp.Queue()
    result_q = mp.Queue()

    p1 = mp.Process(target=node_clean, args=(q1, q2, os.path.join(chk_dir, 'clean_60s.json'), tl, rq))
    p2 = mp.Process(target=node_transform, args=(q2, q3, os.path.join(chk_dir, 'transform_60s.json'), tl, rq))
    p3 = mp.Process(target=node_aggregate, args=(q3, result_q, os.path.join(chk_dir, 'aggregate_60s.json'), tl, rq, WINDOW_SIZE))

    print('Starting 3 nodes...', flush=True)
    p1.start(); p2.start(); p3.start()

    ready = 0
    while ready < 3:
        rq.get(timeout=60)
        ready += 1
        print(f'  Node ready ({ready}/3)', flush=True)

    print(f'Sending {len(logs)} CSV events...', flush=True)
    t_start = time.perf_counter_ns()
    for _, row in logs.iterrows():
        event = row.to_dict()
        for k, v in event.items():
            if isinstance(v, pd.Timestamp):
                event[k] = v.to_pydatetime()
        q1.put(event)
    q1.put(None)

    p1.join(timeout=180)
    p2.join(timeout=180)
    p3.join(timeout=180)
    t_end = time.perf_counter_ns()
    elapsed_ns = t_end - t_start

    print(f'Nodes: clean={p1.exitcode}, transform={p2.exitcode}, aggregate={p3.exitcode}', flush=True)

    window_results = []
    while True:
        try:
            item = result_q.get(timeout=2)
            if item is None:
                break
            window_results.extend(item)
        except:
            break

    timing_data = list(tl)
    print(f'Window records: {len(window_results)}', flush=True)
    print(f'Timing entries: {len(timing_data)}', flush=True)

    report_text = build_report(timing_data, len(logs), elapsed_ns, WINDOW_SIZE, window_results)

    with open(report_path, 'w', encoding='utf-8') as f:
        f.write(report_text)

    print(report_text)
    print(f'\nTotal time: {elapsed_ns/1e9:.2f}s')
    print(f'Report saved: {report_path}')
