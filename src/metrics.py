import time
import psutil
from collections import defaultdict


class LatencyTracker:
    def __init__(self):
        self.stage_times = defaultdict(list)
        self.e2e_times = []
        self.t_entry = None

    def mark_entry(self):
        self.t_entry = time.perf_counter_ns()

    def mark_stage(self, stage_name):
        now = time.perf_counter_ns()
        self.stage_times[stage_name].append(now)

    def mark_exit(self):
        now = time.perf_counter_ns()
        if self.t_entry is not None:
            self.e2e_times.append(now - self.t_entry)

    def compute_latency(self, timestamps_ns):
        if len(timestamps_ns) < 2:
            return {}
        diffs = [timestamps_ns[i+1] - timestamps_ns[i] for i in range(len(timestamps_ns)-1)]
        if not diffs:
            return {}
        total = sum(diffs)
        count = len(diffs)
        avg_ns = total / count
        sorted_diffs = sorted(diffs)
        median_ns = sorted_diffs[count // 2]
        p95_ns = sorted_diffs[int(count * 0.95)]
        max_ns = max(diffs)
        return {
            'avg_ms': round(avg_ns / 1_000_000, 3),
            'median_ms': round(median_ns / 1_000_000, 3),
            'p95_ms': round(p95_ns / 1_000_000, 3),
            'max_ms': round(max_ns / 1_000_000, 3),
            'count': count,
        }

    def get_stage_latencies(self):
        results = {}
        for stage, stamps in self.stage_times.items():
            results[stage] = self.compute_latency(stamps)
        return results

    def get_e2e_latency(self):
        return self.compute_latency([0] + self.e2e_times) if self.e2e_times else {}

    def get_throughput(self, total_events, elapsed_ns):
        if elapsed_ns <= 0:
            return 0
        return round(total_events / (elapsed_ns / 1e9), 2)

    def identify_bottleneck(self):
        stage_lats = self.get_stage_latencies()
        if not stage_lats:
            return None
        bottleneck = max(stage_lats.items(), key=lambda x: x[1].get('avg_ms', 0))
        return bottleneck[0], bottleneck[1]['avg_ms']

    def report(self, total_events, elapsed_ns):
        lines = []
        lines.append('=' * 60)
        lines.append('LATENCY ANALYSIS REPORT')
        lines.append('=' * 60)
        lines.append(f'Total events processed: {total_events}')
        lines.append(f'Total wall-clock time: {elapsed_ns/1e9:.3f}s')
        lines.append(f'Throughput: {self.get_throughput(total_events, elapsed_ns):.2f} events/sec')
        lines.append('')

        stage_lats = self.get_stage_latencies()
        for stage, lat in sorted(stage_lats.items()):
            lines.append(f'  [{stage}]')
            lines.append(f'    Avg latency:    {lat["avg_ms"]:.3f} ms')
            lines.append(f'    Median latency: {lat["median_ms"]:.3f} ms')
            lines.append(f'    P95 latency:    {lat["p95_ms"]:.3f} ms')
            lines.append(f'    Max latency:    {lat["max_ms"]:.3f} ms')
            lines.append(f'    Events traced:  {lat["count"]}')
            lines.append('')

        e2e = self.get_e2e_latency()
        if e2e:
            lines.append(f'  [END-TO-END]')
            lines.append(f'    Avg latency:    {e2e["avg_ms"]:.3f} ms')
            lines.append(f'    Median latency: {e2e["median_ms"]:.3f} ms')
            lines.append(f'    P95 latency:    {e2e["p95_ms"]:.3f} ms')
            lines.append(f'    Max latency:    {e2e["max_ms"]:.3f} ms')
            lines.append('')

        bottleneck = self.identify_bottleneck()
        if bottleneck:
            lines.append(f'  >>> BOTTLENECK: [{bottleneck[0]}] with avg {bottleneck[1]:.3f} ms')
            lines.append('')

        cpu = psutil.cpu_percent(interval=None)
        mem = psutil.virtual_memory()
        lines.append(f'  [SYSTEM]')
        lines.append(f'    CPU usage:  {cpu}%')
        lines.append(f'    Memory:     {mem.used / 1e9:.2f} GB / {mem.total / 1e9:.2f} GB')
        lines.append('=' * 60)
        return '\n'.join(lines)


class EventTimer:
    def __init__(self):
        self.stages = {}
        self.events = 0

    def start_event(self):
        self.stages['entry'] = time.perf_counter_ns()
        self.events += 1

    def end_event(self):
        self.stages['exit'] = time.perf_counter_ns()

    def record_stage(self, name):
        self.stages[name] = time.perf_counter_ns()

    def get_entry_exit(self):
        return self.stages.get('entry'), self.stages.get('exit')
