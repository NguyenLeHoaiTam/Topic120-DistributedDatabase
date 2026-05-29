from datetime import datetime, timedelta
from collections import defaultdict


class TumblingWindow:
    def __init__(self, window_size_seconds=60):
        self.window_size = timedelta(seconds=window_size_seconds)
        self.max_event_time = None
        self.allowed_lateness = timedelta(seconds=10)
        self.windows = defaultdict(lambda: defaultdict(list))

    def get_window_key(self, event_time):
        epoch = datetime(1970, 1, 1)
        total_seconds = int((event_time - epoch).total_seconds())
        window_start = (total_seconds // int(self.window_size.total_seconds())) * int(self.window_size.total_seconds())
        window_end = window_start + int(self.window_size.total_seconds())
        return (window_start, window_end)

    def update_watermark(self, event_time):
        if self.max_event_time is None or event_time > self.max_event_time:
            self.max_event_time = event_time

    def is_late(self, event_time):
        if self.max_event_time is None:
            return False
        watermark = self.max_event_time - self.allowed_lateness
        return event_time < watermark

    def add_event(self, event):
        event_time = event['event_time']
        self.update_watermark(event_time)
        if self.is_late(event_time):
            return 'DROP'
        win_key = self.get_window_key(event_time)
        county = event['county']
        for field in ['temperature_C', 'temperature_F', 'humidity', 'pressure']:
            if field in event and event[field] is not None:
                self.windows[win_key][county].append({
                    'field': field,
                    'value': event[field],
                })
        return 'PROCESS'

    def get_window_results(self):
        results = []
        for win_key in sorted(self.windows.keys()):
            win_start, win_end = win_key
            county_data = self.windows[win_key]
            for county, records in county_data.items():
                groups = defaultdict(list)
                for rec in records:
                    groups[rec['field']].append(rec['value'])
                row = {
                    'window_start': datetime(1970, 1, 1) + timedelta(seconds=win_start),
                    'window_end': datetime(1970, 1, 1) + timedelta(seconds=win_end),
                    'county': county,
                }
                if 'temperature_F' in groups:
                    row['avg_temperature_F'] = round(sum(groups['temperature_F']) / len(groups['temperature_F']), 2)
                elif 'temperature_C' in groups:
                    row['avg_temperature_F'] = round((sum(groups['temperature_C']) / len(groups['temperature_C'])) * 9/5 + 32, 2)
                if 'humidity' in groups:
                    row['avg_humidity'] = round(sum(groups['humidity']) / len(groups['humidity']), 2)
                if 'pressure' in groups:
                    row['avg_pressure'] = round(sum(groups['pressure']) / len(groups['pressure']), 2)
                results.append(row)
        return results

    def get_state(self):
        serializable = {}
        for win_key, county_dict in self.windows.items():
            sk = f"{win_key[0]}:{win_key[1]}"
            serializable[sk] = {}
            for county, records in county_dict.items():
                serializable[sk][county] = records
        return {
            'window_size_seconds': int(self.window_size.total_seconds()),
            'max_event_time': self.max_event_time.isoformat() if self.max_event_time else None,
            'allowed_lateness_seconds': int(self.allowed_lateness.total_seconds()),
            'windows': serializable,
        }

    def restore_state(self, state):
        self.window_size = timedelta(seconds=state['window_size_seconds'])
        self.allowed_lateness = timedelta(seconds=state['allowed_lateness_seconds'])
        self.max_event_time = datetime.fromisoformat(state['max_event_time']) if state.get('max_event_time') else None
        self.windows = defaultdict(lambda: defaultdict(list))
        for sk, county_dict in state['windows'].items():
            parts = sk.split(':')
            win_key = (int(parts[0]), int(parts[1]))
            for county, records in county_dict.items():
                self.windows[win_key][county] = records
