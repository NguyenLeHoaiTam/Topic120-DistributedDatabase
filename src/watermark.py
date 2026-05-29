from datetime import timedelta


class WatermarkProcessor:
    def __init__(self, allowed_lateness_seconds=10):
        self.allowed_lateness = timedelta(seconds=allowed_lateness_seconds)
        self.max_event_time = None

    def process_event(self, event_time):
        if self.max_event_time is None:
            self.max_event_time = event_time
        self.max_event_time = max(self.max_event_time, event_time)
        watermark = self.max_event_time - self.allowed_lateness
        if event_time < watermark:
            return 'DROP'
        return 'PROCESS'
