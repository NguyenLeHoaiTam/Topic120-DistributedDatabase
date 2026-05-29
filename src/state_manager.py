import os
import json


class StateManager:
    def __init__(self, filepath):
        self.filepath = filepath
        os.makedirs(os.path.dirname(filepath), exist_ok=True)

    def save(self, state):
        with open(self.filepath, 'w', encoding='utf-8') as f:
            json.dump(state, f, ensure_ascii=False, indent=2, default=str)

    def load(self):
        if not os.path.exists(self.filepath):
            return None
        with open(self.filepath, 'r', encoding='utf-8') as f:
            return json.load(f)

    def clear(self):
        if os.path.exists(self.filepath):
            os.remove(self.filepath)
