import os
import sys
import time


def node_transform(input_queue, output_queue, checkpoint_path, timing_list, ready_queue):
    sys.path.insert(0, os.path.dirname(__file__))
    from state_manager import StateManager

    ready_queue.put('READY')

    state_mgr = StateManager(checkpoint_path)
    state = state_mgr.load() or {}
    processed_count = state.get('processed_count', 0)

    while True:
        event = input_queue.get()
        if event is None:
            output_queue.put(None)
            state_mgr.save({'processed_count': processed_count})
            break

        t_entry = time.perf_counter_ns()
        if event.get('temperature_C') is not None:
            event['temperature_F'] = round(event['temperature_C'] * 9/5 + 32, 2)
        humidity = event.get('humidity')
        if humidity is not None:
            event['humidity_normalized'] = round(humidity / 100, 4)
        t_exit = time.perf_counter_ns()
        processed_count += 1
        timing_list.append({
            'stage': 'transform',
            'event_id': event['event_id'],
            'entry': t_entry,
            'exit': t_exit,
        })
        output_queue.put(event)

        if processed_count % 500 == 0:
            state_mgr.save({'processed_count': processed_count})
