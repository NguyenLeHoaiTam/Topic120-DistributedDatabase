import os
import sys
import time


def node_aggregate(input_queue, result_queue, checkpoint_path, timing_list, ready_queue, window_size=60):
    sys.path.insert(0, os.path.dirname(__file__))
    from windowing import TumblingWindow
    from state_manager import StateManager

    ready_queue.put('READY')

    state_mgr = StateManager(checkpoint_path)
    state = state_mgr.load()
    window = TumblingWindow(window_size_seconds=window_size)
    if state and 'window_state' in state:
        window.restore_state(state['window_state'])

    processed_count = state.get('processed_count', 0) if state else 0
    dropped_count = state.get('dropped_count', 0) if state else 0

    while True:
        event = input_queue.get()
        if event is None:
            results = window.get_window_results()
            if result_queue is not None:
                result_queue.put(results)
                result_queue.put(None)
            state_mgr.save({
                'processed_count': processed_count,
                'dropped_count': dropped_count,
                'window_state': window.get_state(),
            })
            break

        t_entry = time.perf_counter_ns()
        status = window.add_event(event)
        t_exit = time.perf_counter_ns()
        if status == 'DROP':
            dropped_count += 1
        else:
            processed_count += 1
            timing_list.append({
                'stage': 'aggregate',
                'event_id': event['event_id'],
                'entry': t_entry,
                'exit': t_exit,
            })

        if (processed_count + dropped_count) % 500 == 0:
            state_mgr.save({
                'processed_count': processed_count,
                'dropped_count': dropped_count,
                'window_state': window.get_state(),
            })
