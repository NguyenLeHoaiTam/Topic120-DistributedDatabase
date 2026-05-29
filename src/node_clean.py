import os
import sys
import time


def node_clean(input_queue, output_queue, checkpoint_path, timing_list, ready_queue):
    sys.path.insert(0, os.path.dirname(__file__))
    from state_manager import StateManager

    ready_queue.put('READY')

    state_mgr = StateManager(checkpoint_path)
    state = state_mgr.load() or {}
    processed_count = state.get('processed_count', 0)
    dropped_count = state.get('dropped_count', 0)
    seen_ids = set(state.get('seen_ids', []))

    while True:
        event = input_queue.get()
        if event is None:
            output_queue.put(None)
            state_mgr.save({
                'processed_count': processed_count,
                'dropped_count': dropped_count,
                'seen_ids': list(seen_ids),
            })
            break

        if event['event_id'] in seen_ids:
            dropped_count += 1
            continue
        seen_ids.add(event['event_id'])

        t_entry = time.perf_counter_ns()
        has_null = any(
            event.get(f) is None
            for f in ['temperature_C', 'humidity', 'pressure']
        )
        if has_null:
            dropped_count += 1
            continue

        processed_count += 1
        t_exit = time.perf_counter_ns()
        timing_list.append({
            'stage': 'clean',
            'event_id': event['event_id'],
            'entry': t_entry,
            'exit': t_exit,
        })
        output_queue.put(event)

        if processed_count % 500 == 0:
            state_mgr.save({
                'processed_count': processed_count,
                'dropped_count': dropped_count,
                'seen_ids': list(seen_ids),
            })
