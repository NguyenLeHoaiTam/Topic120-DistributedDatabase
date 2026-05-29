import os
import sys
import pandas as pd
import random
from datetime import datetime, timedelta

COUNTIES = [
    'Hà Nội', 'TP Hồ Chí Minh', 'Đà Nẵng', 'Hải Phòng', 'Cần Thơ',
    'Huế', 'Đà Lạt', 'Nha Trang', 'Vũng Tàu', 'Quảng Ninh'
]

NULL_RATE = 0.03

base_dir = os.path.join(os.path.dirname(__file__), '..')

rows = []
base_time = datetime.now().replace(microsecond=0)

for i in range(50000):
    arrival_time = base_time + timedelta(seconds=i)
    event_offset = i + random.randint(-30, 30)
    event_time = base_time + timedelta(seconds=max(0, event_offset))

    temp = None if random.random() < NULL_RATE else round(random.uniform(10.0, 40.0), 1)
    humidity = None if random.random() < NULL_RATE else round(random.uniform(20.0, 100.0), 1)
    pressure = None if random.random() < NULL_RATE else round(random.uniform(980.0, 1050.0), 1)

    rows.append({
        'event_id': i,
        'event_time': event_time,
        'arrival_time': arrival_time,
        'temperature_C': temp,
        'humidity': humidity,
        'pressure': pressure,
        'county': random.choice(COUNTIES),
        'sensor_id': random.randint(1, 50),
    })

out_path = os.path.join(base_dir, 'data', 'weather_sensors.csv')
os.makedirs(os.path.dirname(out_path), exist_ok=True)
pd.DataFrame(rows).to_csv(out_path, index=False)

null_count = sum(1 for r in rows if r['temperature_C'] is None or r['humidity'] is None or r['pressure'] is None)
sys.stdout.reconfigure(encoding='utf-8')
print(f'Generated {len(rows)} weather events -> {out_path}')
print(f'  Null rows: ~{null_count} ({null_count/len(rows)*100:.1f}%)')
print(f'  Counties: {", ".join(COUNTIES)}')
