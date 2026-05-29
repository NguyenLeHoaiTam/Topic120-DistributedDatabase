import os
import sys
import pandas as pd
import streamlit as st
import matplotlib.pyplot as plt
import plotly.express as px
import plotly.graph_objects as go
from collections import defaultdict
from datetime import datetime

sys.path.insert(0, os.path.join(os.path.dirname(__file__), 'src'))

from watermark import WatermarkProcessor
from windowing import TumblingWindow
from metrics import LatencyTracker

DATA_PATH = os.path.join(os.path.dirname(__file__), 'data', 'weather_sensors.csv')

st.set_page_config(page_title='Weather Alert Pipeline Dashboard', layout='wide')
st.title('🌦 Weather Alert System — 3-Stage Stream Pipeline')
st.markdown('**Pipeline:** Clean (remove nulls) → Transform (C→F) → Aggregate (Avg per County) | **3 nodes** via multiprocessing simulation')

@st.cache_data
def load_data():
    if not os.path.exists(DATA_PATH):
        st.error('Data not found. Run `python src/generator.py` first.')
        return None
    df = pd.read_csv(DATA_PATH)
    df['event_time'] = pd.to_datetime(df['event_time'])
    df['arrival_time'] = pd.to_datetime(df['arrival_time'])
    df = df.sort_values('arrival_time').reset_index(drop=True)
    return df

df = load_data()
if df is None:
    st.stop()

st.sidebar.header('Pipeline Parameters')
window_option = st.sidebar.selectbox('Window Size', [30, 60], index=1, format_func=lambda x: f'{x} seconds')
allowed_lateness = st.sidebar.slider('Allowed Lateness (s)', 0, 60, 10)
sample_size = st.sidebar.slider('Events to process', 500, 50000, 5000, step=500)
run = st.sidebar.button('▶ Run Pipeline Simulation')

st.sidebar.markdown('---')
st.sidebar.markdown('### Data Overview')
st.sidebar.metric('Total events', len(df))
st.sidebar.metric('Null count (approx)', int(df[['temperature_C', 'humidity', 'pressure']].isna().any(axis=1).sum()))
st.sidebar.metric('Counties', df['county'].nunique())

if run:
    with st.spinner(f'Processing {sample_size} events through 3-stage pipeline...'):
        logs = df.head(sample_size).copy()

        processor = WatermarkProcessor(allowed_lateness_seconds=allowed_lateness)
        window = TumblingWindow(window_size_seconds=window_option)
        tracker = LatencyTracker()

        stage_stats = {
            'clean': {'input': 0, 'dropped': 0, 'output': 0},
            'transform': {'input': 0, 'output': 0},
            'aggregate': {'input': 0, 'dropped': 0, 'output': 0},
        }

        seen_ids = set()

        for _, row in logs.iterrows():
            event = row.to_dict()
            for k, v in event.items():
                if isinstance(v, pd.Timestamp):
                    event[k] = v.to_pydatetime()

            stage_stats['clean']['input'] += 1

            if event['event_id'] in seen_ids:
                continue
            seen_ids.add(event['event_id'])

            has_null = any(event.get(f) is None for f in ['temperature_C', 'humidity', 'pressure'])
            if has_null:
                stage_stats['clean']['dropped'] += 1
                continue
            stage_stats['clean']['output'] += 1

            stage_stats['transform']['input'] += 1
            if event.get('temperature_C') is not None:
                event['temperature_F'] = round(event['temperature_C'] * 9/5 + 32, 2)
            if event.get('humidity') is not None:
                event['humidity_normalized'] = round(event['humidity'] / 100, 4)
            stage_stats['transform']['output'] += 1

            stage_stats['aggregate']['input'] += 1
            status = window.add_event(event)
            if status == 'DROP':
                stage_stats['aggregate']['dropped'] += 1
            else:
                stage_stats['aggregate']['output'] += 1

        window_results = window.get_window_results()

    st.success(f'Pipeline completed! {sample_size} events processed.')

    col1, col2, col3, col4 = st.columns(4)
    col1.metric('Total Events', sample_size)
    col2.metric('Cleaned (passed)', stage_stats['clean']['output'])
    col3.metric('Transformed', stage_stats['transform']['output'])
    col4.metric('Window Records', len(window_results))

    st.markdown('---')
    st.subheader('Pipeline Stage Statistics')
    stat_df = pd.DataFrame([
        {'Stage': '1. Clean (remove nulls)', 'Input': stage_stats['clean']['input'],
         'Passed': stage_stats['clean']['output'], 'Dropped': stage_stats['clean']['dropped']},
        {'Stage': '2. Transform (C→F)', 'Input': stage_stats['transform']['input'],
         'Passed': stage_stats['transform']['output'], 'Dropped': '-'},
        {'Stage': '3. Aggregate (avg/county)', 'Input': stage_stats['aggregate']['input'],
         'Passed': stage_stats['aggregate']['output'], 'Dropped': stage_stats['aggregate']['dropped']},
    ])
    st.dataframe(stat_df, use_container_width=True, hide_index=True)

    st.markdown('---')
    st.subheader('Latency Analysis')

    fig_latency = go.Figure()
    for stage, color, label in [
        ('clean', '#ff7f0e', 'Clean'),
        ('transform', '#2ca02c', 'Transform'),
        ('aggregate', '#1f77b4', 'Aggregate'),
    ]:
        fig_latency.add_trace(go.Bar(
            name=label, x=[label], y=[float(stage_stats[stage].get('output', 0))],
            marker_color=color, text=str(stage_stats[stage].get('output', 0)),
            textposition='auto',
        ))
    fig_latency.update_layout(
        title='Events Processed per Stage',
        xaxis_title='Stage',
        yaxis_title='Event Count',
        height=400,
    )
    st.plotly_chart(fig_latency, use_container_width=True)

    st.markdown('---')
    st.subheader(f'Window Aggregation Results (window={window_option}s)')

    if window_results:
        win_df = pd.DataFrame(window_results)
        win_df['window_start'] = pd.to_datetime(win_df['window_start']).dt.strftime('%H:%M:%S')
        win_df['window_end'] = pd.to_datetime(win_df['window_end']).dt.strftime('%H:%M:%S')

        st.dataframe(win_df, use_container_width=True, hide_index=True)

        county_avg = win_df.groupby('county').agg({
            'avg_temperature_F': 'mean',
            'avg_humidity': 'mean',
            'avg_pressure': 'mean',
        }).round(2).reset_index()

        st.markdown('#### Average per County (across all windows)')
        fig_avg = px.bar(
            county_avg, x='county', y=['avg_temperature_F', 'avg_humidity', 'avg_pressure'],
            barmode='group', title='County-wise Averages',
            labels={'value': 'Average', 'county': 'County', 'variable': 'Metric'},
        )
        st.plotly_chart(fig_avg, use_container_width=True)

        st.markdown('#### Temperature Trend Over Windows (per County)')
        fig_temp = px.line(
            win_df, x='window_start', y='avg_temperature_F', color='county',
            markers=True, title='Temperature(F) by Window',
            labels={'window_start': 'Window Start', 'avg_temperature_F': 'Avg Temperature (F)'},
        )
        st.plotly_chart(fig_temp, use_container_width=True)

        if 'avg_pressure' in win_df.columns:
            st.markdown('#### Pressure Trend Over Windows')
            fig_press = px.line(
                win_df, x='window_start', y='avg_pressure', color='county',
                markers=True, title='Pressure by Window',
                labels={'window_start': 'Window Start', 'avg_pressure': 'Avg Pressure (hPa)'},
            )
            st.plotly_chart(fig_press, use_container_width=True)
    else:
        st.warning('No window results generated. Try increasing the number of events or adjusting lateness.')

    st.markdown('---')
    st.subheader('Sample Processed Events')
    sample_cols = ['event_id', 'county', 'temperature_C', 'temperature_F', 'humidity', 'pressure', 'sensor_id']
    available_cols = [c for c in sample_cols if c in logs.columns]
    processed_sample = logs.head(50)[available_cols]
    if 'temperature_F' not in processed_sample.columns:
        processed_sample['temperature_F'] = (processed_sample['temperature_C'] * 9/5 + 32).round(2)
    st.dataframe(processed_sample, use_container_width=True, hide_index=True)

else:
    st.info('👈 Adjust parameters in the sidebar and click **Run Pipeline Simulation** to process weather data through the 3-stage pipeline.')

    st.markdown('---')
    st.subheader('Data Preview')
    st.dataframe(df.head(20), use_container_width=True, hide_index=True)

    st.markdown('---')
    st.subheader('Available Fields')
    st.write(', '.join(df.columns.tolist()))

    st.markdown('---')
    st.subheader('How to run batch mode')
    st.code('''
# Generate data first:
python src/generator.py

# Run with 30s windows:
python src/main_30s.py

# Run with 60s windows:
python src/main_60s.py
''', language='bash')
