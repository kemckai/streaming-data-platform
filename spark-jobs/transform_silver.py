"""Build silver tables from bronze parquet files."""
import os
from pathlib import Path
import pandas as pd

ROOT = Path(__file__).resolve().parents[1]
BRONZE = ROOT / 'data-lake' / 'bronze'
SILVER = ROOT / 'data-lake' / 'silver'
SILVER.mkdir(parents=True, exist_ok=True)

def load_topic(topic):
    files = list((BRONZE / topic).rglob('*.parquet'))
    if not files:
        return pd.DataFrame()
    return pd.concat([pd.read_parquet(f) for f in files], ignore_index=True)

def write(df, name):
    if df.empty:
        return
    out = SILVER / f'{name}.parquet'
    df.to_parquet(out, index=False)
    print(f'Wrote {out}')

# IoT silver
iot = load_topic('iot_sensor_events')
if not iot.empty:
    iot['timestamp'] = pd.to_datetime(iot['timestamp'], utc=True)
    iot = iot.dropna(subset=['device_id', 'timestamp'])
    iot['temperature_f'] = iot['temperature']
    iot['temperature_c'] = (iot['temperature_f'] - 32) * 5.0 / 9.0
    write(iot, 'iot_sensor_events_silver')

# App silver
app = load_topic('app_events')
if not app.empty:
    app['timestamp'] = pd.to_datetime(app['timestamp'], utc=True)
    app = app.dropna(subset=['user_id', 'session_id', 'event_name'])
    write(app, 'app_events_silver')

# Web silver
web = load_topic('web_logs')
if not web.empty:
    web['timestamp'] = pd.to_datetime(web['timestamp'], utc=True)
    web = web.dropna(subset=['endpoint', 'method'])
    web['is_error'] = web['response_code'] >= 400
    write(web, 'web_logs_silver')
