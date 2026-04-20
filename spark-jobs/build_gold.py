"""Build gold BI/ML-friendly datasets from silver tables."""
from pathlib import Path
import pandas as pd

ROOT = Path(__file__).resolve().parents[1]
SILVER = ROOT / 'data-lake' / 'silver'
GOLD = ROOT / 'data-lake' / 'gold'
GOLD.mkdir(parents=True, exist_ok=True)

def read(name):
    path = SILVER / f'{name}.parquet'
    return pd.read_parquet(path) if path.exists() else pd.DataFrame()

def write(df, name):
    if df.empty:
        return
    out = GOLD / f'{name}.parquet'
    df.to_parquet(out, index=False)
    print(f'Wrote {out}')

# IoT device health summary
iot = read('iot_sensor_events_silver')
if not iot.empty:
    device_health = iot.groupby('device_id', as_index=False).agg(
        avg_temperature_c=('temperature_c', 'mean'),
        min_battery=('battery_level', 'min'),
        last_seen=('timestamp', 'max')
    )
    write(device_health, 'iot_device_health_gold')

# App funnel counts
app = read('app_events_silver')
if not app.empty:
    app_funnel = app.groupby('event_name', as_index=False).agg(
        event_count=('event_name', 'count'),
        unique_users=('user_id', 'nunique')
    )
    write(app_funnel, 'app_event_funnel_gold')

# Web performance summary
web = read('web_logs_silver')
if not web.empty:
    web_perf = web.groupby('endpoint', as_index=False).agg(
        request_count=('endpoint', 'count'),
        avg_latency_ms=('latency_ms', 'mean'),
        error_count=('is_error', 'sum')
    )
    web_perf['error_rate'] = web_perf['error_count'] / web_perf['request_count']
    write(web_perf, 'web_endpoint_performance_gold')
