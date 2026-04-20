"""Local Kafka consumer that lands raw events into partitioned Parquet files.
This is a practical stand-in for a real Spark/Flink streaming job.
"""
import json
import os
from datetime import datetime
from kafka import KafkaConsumer
import pandas as pd

BASE = os.path.abspath(os.path.join(os.path.dirname(__file__), '..', 'data-lake', 'bronze'))
TOPICS = ['iot_sensor_events', 'app_events', 'web_logs']
BATCH_SIZE = 25

consumer = KafkaConsumer(
    *TOPICS,
    bootstrap_servers='localhost:9092',
    auto_offset_reset='earliest',
    enable_auto_commit=True,
    group_id='streaming-data-platform-demo',
    value_deserializer=lambda m: json.loads(m.decode('utf-8'))
)

buffers = {topic: [] for topic in TOPICS}
os.makedirs(BASE, exist_ok=True)

print('Consuming from Kafka and writing Parquet files to bronze folders...')
for msg in consumer:
    topic = msg.topic
    payload = msg.value
    buffers[topic].append(payload)

    if len(buffers[topic]) >= BATCH_SIZE:
        rows = buffers[topic]
        df = pd.DataFrame(rows)
        df['timestamp'] = pd.to_datetime(df['timestamp'], utc=True)
        ts = df['timestamp'].iloc[0]
        folder = os.path.join(BASE, topic, f"year={ts.year}", f"month={ts.month:02d}", f"day={ts.day:02d}")
        os.makedirs(folder, exist_ok=True)
        out = os.path.join(folder, f"batch_{int(datetime.utcnow().timestamp())}.parquet")
        df.to_parquet(out, index=False)
        print(f'Wrote {len(df)} records to {out}')
        buffers[topic] = []
