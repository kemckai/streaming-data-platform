# Streaming Data Platform Demo

Portfolio-grade streaming analytics demo for Keith McKay.

## Architecture

```text
IoT Sensors ──┐
App Events ──┼──> Streaming Platform ──> Stream Processor ──> Data Lake ──> BI/ML
Web Logs ──┘          Kafka             Spark/Flink-ready       Parquet-ready
```

## Architecture Diagram

![Streaming Data Platform Diagram](docs/architecture-diagram.svg)

## What this demonstrates

- multi-source event ingestion
- streaming platform design with Kafka topics
- raw bronze data-lake landing zones partitioned by date
- clear upgrade path to PySpark Structured Streaming / Flink / Kinesis / S3 / ADLS
- BI/ML-ready architecture using bronze / silver / gold thinking

## Topics

- `iot_sensor_events`
- `app_events`
- `web_logs`

## Event Schemas

### IoT

- device_id
- timestamp
- temperature
- humidity
- battery_level
- location

### App Events

- user_id
- session_id
- event_name
- timestamp
- platform
- app_version

### Web Logs

- ip
- user_agent
- endpoint
- method
- response_code
- timestamp
- latency_ms

## Quick Start

### 1. Start Kafka

```bash
docker compose up -d
```

### 2. Install Python dependencies

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
```

### 3. Start event producer

```bash
python producers/generate_events.py
```

### 4. Start processor

```bash
python spark-jobs/process_streams.py
```

### 5. Build silver layer

```bash
python spark-jobs/transform_silver.py
```

### 6. Build gold layer

```bash
python spark-jobs/build_gold.py
```

### 7. Inspect landed data

```bash
find data-lake -type f | head -20
```

## Medallion Data Lake Layout

```text
data-lake/
  bronze/   raw landed events
  silver/   cleaned and normalized tables
  gold/     BI aggregates and ML feature tables
```

## Upgrade Path

- Replace `spark-jobs/process_streams.py` with PySpark Structured Streaming
- Current version already writes Parquet to bronze
- Extend silver/gold logic with richer transformations and quality checks
- Load results into DuckDB / Power BI / Tableau / notebooks
- Swap Kafka → Kinesis / Event Hubs / MSK
- Swap local lake → S3 / ADLS

## Interview Story

This project shows you understand how real-time data systems are assembled:

1. Producers emit operational events.
2. Kafka buffers and decouples systems.
3. Stream processing cleans and structures events.
4. A partitioned lake stores data cheaply and queryably.
5. BI and ML consume curated gold outputs.

Small enough to run locally. Serious enough to talk about without sounding like a tutorial parrot.

## 30-Second Talk Track

> I built a streaming data platform demo that ingests simulated IoT, app, and web-log events into Kafka, processes them into a medallion-style data lake, lands raw events as partitioned Parquet in bronze, then creates silver and gold datasets for BI and ML-style consumption. The local version maps directly to cloud patterns like Kinesis or Event Hubs for ingestion, Spark or Flink for processing, and S3 or ADLS for the data lake.

## Slightly Longer Talk Track

> The idea was to demonstrate the full shape of a modern streaming pipeline, not just one isolated script. I used multiple event sources, routed them through Kafka topics, processed and landed them into a partitioned lake layout, then separated the data into bronze, silver, and gold layers. Bronze preserves the raw event history, silver standardizes and cleans the data, and gold creates analytics-friendly outputs like device health, app funnel counts, and web performance summaries. It is built locally for cost control, but the architecture cleanly maps to AWS or Azure services.
