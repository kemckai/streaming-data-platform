# Architecture Notes

## Pipeline

1. Event producers simulate IoT sensors, app telemetry, and web logs.
2. Kafka buffers and decouples producers from consumers.
3. Processor consumes topics and lands raw data into bronze folders.
4. Future silver layer cleans, normalizes, and enforces schemas.
5. Future gold layer creates business-friendly aggregates and ML feature sets.

## Storage Strategy

Use date partitioning:

```text
year=YYYY/month=MM/day=DD
```

This enables:

- efficient pruning
- lower scan costs in cloud storage
- simple downstream analytics patterns

## Recommended Cloud Mapping

| Local Demo | AWS | Azure |
|---|---|---|
| Kafka | MSK / Kinesis | Event Hubs |
| Local data lake | S3 | ADLS Gen2 |
| Stream processor | Spark on EMR / Glue / Databricks / Flink | Azure Databricks / Stream Analytics |
| BI | QuickSight / Power BI / Tableau | Power BI |
| ML | SageMaker / notebooks | Azure ML / notebooks |

## Bronze / Silver / Gold

### Bronze
Raw landed event data. Minimal transformation. Preserve original payloads.

### Silver
Cleaned, typed, deduplicated, standardized records.

### Gold
Business-ready tables:

- IoT device health metrics
- app funnel summaries
- endpoint latency and error-rate metrics
- ML feature tables

## Real-Time Considerations

- Kafka retention acts as replay buffer, commonly 1–24 hours or longer depending on use case.
- Stream processing should be idempotent where possible.
- Data lake partitions should align with query patterns.
- Bad records should land in a quarantine/dead-letter path, not vanish.
