# Real-time manufacturing telemetry

## Flow
```mermaid
sequenceDiagram
  participant Cell as Manufacturing cell (simulator)
  participant Vol as UC Volume landing/mfg_telemetry
  participant B as bronze.mfg_telemetry_raw
  participant S as silver.mfg_telemetry
  participant A as gold.cell_delay_alerts
  participant DP as Demand planning
  Cell->>Vol: JSON events (event_ts = now)
  Vol->>B: Auto Loader (file notification / listing)
  B->>S: type, dedupe (watermark), enrich, classify delay
  S->>A: filter is_delay (stateless, low latency)
  A->>DP: monitor notebook / dashboard / alert
```

## Design points
- **Exactly-once:** Auto Loader checkpoints plus Delta transactions. Duplicates from device retries are removed with
  `dropDuplicatesWithinWatermark(["event_id"])` and a 10-minute watermark.
- **Low latency path:** `cell_delay_alerts` is a stateless filter, so it emits as soon as a micro-batch lands.
  `detection_latency_sec` records file ingestion to alert.
- **Stateful path:** `cell_health_5min` uses tumbling windows with a watermark, so state is bounded.
- **Stream-static join** to the cell reference (`silver.ref_cell_product_line`) adds plant, product line and target cycle time.
- **Modes:** *triggered* (cheap, used by jobs) or *continuous* (live demo). On Free Edition, stop continuous runs after a demo.

## Moving to a real broker (Kafka / Azure Event Hubs)
Replace the bronze reader in `telemetry_pipeline.py`:
```python
df = (spark.readStream.format("kafka")
      .option("kafka.bootstrap.servers", "<namespace>.servicebus.windows.net:9093")
      .option("subscribe", "mfg-telemetry")
      .option("kafka.security.protocol", "SASL_SSL")
      .option("kafka.sasl.mechanism", "PLAIN")
      .option("kafka.sasl.jaas.config", dbutils.secrets.get("dsc", "eventhub_jaas"))
      .load()
      .selectExpr("CAST(value AS STRING) AS json")
      .select(F.from_json("json", TELEMETRY_SCHEMA).alias("e")).select("e.*"))
```
Silver and gold stay exactly the same.

## Alerting
Create a **Databricks SQL alert** on
`SELECT count(*) FROM dsc_dev.gold.cell_status_current WHERE cell_status = 'RED'`
that fires when the count is above 0 and notifies the planning distribution list by e-mail.
