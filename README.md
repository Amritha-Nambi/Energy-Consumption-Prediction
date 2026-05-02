# Building Energy Consumption Prediction

End-to-end big-data pipeline that forecasts building-level energy consumption from smart-meter,
weather and building-metadata feeds — first as a batch ML training job, then as a real-time
Kafka + Spark Structured Streaming application.

## Why

Power grids are shifting from one-way distribution to a "smart grid" model where utilities need
to balance supply and demand minute-by-minute, integrate intermittent renewables, and anticipate
peak load. Smart-meter telemetry is the raw material — but at hourly granularity across thousands
of buildings it is large enough to need distributed processing.

This project covers the full operational loop:

1. **Train** a regression model on historical readings (Part A).
2. **Serve** that model on a live data stream and surface the predictions on a dashboard (Part B).

## Architecture

```
                      ┌──────────────────────  Part A: batch training  ──────────────────────┐
                      │                                                                       │
  building_information│                                                                       │
  meters              │   PySpark  ──▶  feature engineering ──▶  RF & GBT pipelines  ──▶  tuned GBT
  weather             │                                                                       │
                      └─────────────────────────────────────────────────────────────────┬─────┘
                                                                                        │ persist
                                                                                        ▼
                                                                                ./models/gbt_model

                      ┌──────────────────────  Part B: real-time scoring  ────────────────────┐
                      │                                                                        │
  weather (CSV) ─▶ Kafka producer ─▶ topic:weather                                             │
                                          │                                                    │
                                          ▼                                                    │
                                Spark Structured Streaming                                     │
                                          │                                                    │
                                          ├─ load tuned GBT pipeline                           │
                                          ├─ feature transforms (same as batch)                │
                                          ├─ stream 6a — per-record predictions                │
                                          ├─ stream 6b — 6-hour totals per building            │
                                          └─ stream 6c — daily totals per site                 │
                                          │                                                    │
                                          ▼                                                    │
                              parquet sinks → re-read as streams → Kafka                       │
                                          │                                                    │
                                          ▼                                                    │
                                Kafka topics:                                                  │
                                  - energy-predictions-raw                                     │
                                  - energy-6hour-aggregates  ───┐                              │
                                  - energy-daily-aggregates  ───┤                              │
                                                                ▼                              │
                                                   Threaded matplotlib dashboard               │
                                                  (predicted vs actual shortfall/excess)       │
                      └────────────────────────────────────────────────────────────────────────┘
```

## Repository layout

```
.
├── README.md
├── part-a-batch-ml/
│   └── batch_training.ipynb         # PySpark MLlib training pipeline
├── part-b-streaming/
│   ├── 01_producer.ipynb            # Kafka producer (sensor simulator)
│   ├── 02_spark_streaming.ipynb     # Structured Streaming + model serving
│   └── 03_consumer_dashboard.ipynb  # Kafka consumers + live plots
├── models/
│   └── gbt_model/                   # tuned GBT PipelineModel (committed)
└── data/                            # gitignored — populate before running
```

## Datasets

The raw CSVs are not committed. Place them in `data/` before running anything:

| File | Used by | Description |
| --- | --- | --- |
| `building_information.csv` | Part A | Static building metadata: `site_id`, `primary_use`, `square_feet`, `floor_count`, `year_built`, three masked latent features. |
| `meters.csv` | Part A | Hourly readings (~600 MB) across 4 meter types (`e`/`c`/`s`/`h`) per building. |
| `weather.csv` | Part A & Part B | Hourly per-site weather: air/dew temperature, cloud coverage, sea-level pressure, wind direction/speed. |
| `new_building_information.csv` | Part B | Building metadata for the streaming run (joined as static data). |
| `new_meters.csv` | Part B | Ground-truth metered values used by the dashboard to compute shortfall/excess. |

Data is sourced from a combination of real-world and synthetic inputs from the unit's smart-grid dataset.

## Pipeline details

### Part A — Batch ML (`part-a-batch-ml/batch_training.ipynb`)

- **SparkSession** — local mode, all cores, `spark.sql.files.maxPartitionBytes=32 MB` so the large `meters.csv` is split evenly.
- **Aggregation** — hourly meter readings rolled up to **6-hour windows** per building → `total_energy` target.
- **Imputation** — Spark MLlib `Imputer` (mean strategy) on missing weather values.
- **Seasonality** — per site, the 3 hottest and 3 coldest months are flagged `peak`, the rest `off-peak`. Compresses 12 months into one binary feature aligned with HVAC demand.
- **EDA** — univariate stats + correlation heatmap + grouped boxplots on the joined feature DataFrame.
- **Modelling** — two MLlib pipelines (Random Forest, GBT) with shared feature transformations; 80/20 train/test split (`seed=2025`); custom **RMSLE** evaluator + RMSE / R².
- **Tuning** — `ParamGridBuilder` + `CrossValidator` over depth, iterations, learning rate. Best model persisted to `../models/gbt_model/`.

### Part B — Streaming pipeline

#### `01_producer.ipynb` — Kafka producer
Simulates a sensor by replaying `weather.csv` to topic `weather`. Every 5 seconds: 5 days of weather (120 records), spread evenly, with a synthetic per-day `weather_ts` (Unix seconds) so downstream watermarking sees a believable arrival pattern. Pure Python — no Spark — to mirror a constrained sensor.

#### `02_spark_streaming.ipynb` — Structured Streaming
- 4-core SparkSession, Melbourne timezone, default checkpoint location at `./streaming_runtime/spark_checkpoints`.
- Subscribes to topic `weather`, casts string payloads to typed columns.
- 5-second watermark on `weather_ts`.
- Reuses Part A's feature engineering, then loads `../models/gbt_model` and emits three streams:
  - **6a** — per-record predictions (console).
  - **6b** — every 7 s, 6-hour aggregate per building.
  - **6c** — every 14 s, daily aggregate per site.
- Each stream is persisted to its own parquet sink under `./streaming_runtime/` and then re-read as a streaming DataFrame to publish to Kafka topics: `energy-predictions-raw`, `energy-6hour-aggregates`, `energy-daily-aggregates`.

> **Output mode:** the queries use `update` instead of `append` because the windows are keyed off `timestamp` while the watermark sits on `weather_ts` — Spark can't prove the windows are closed, so `append` would never emit. Parquet sinks don't support `update` mode directly, so a `foreachBatch` writer overwrites per-batch shards.

#### `03_consumer_dashboard.ipynb` — Live dashboard
Three threaded Kafka consumers feed three matplotlib subplots:

1. 6-hour predicted energy per building.
2. Daily predicted energy per site.
3. Daily **shortfall / excess** per site = predicted total − metered total (joined against `new_meters.csv`). Negative ⇒ predicted under actual.

## Running it

### Prerequisites
- Python 3.10+
- PySpark 3.5+
- A Kafka broker reachable at `kafka:9092` (the Docker image used in development exposes it under that hostname).
- `pip install pyspark kafka3 pandas numpy matplotlib seaborn scipy`

### Part A
```
cd part-a-batch-ml
jupyter notebook batch_training.ipynb
```
Run all cells. Final cell overwrites `../models/gbt_model/` with the tuned pipeline.

### Part B
Open three notebooks side-by-side in this order — start them in order, leave them running:
```
cd part-b-streaming
jupyter notebook 02_spark_streaming.ipynb     # start the streaming queries first
jupyter notebook 01_producer.ipynb            # then start the producer
jupyter notebook 03_consumer_dashboard.ipynb  # then the dashboard
```

The streaming runtime artifacts (parquet shards, Spark checkpoints) accumulate under `part-b-streaming/streaming_runtime/` and are gitignored. Delete that directory if you want a clean restart.

## Notes on data ethics

Smart-meter telemetry can reveal occupancy and behavioural patterns at fine resolution. The pipeline aggregates to 6-hour windows for grid forecasting (lower resolution → less personally-identifying), keeps the building-metadata latent columns opaque (the source kept them masked deliberately), and never persists raw per-meter readings beyond the training step. See the closing section of the batch notebook for the longer write-up.
