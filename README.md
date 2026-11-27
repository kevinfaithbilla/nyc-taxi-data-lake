# NYC Taxi Batch Data Lake Pipeline

An end-to-end **batch data engineering pipeline** that ingests NYC Yellow Taxi trip data every
month, cleans and enriches it with **PySpark**, enforces **data quality checks**, and builds a
layered **S3 data lake** (raw → processed → curated), queryable with **AWS Athena**.

The same pipeline code runs in two environments:

| | Local development | AWS production |
|---|---|---|
| Orchestration | Apache Airflow | AWS Step Functions + EventBridge |
| Spark | PySpark in Docker | AWS Glue 5.0 jobs |
| Storage | Local folder with the same lake layout | Amazon S3 |
| Analytics | Streamlit dashboard | Athena + Glue Data Catalog |
| Setup | `docker compose up` | `terraform apply` (Infrastructure as Code) |

![CI](https://github.com/kevinfaithbilla/nyc-taxi-data-lake/actions/workflows/ci.yml/badge.svg)

---

## Architecture

```mermaid
flowchart LR
    TLC["NYC TLC<br/>monthly Parquet files"] -->|ingest_trips| RAW

    subgraph LAKE["S3 data lake (local folder in dev / AWS S3 in production)"]
        RAW["raw/<br/>source files, unchanged"]
        PROC["processed/<br/>clean, deduplicated,<br/>enriched trips"]
        CUR["curated/<br/>daily metrics, zone demand,<br/>payment summary"]
        MET["_pipeline_metrics/<br/>run metrics (JSON)"]
    end

    RAW -->|"PySpark transform<br/>9 cleaning rules + dedup"| PROC
    PROC -->|"quality gate<br/>15 checks"| CUR
    CUR --> DASH["Streamlit dashboard"]
    CUR --> ATH["AWS Athena (SQL)"]
    PROC --> ATH
    AF(("Airflow (local) /<br/>Step Functions + Glue (AWS)")) -.orchestrates.-> RAW & PROC & CUR & MET
```

The AWS deployment (Glue jobs, Step Functions state machine, IAM, Athena) is described in
**[aws/README.md](aws/README.md)**.

**Airflow DAG** (`nyc_taxi_batch_pipeline`, one run per month, with backfill):

```
create_lake ─┬─ ingest_zone_lookup ─┐
             └─ ingest_trips ───────┴─ transform ─ quality_checks ─ build_curated ─ publish_metrics
```

## Tech stack

| Area | Tools |
|---|---|
| Orchestration | Apache Airflow 2.10 (TaskFlow API, backfill, retries); AWS Step Functions (Map state, retries); EventBridge schedule |
| Processing | PySpark 3.5 (Spark SQL functions, broadcast joins, partitioned Parquet); AWS Glue 5.0 |
| Storage | Amazon S3, Parquet + Snappy, Hive-style partitions |
| Query | AWS Athena, Glue Data Catalog with partition projection |
| Infrastructure as Code | Terraform (S3, IAM least-privilege roles, Glue, Step Functions, Athena, Budgets) |
| Dashboard | Streamlit, Altair, PyArrow |
| Quality & testing | Custom data quality gate, pytest (39 tests), moto (S3 mock), ruff |
| DevOps | Docker, Docker Compose, GitHub Actions CI (tests + Terraform validate) |

## Data lake layout

```
s3://nyc-taxi-lake/
├── raw/
│   ├── reference/taxi_zone_lookup.csv
│   └── yellow_tripdata/year=2024/month=01/yellow_tripdata_2024-01.parquet
├── processed/
│   └── yellow_trips/year=2024/month=01/part-*.parquet
├── curated/
│   ├── daily_trip_metrics/year=2024/month=01/
│   ├── zone_hourly_demand/year=2024/month=01/
│   └── payment_type_summary/year=2024/month=01/
└── _pipeline_metrics/runs/year=2024/month=01/metrics.json
```

- **raw**: source files exactly as published, so any month can be reprocessed later.
- **processed**: one row per valid trip, with a consistent schema, derived columns and zone names.
- **curated**: small, business-ready aggregates for dashboards and SQL.
- Every write **overwrites its own monthly partition**, so re-running a month is safe (idempotent).

## Data cleaning rules

Every raw row is tagged with the first rule it breaks; rejected counts by rule are saved in the
run metrics.

| Rule | Rejects |
|---|---|
| `missing_timestamp` | null pickup or dropoff time |
| `missing_location` | null pickup or dropoff zone |
| `pickup_outside_month` | late-arriving or mis-dated records |
| `non_positive_duration` | dropoff at or before pickup |
| `duration_out_of_range` | trips under 1 minute or over 6 hours |
| `invalid_distance` | 0 miles or more than 200 miles |
| `invalid_fare` | negative or null fares/totals, fares over $1,000 |
| `invalid_passenger_count` | passenger count outside 1–8 (missing is allowed) |
| `unrealistic_speed` | average speed over 80 mph |
| `duplicate` | same vendor, timestamps, zones and total |

Enrichment adds trip duration, average speed, tip %, pickup date/hour/weekday, weekend flag,
payment type description and pickup/dropoff borough and zone (broadcast join).

## Data quality gate

`quality_checks` runs on the processed layer before anything reaches the curated layer.
A failed **critical** check fails the Airflow task (without pointless retries), so bad data
never reaches dashboards.

- Row count > 0
- No nulls in 8 key columns
- No negative fares
- All pickups inside the month being processed
- All durations between 1 and 360 minutes
- No duplicate trips
- Retention ratio (clean ÷ raw) ≥ 80% (configurable), which catches a broken source file or schema change
- Share of unknown zones ≤ 2% (warning only)

## Run it locally

**Prerequisites:** [Docker Desktop](https://www.docker.com/products/docker-desktop/) with
5 GB of memory (Settings → Resources). The stack is tuned to run on an 8 GB laptop: one task at
a time, and a full month (~3M trips) peaks at about 2 GB for Spark.

```bash
git clone https://github.com/kevinfaithbilla/nyc-taxi-data-lake.git
cd nyc-taxi-data-lake
cp .env.example .env
docker compose up -d --build      # first build takes a few minutes
```

| Service | URL | Login |
|---|---|---|
| Airflow | http://localhost:8080 | admin / admin |
| Dashboard | http://localhost:8501 | none |

1. Open Airflow and **unpause** `nyc_taxi_batch_pipeline`.
2. Airflow backfills one run per month from `PIPELINE_START` to `PIPELINE_END` (Jan–Mar 2024 by default).
3. Watch the tasks turn green, look at the lake files in the `data/lake` folder, then open the dashboard.

Stop with `docker compose down` (data is kept) or `docker compose down -v` (deletes everything).

### Run without Docker (development)

Requires Python 3.11 and Java 17.

```bash
python -m venv .venv && source .venv/bin/activate
pip install -r requirements-dev.txt
pytest                                             # 39 tests

# offline run on synthetic data, stored in a local folder
python scripts/generate_sample_data.py --year 2024 --month 1 --out data/sample
export PYTHONPATH=src LAKE_ROOT=data/lake TLC_BASE_URL=file://$PWD/data/sample
python -m pipeline.cli --start 2024-01
```

## Run it on AWS

**Serverless (recommended):** [aws/README.md](aws/README.md). `terraform apply` creates S3, five
Glue Spark jobs, a Step Functions state machine, the Athena tables and least-privilege IAM roles.
`./run_pipeline.sh 2024-01 2024-03` backfills, and `terraform destroy` removes everything.

**Hybrid:** [docs/aws_setup.md](docs/aws_setup.md). Keep Airflow and Spark in Docker, but store
the lake in real S3 by changing `.env`.

## Results

Real run on NYC TLC yellow taxi data, January to March 2024 (local stack, MacBook Air M2, 8 GB RAM):

| Month | Raw trips | Clean trips | Kept | Quality checks | Pipeline runtime |
|---|---|---|---|---|---|
| 2024-01 | 2,964,624 | 2,828,867 | 95.4% | 15/15 | 56 s |
| 2024-02 | 3,007,526 | 2,858,787 | 95.1% | 15/15 | 51 s |
| 2024-03 | 3,582,628 | 3,389,700 | 94.6% | 15/15 | 52 s |
| **Total** | **9,554,778** | **9,077,354** | **95.0%** | **45/45** | |

The cleaning rules removed about 477K invalid records. The most common were impossible trip
distances, invalid fares, out-of-range durations and invalid passenger counts.

### On AWS (Glue + Step Functions)

The same code was deployed with `terraform apply` (31 resources) and backfilled with
`./run_pipeline.sh 2024-01 2024-03`. It produced **exactly the same row counts** as the local run.

| Month | Raw trips | Clean trips | Rejected | Kept | Quality checks | Glue processing time |
|---|---|---|---|---|---|---|
| 2024-01 | 2,964,624 | 2,828,867 | 135,757 | 95.4% | 15/15 | 211 s |
| 2024-02 | 3,007,526 | 2,858,787 | 148,739 | 95.1% | 15/15 | 230 s |
| 2024-03 | 3,582,628 | 3,389,700 | 192,928 | 94.6% | 15/15 | 164 s |
| **Total** | **9,554,778** | **9,077,354** | **477,424** | **95.0%** | **45/45** | **~10 min** |

- The Step Functions execution took **29 min 58 s** end to end: 15 Glue jobs (5 steps × 3 months)
  run one after another. Most of that time is Glue cluster start-up for each job, not Spark work.
- Athena query on the curated layer: **666 ms run time, 1.33 KB scanned**, thanks to small
  pre-aggregated tables and partition projection.
- All resources were removed afterwards with `terraform destroy`.

## Screenshots

### AWS

**Step Functions: all 5 Glue steps succeeded for every month**

![Step Functions execution](docs/images/aws_step_functions.png)

**Athena: SQL on the curated layer (Glue Data Catalog)**

![Athena query](docs/images/aws_athena.png)

**S3 data lake layout**

![S3 data lake](docs/images/aws_s3_lake.png)

### Local

**Airflow: all tasks succeeded for every month**

![Airflow DAG runs](docs/images/airflow_dag.png)

**Dashboard built on the curated layer**

![Dashboard](docs/images/dashboard.png)

**Pipeline health: rows in and out, quality checks and rejections by rule**

![Pipeline health](docs/images/pipeline_health.png)

## Design decisions

- **Medallion-style layers (raw → processed → curated)**: raw is kept untouched, so a bug fix
  can be replayed over history without re-downloading.
- **One codebase, three runtimes**: the same `pipeline` package runs in tests (local folder),
  in Airflow (local folder or S3) and as AWS Glue jobs. Only configuration differs, so what is tested
  locally is what runs in the cloud.
- **Storage abstraction** (`src/pipeline/storage.py`): local folder, any S3-compatible store or AWS S3 behind one API.
- **Infrastructure as Code**: all AWS resources are in Terraform, reproducible with one command
  and removed with one command. IAM roles grant each service only what it needs.
- **Idempotent monthly partitions**: re-running or backfilling a month overwrites only that
  month, so retries never create duplicates.
- **Quality gate as its own task**: failures are visible in Airflow and block downstream tables
  instead of silently corrupting them.
- **Metrics as data**: every run writes a JSON record (rows in/out, rejections by rule, check
  results, runtimes) that the dashboard reads.
- **Thin DAG, testable logic**: the DAG only wires tasks; all logic lives in `src/pipeline/` and
  is covered by unit, quality and end-to-end tests.

## Project structure

```
├── dags/nyc_taxi_pipeline.py      # Airflow DAG (TaskFlow API)
├── src/pipeline/
│   ├── config.py                  # settings + lake path conventions
│   ├── storage.py                 # local folder / S3 storage layer
│   ├── ingest.py                  # download + land raw files
│   ├── spark_session.py           # SparkSession with S3A config
│   ├── transform.py               # cleaning rules, dedup, enrichment
│   ├── quality.py                 # data quality gate
│   ├── curate.py                  # curated aggregate tables
│   ├── jobs.py                    # task entry points (Airflow + CLI)
│   ├── glue_entry.py              # AWS Glue entry point (one job per step)
│   └── cli.py                     # run without Airflow
├── aws/
│   ├── terraform/                 # S3, IAM, Glue, Step Functions, EventBridge, Athena, Budgets
│   ├── glue_jobs/                 # thin Glue job scripts
│   └── scripts/run_pipeline.sh    # start a backfill on AWS
├── dashboard/app.py               # Streamlit dashboard
├── sql/athena/                    # Athena DDL + example queries
├── scripts/generate_sample_data.py# synthetic TLC-format data for tests
├── tests/                         # pytest suite
├── docker-compose.yml, Dockerfile
└── .github/workflows/ci.yml       # lint + tests on every push
```

## Data source

[NYC Taxi & Limousine Commission – Trip Record Data](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page)
(public, monthly Parquet files).
