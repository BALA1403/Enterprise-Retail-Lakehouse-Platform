# Enterprise Retail Lakehouse Platform

An end-to-end retail data lakehouse built on **Databricks Free Edition**, implementing a
production-style Bronze → Silver → Gold architecture with batch ingestion, streaming
analytics, data quality enforcement, and full orchestration.

## Overview

This project simulates a retail company's data platform: customer, product, order,
inventory, and clickstream data flows through a governed, layered lakehouse and lands in
business-ready analytics tables surfaced through a dashboard.

It's built to reflect how these pipelines are structured in real organizations — a
metadata-light but architecturally complete implementation of the patterns used in
production data engineering teams.

## Architecture

```
Landing (Volumes)
      │  raw JSON files (customers, products, orders, inventory, clickstream)
      ▼
Bronze (Auto Loader)
      │  schema inference + evolution, raw Delta tables
      ▼
Silver (Delta Live Tables / Lakeflow Declarative Pipelines)
      │  data quality expectations, deduplication, SCD Type 1 dimensions
      ▼
Gold (business aggregates)
      │  revenue, top products, customer lifetime value, inventory health, sales trend
      ▼
Databricks SQL Dashboard
```

A parallel streaming path processes clickstream events through Structured Streaming with
watermarked, windowed aggregation into the Gold layer.

## Tech Stack

- **Databricks Free Edition** — serverless compute, Unity Catalog, Volumes
- **Delta Lake** — ACID tables, MERGE, schema evolution
- **Auto Loader** (`cloudFiles`) — incremental file ingestion with schema evolution
- **Delta Live Tables / Lakeflow Declarative Pipelines** — declarative ETL, data quality
  expectations, SCD Type 1 via `apply_changes` / `create_auto_cdc_flow`
- **Structured Streaming** — watermarking, windowed aggregation
- **Databricks Workflows** — multi-task job orchestration with dependencies
- **Databricks SQL** — dashboarding

## What This Demonstrates

- Layered lakehouse design (Bronze/Silver/Gold) with clear separation of concerns
- Metadata-driven, schema-evolving ingestion via Auto Loader
- Declarative data quality enforcement (`expect`, `expect_or_drop`)
- SCD Type 1 dimension handling without hand-written MERGE logic
- Event-time stream processing with watermarks and windowed aggregation
- End-to-end orchestration with task dependencies across notebook and pipeline task types
- Governance via Unity Catalog (catalog/schema/table structure, Volumes for raw files)

## Project Structure

```
retail_lakehouse/
├── 01_data_generator.py        # Synthetic data generation → landing Volume
├── 02_bronze_autoloader.py     # Auto Loader ingestion → Bronze Delta tables
├── 03_silver_dlt_pipeline.py   # DLT pipeline: data quality, dedup, SCD Type 1
├── 04_gold_layer.py            # Business aggregates → Gold Delta tables
├── 05_streaming_clickstream.py # Structured Streaming windowed aggregation
├── 06_workflow_job.json        # Databricks Workflow job definition
└── 07_dashboard_queries.sql    # Queries powering the SQL dashboard
```

## Setup

1. Create a free workspace at [databricks.com/try-databricks](https://www.databricks.com/try-databricks)
   (choose **Free Edition**).
2. Create the catalog, schemas, and Volumes:
   ```sql
   CREATE CATALOG IF NOT EXISTS retail_lakehouse;
   CREATE SCHEMA IF NOT EXISTS retail_lakehouse.landing;
   CREATE SCHEMA IF NOT EXISTS retail_lakehouse.bronze;
   CREATE SCHEMA IF NOT EXISTS retail_lakehouse.silver;
   CREATE SCHEMA IF NOT EXISTS retail_lakehouse.gold;
   CREATE VOLUME IF NOT EXISTS retail_lakehouse.landing.raw;
   CREATE VOLUME IF NOT EXISTS retail_lakehouse.landing.checkpoints;
   ```
3. Import the notebooks into your workspace.
4. Run `01_data_generator.py` → `02_bronze_autoloader.py`.
5. Create a Delta Live Tables pipeline pointing at `03_silver_dlt_pipeline.py`
   (catalog: `retail_lakehouse`, target schema: `silver`, mode: Triggered) and start it.
6. Run `04_gold_layer.py` and `05_streaming_clickstream.py`.
7. Import `06_workflow_job.json` as a Workflow to orchestrate all steps on a schedule.
8. Build a Databricks SQL dashboard from `07_dashboard_queries.sql`.

## Screenshots
![Dashboard](screenshots/dashboard1.png)
![Dashboard](screenshots/dashboard2.png)
![Dashboard](screenshots/dashboard3.png)
![Dashboard](screenshots/dashboard4.png)
![Silver_Pipeline](screenshots/pipeline.png)
![Job](screenshots/job.png)



## License

MIT