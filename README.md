# Walmart Data Engineering Project

An end-to-end data engineering pipeline that simulates a Walmart-style retail data platform. Raw transactional data flows through a **Bronze → Silver → Gold (medallion) architecture** on **Databricks**, is transformed with **dbt**, and orchestrated end-to-end with **Apache Airflow**, all running in **Docker**.

---

## Overview

This project models a retail business (customers, stores, products, employees, orders, and order items) and builds a governed, tested, incrementally-updating analytics layer on top of it.

**Pipeline flow:**

```
Raw source data (CSV / OLTP)
        │
        ▼
  Databricks Bronze  ──(CDC ingestion job triggered by Airflow)
        │
        ▼
  dbt Silver (Technical)   → cleaned, incrementally loaded per-entity tables
        │
        ▼
  dbt Silver (Business)    → One Big Table (OBT) joining all entities
        │
        ▼
  dbt Gold (Ephemeral)     → deduplicated dimension slices
        │
        ├─▶ dbt Snapshots  → SCD Type 2 dimension tables (dim_customers, dim_stores, dim_products, dim_employees, dim_orders)
        └─▶ dbt Gold Fact  → fact_orders
        │
        ▼
  Analytics-ready star schema in Databricks
```

The whole flow is triggered and monitored by a single **Airflow DAG**, containerized with **Docker Compose**.

---

## Tech Stack

| Layer | Technology |
|---|---|
| Data warehouse / lakehouse | **Databricks** |
| Transformation | **dbt** (`dbt-core`, `dbt-databricks`) |
| Orchestration | **Apache Airflow** (Celery executor) |
| Containerization | **Docker** / Docker Compose |
| Staging database | PostgreSQL (raw CSV landing zone) |
| Source data | CSV files (`customers`, `stores`, `products`, `employees`, `orders`, `order_items`) |

---

## Repository Structure

```
Walmart_Data_Engineer_Project/
├── load_data.py                       # Loads raw CSVs into a Postgres staging schema
├── walmart_dataset/
│   ├── data/                          # Source CSVs (customers, stores, products, employees, orders, order_items)
│   └── ddl/
│       └── walmart_schema.sql         # DDL for the raw/staging tables
└── airflow_dbt_part/
    ├── Dockerfile                     # Custom Airflow image with dbt-databricks installed
    ├── docker-compose.yaml            # Airflow (Celery executor) + Postgres + Redis stack
    ├── requirements.txt               # apache-airflow, dbt-core, dbt-databricks, airflow-operators
    ├── dags/
    │   └── orchesterate.py            # Main Airflow DAG orchestrating the whole pipeline
    └── walmart_project/               # dbt project
        ├── dbt_project.yml
        ├── profiles.yml
        ├── models/
        │   ├── source/sources.yml     # Declares the Databricks bronze source tables
        │   ├── silver_t/              # Technical silver layer (incremental, 1:1 with source entities)
        │   ├── silver_b/              # Business silver layer (One Big Table)
        │   └── gold/
        │       ├── ephemeral/         # Ephemeral models feeding the snapshots
        │       └── fact/              # fact_orders
        ├── snapshots/                 # SCD Type 2 dimension snapshots
        ├── tests/
        ├── macros/
        ├── seeds/
        └── analyses/
```

---

## Data Model

The source schema represents a typical retail OLTP system, defined in [`walmart_dataset/ddl/walmart_schema.sql`](walmart_dataset/ddl/walmart_schema.sql):

- **customers** — customer profile data
- **stores** — store locations
- **products** — product catalog with category/brand/price
- **employees** — store staff
- **orders** — order headers (customer, store, status, payment method, total)
- **order_items** — order line items (product, quantity, unit price)

Every table carries `created_timestamp`, `updated_timestamp`, and `is_active` columns, which power incremental loading and CDC-style change tracking throughout the pipeline.

`load_data.py` reads the CSVs in `walmart_dataset/data/` and bulk-loads them into a `raw` schema in Postgres using `psycopg2`'s `COPY` command, based on a `POSTGRES_CONNECTION_STRING` read from a local `.env` file.

---

## dbt Project (`airflow_dbt_part/walmart_project`)

The dbt project targets **Databricks** (see `profiles.yml`) and implements a medallion architecture entirely within dbt, on top of a `bronze` schema populated by an upstream Databricks CDC ingestion job.

### 1. Source
`models/source/sources.yml` declares the `walmart_databricks` source (database `walmart`, schema `bronze`) with tables for customers, employees, orders, order_items, products, and stores.

### 2. Silver — Technical (`silver_t`)
One incremental model per source entity (`customers_t`, `employees_t`, `products_t`, `stores_t`, `order_t`, `order_items_t`). Each model:
- Materializes as an incremental **table**
- Selects everything from its bronze source and stamps a `processed_at` timestamp
- On incremental runs, only pulls rows where `updated_timestamp` is newer than the max already loaded

Data quality is enforced in `properties.yml` with dbt tests (`not_null`, `unique`, `greater_than`) on key columns such as `product_id` and `price`.

### 3. Silver — Business (`silver_b`)
A single **One Big Table (OBT)** model (`obt_b.sql`) that left-joins orders, customers, order items, products, stores, and employees from the technical silver layer into one denormalized, business-ready table.

### 4. Gold
- **Ephemeral models** (`eph_customers`, `eph_stores`, `eph_products`, `eph_employees`, `eph_orders`) extract distinct, entity-level slices out of the OBT — these exist only at query time (not materialized) and feed the snapshots.
- **Snapshots** (`dim_customers`, `dim_stores`, `dim_products`, `dim_employees`, `dim_orders`) turn each ephemeral slice into a **Slowly Changing Dimension (Type 2)** table using the `timestamp` strategy, tracking history via each entity's `updated_timestamp` column.
- **Fact table** (`fact_orders`) selects the order-item-level grain (IDs, quantity, unit price, line amount, total amount) from the OBT to complete the star schema.

---

## Orchestration — Airflow DAG

The DAG in [`airflow_dbt_part/dags/orchesterate.py`](airflow_dbt_part/dags/orchesterate.py) runs the full pipeline end-to-end:

```
ingest_cdc → clean_target → source_freshness
  → silver_technical → silver_technical_tests
  → silver_business  → silver_business_tests
  → gold_ephemeral
  → gold_dimensions (dbt snapshot)
  → gold_facts
```

| Task | What it does |
|---|---|
| `ingest_cdc` | Uses the Databricks SDK (`WorkspaceClient`) to trigger a Databricks job that performs CDC ingestion into the bronze layer, then polls the run until it succeeds or fails |
| `clean_target` | Clears the dbt `target/` and `logs/` directories before a fresh run |
| `source_freshness` | Runs `dbt source freshness` against the bronze source |
| `silver_technical` / `silver_technical_tests` | `dbt run` / `dbt test --select silver_t` |
| `silver_business` / `silver_business_tests` | `dbt run` / `dbt test --select silver_b` |
| `gold_ephermeral` | `dbt run --select gold/ephermeral` |
| `gold_dimensions` | `dbt snapshot` — builds/updates the SCD2 dimension tables |
| `gold_facts` | `dbt run --select gold/fact` |

---

## Containerization

- **Dockerfile**: extends `apache/airflow:3.2.0`, installs system build dependencies, and installs `requirements.txt` (`apache-airflow`, `dbt-core`, `dbt-databricks`, `airflow-operators`) into the image.
- **docker-compose.yaml**: standard Airflow reference stack using the **Celery executor**, backed by Postgres (Airflow metadata DB) and Redis (Celery broker), with the custom image built from the Dockerfile above.

---

## Getting Started

### Prerequisites
- Docker & Docker Compose
- A Databricks workspace with a personal access token and an existing CDC ingestion job
- A PostgreSQL instance (for the raw CSV staging step)

### 1. Load raw data into staging Postgres
Create a `.env` file at the project root with:
```
POSTGRES_CONNECTION_STRING=postgresql://<user>:<password>@<host>:<port>/<dbname>
```
Apply the DDL and load the CSVs:
```bash
psql -f walmart_dataset/ddl/walmart_schema.sql <connection details>
python load_data.py
```

### 2. Configure Databricks & dbt
Fill in your Databricks host, HTTP path, token, and catalog in `airflow_dbt_part/walmart_project/profiles.yml` (or better, supply them via environment variables / an `.env` file consumed by Docker), and set your Databricks host/token/job ID inside `orchesterate.py`'s `ingest_cdc` task.

### 3. Spin up Airflow
```bash
cd airflow_dbt_part
docker-compose up airflow-init
docker-compose up -d
```
Airflow's webserver will be available at `http://localhost:8080`.

### 4. Trigger the pipeline
Enable and trigger the `orchestrate` DAG from the Airflow UI (or CLI) to run the full bronze → silver → gold pipeline.

---

## Notes & Improvements

- Credentials (Databricks host/token, job ID) are currently hardcoded placeholders in `orchesterate.py` and `profiles.yml` — swap these for Airflow Connections/Variables or environment variables before running in a real environment.
- The `silver_t` models use `updated_timestamp` watermarks for incremental loads; the `gold` snapshots use the same columns for SCD2 history, so consistent CDC timestamps upstream are essential.

---

## License

This project is for educational / portfolio purposes.
