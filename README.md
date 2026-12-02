# Lakehouse Financial Transactions Pipeline

An end-to-end Lakehouse batch pipeline built with **PySpark**, **Delta Lake**, and **Databricks Asset Bundles (DABs)**, implementing the **Medallion Architecture** (Bronze, Silver, Gold) across both local environments and **Databricks Serverless Compute** with **Unity Catalog Volumes**.

---

## Architecture Overview

```text
[Synthetic JSONL Data] 
       │
       ▼
[Bronze Layer]   ── Raw ingestion, ingestion timestamping, and source lineage (_metadata.file_path)
       │
       ▼
[Silver Layer]   ── Deduplication, type casting, SHA-256 PII masking, data quality rules, and Delta MERGE
       │
       ▼
[Gold Layer]     ── Daily business KPIs, fraud/approval metrics, partitioning (year_month), and Delta MERGE
```

- **Data Generation (`scripts/generate_mock_data.py`):** Produces synthetic financial transaction batches in UTC JSON Lines format using `Faker`.
- **Bronze Layer (`src/pipelines/bronze_ingestion.py`):** Appends raw events into Delta Lake format while capturing `_ingestion_timestamp` and `_source_file` lineage.
- **Silver Layer (`src/pipelines/silver_transformation.py`):** Enforces schema types (`Decimal(18,2)`, `Timestamp`), deduplicates by `transaction_id`, hashes `customer_name` via `SHA-256`, evaluates multi-rule record validity (`is_valid`), and performs idempotent **Delta MERGE** upserts.
- **Gold Layer (`src/pipelines/gold_aggregation.py`):** Filters valid transactions and aggregates daily financial KPIs (`total_transactions`, `total_amount`, `approved_amount`, `avg_ticket`, `total_fraud_alerts`, `unique_customers`) into a partitioned Delta table (`daily_transactions_summary`) via **Delta MERGE**.

---

## Tech Stack

- **Language:** Python 3.10+
- **Processing Engine:** Apache Spark (`pyspark==3.5.0`) / Databricks Serverless (`environment_version: "3"`)
- **Storage & Governance:** Delta Lake (`delta-spark==3.2.0`) & Unity Catalog Volumes
- **Infrastructure as Code & Orchestration:** Databricks Asset Bundles (`databricks.yml`)
- **CI/CD & Testing:** GitHub Actions & `pytest`
- **Synthetic Data:** `faker`

---

## Project Structure

```text
lakehouse-transactions-bundle/
├── .github/
│   └── workflows/
│       └── ci.yml                  # Automated pytest suite on push & pull requests
├── data/
│   ├── raw/                        # Git-ignored local raw JSONL landing zone
│   ├── bronze/                     # Git-ignored local Bronze Delta table
│   ├── silver/                     # Git-ignored local Silver Delta table
│   └── gold/                       # Git-ignored local Gold Delta tables
├── scripts/
│   └── generate_mock_data.py       # CLI synthetic batch generator
├── src/
│   ├── common/
│   │   └── spark_session.py        # Hybrid SparkSession factory (Local Delta vs. Databricks Serverless)
│   └── pipelines/
│       ├── bronze_ingestion.py     # Raw JSONL -> Bronze Delta
│       ├── silver_transformation.py # Bronze -> Cleaned & Deduplicated Silver Delta
│       └── gold_aggregation.py     # Silver -> Partitioned Gold KPIs Delta
├── tests/
│   ├── conftest.py                 # Shared local SparkSession pytest fixture
│   ├── test_silver_transformation.py # Unit tests for deduplication, hashing, and quality flags
│   └── test_gold_aggregation.py    # Unit tests for filtering and KPI aggregations
├── .gitignore
├── databricks.yml                  # Databricks Asset Bundle (DAB) job, environments & target configs
├── README.md
├── requirements.txt
├── requirements-dev.txt
└── run_pipeline.py                 # Local end-to-end orchestrator script
```

---

## Running Locally

### 1. Prerequisites

- **Python 3.10+** and **Java (JDK 8, 11, or 17)** configured with `JAVA_HOME`.
- **Windows Native Execution Note:** If running natively on Windows without WSL/Docker, download `winutils.exe` and `hadoop.dll` (Hadoop 3.3.x) into `C:\hadoop\bin`, set `HADOOP_HOME=C:\hadoop`, and append `C:\hadoop\bin` to your system `PATH`.

### 2. Environment Setup

```powershell
# Create and activate virtual environment
python -m venv .venv
.\.venv\Scripts\Activate.ps1

# Install runtime and testing dependencies
pip install -r requirements.txt
pip install -r requirements-dev.txt
```

### 3. Execute Local Pipeline & Unit Tests

Run the entire Medallion pipeline locally or execute each stage individually:

```powershell
# Run full local pipeline end-to-end
python .\run_pipeline.py

# Or run individual layers
python .\scripts\generate_mock_data.py --records 5000 --output-dir data/raw
python .\src\pipelines\bronze_ingestion.py --input-path data/raw --output-path data/bronze
python .\src\pipelines\silver_transformation.py --input-path data/bronze --output-path data/silver
python .\src\pipelines\gold_aggregation.py --input-path data/silver --output-path data/gold

# Run pytest unit test suite
pytest
```

---

## Deploying to Databricks (DABs + Serverless)

The project uses **Databricks Asset Bundles (`databricks.yml`)** to deploy a 4-task DAG (`generate_mock_data` -> `bronze_ingestion` -> `silver_transformation` -> `gold_aggregation`) running on **Serverless Compute** and persisting Delta tables into **Unity Catalog Volumes**.

### 1. Configure Unity Catalog Volume

Ensure the target catalog, schema, and managed volume exist in your Databricks workspace:

```sql
CREATE SCHEMA IF NOT EXISTS workspace.transactions_lakehouse;
CREATE VOLUME IF NOT EXISTS workspace.transactions_lakehouse.lakehouse_data;
```

### 2. Validate, Deploy & Run

Authenticate via the Databricks CLI and deploy to the default `dev` target (or `-t prod` for production paths):

```powershell
# Validate bundle configuration
databricks bundle validate

# Deploy workflow and source files to workspace
databricks bundle deploy

# Trigger end-to-end pipeline run on Databricks Serverless
databricks bundle run medallion_transactions_job
```

---

## Conventions & Standards

- **Timezone & Encoding:** Strict **UTC** (`timezone.utc`) timestamps and **UTF-8** encoding across all layers.
- **Idempotency:** Both Silver (`transaction_id`) and Gold (`transaction_date`, `currency`) implement Delta Lake `MERGE` upserts to prevent duplicate records across incremental runs.
- **Commit Guidelines:** Follows the [Conventional Commits](https://www.conventionalcommits.org/) specification (`feat:`, `fix:`, `docs:`, `test:`, `chore:`).