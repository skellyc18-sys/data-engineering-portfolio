# Reliable Data Processing Pipeline

**Current version:** v0.2.0 — First Automated Data Ingestion
**Status:** In Development — Local MVP

## About the Project

This is a personal Data Engineering project that I'm developing to put into practice different concepts, tools, and technologies involved in building and maintaining data pipelines.

Based on my previous experience supporting production data workflows, I wanted to develop a project where I could work not only on data ingestion and processing, but also on operational challenges such as data validation, error handling, execution monitoring, and recovery from failures.

The goal is to build an end-to-end pipeline for transactional data, starting with a local implementation and gradually incorporating technologies such as PySpark, Apache Airflow, and AWS services. The first local MVP will focus on generating a daily Activity Report from transactional data. Additional transaction lifecycle and reconciliation reports are planned as subsequent enhancements.

## Current Implementation

The project now includes a working ingestion flow from the Mercado Pago Checkout API (sandbox) to local raw storage and PostgreSQL metadata tables.

- PostgreSQL running in Docker with persistent storage.
- Operational metadata for batches, runs, errors, checkpoints, and watermarks, separated from financial metrics.
- Initial canonical schema for merchants, data sources, orders, and payments.
- Parameterized SQL queries and transaction management, including rollback of related metadata operations.
- Monotonic checkpoint and watermark updates (tested independently).
- Authenticated HTTP requests with exponential backoff and jitter, and an orders adapter with pagination logic.
- Recursive removal of selected sensitive field names, deterministic UTF-8 JSON serialization, and SHA-256 checksums.
- Raw storage partitioned by merchant, source, and UTC extraction year, with unique batch filenames and atomic file publication under a single-writer assumption.
- Ingestion coordinator that extracts orders for a supplied date interval, persists raw data, and registers batch/run metadata and financial input totals by currency in one PostgreSQL transaction.
- Basic ingestion logging, unique attempt identifiers, and early validation of trigger types.
- 38 passing automated tests across four supporting modules.
- Transaction-level metadata retries with exponential backoff for selected transient PostgreSQL errors.
- Sidecar manifests containing extraction metadata and file integrity information.
- Manual orphan raw file recovery without repeating API extraction or raw storage operations.
- Recovery validation through checksum verification, record counts, data quality checks, and batch deduplication.
- Local Apache Spark environment using PySpark.
- Explicit schemas for Mercado Pago orders and nested payment structures.
- Schema-consistent JSON reading, including empty extraction files.
- Fail-fast handling of malformed JSON records.
- Automated tests for raw data reading and schema consistency.
- Flattening of nested Mercado Pago order and payment structures
  into independent DataFrames.
- Source-specific transformations preserving order-level and
  payment-level granularity.
- Batch metadata enrichment for data lineage and traceability.
- Handling of empty payment arrays and null payment elements.
- Automated testing of transformations, cardinality and schema
  consistency.

The first successful sandbox ingestion was validated manually on December 13, 2026 (December 14 UTC). The processing and reporting layers are still under development.

## Architecture

```mermaid
flowchart TD
    A[Mercado Pago API - Sandbox] --> B[Python Ingestion Coordinator]
    B --> AD[Mercado Pago Adapter]
    AD --> R[HTTP Retry Handler]
    B --> C[Local Raw Storage - JSON]
    C --> M[Operational and Financial Metadata]
    M --> DB[Database Connection Module]
    DB --> P[(PostgreSQL Control Tables)]
    P --> V[Docker Persistent Volume]
    T[Automated Tests] --> M
    T --> R
    T --> C

    C -.-> D[Data Processing - Python / PySpark]
    D -.-> E[Processed Data - Parquet]
    E -.-> F[Analytical Layer - DuckDB]
    F -.-> AR[Daily Activity Report]
    O[Apache Airflow] -.-> B
    O -.-> D
    O -.-> M

    classDef implemented fill:#dcfce7,stroke:#16a34a,color:#14532d
    classDef planned fill:#f1f5f9,stroke:#94a3b8,color:#475569,stroke-dasharray:5 5
    class A,B,AD,R,C,M,DB,P,V,T implemented
    class D,E,F,AR,O planned
```

- **Green:** Implemented components (not necessarily production-ready).
- **Gray:** Planned components.

The current implementation is local-first and does not require an AWS account.

### Raw Storage and Ingestion Lifecycle

```text
data/raw/
└── merchant_id=1/
    └── source_id=101/
        └── year=2026/
            └── batch_2026_12_14_<unique_id>.json
```

The partition date is based on extraction time in UTC, not the transaction date. Each extraction receives a unique batch identifier. The checksum is calculated over the exact sanitized, serialized bytes written to disk.

Raw files are persisted before metadata registration. Batch, run, and financial input metrics are committed together in PostgreSQL. A successful ingestion does not mean that downstream processing has completed: batch and run statuses remain `PENDING` until processing is implemented.

If database registration fails, the raw file is retained. PostgreSQL rolls back the metadata transaction, but the filesystem is not part of that transaction. Orphan-file recovery and metadata retries are planned; repeated independent extractions are not yet deduplicated.

## Tools and Technologies

| Technology | Purpose | Status |
|---|---|---|
| Python | Ingestion and pipeline development | Implemented |
| SQL / PostgreSQL | Metadata, control tables, canonical schema | Implemented |
| Docker / Docker Compose | Local infrastructure | Implemented |
| Psycopg 3 | Python and PostgreSQL integration | Implemented |
| Requests | HTTP requests and retry handling | Implemented |
| Mercado Pago Checkout API | Transactional source (sandbox) | Validated |
| pathlib / json / hashlib / decimal / logging | Raw storage, financial totals and logging | Implemented |
| unittest | Unit and database integration tests | Implemented |
| Git / GitHub | Version control and documentation | Implemented |
| Pandas | Data manipulation and validation | Pending |
| PySpark 4.1.4 | Distributed data processing and schema enforcement | Implemented — raw data reading |
| OpenJDK 17 | Java runtime for Apache Spark | Implemented |
| Apache Parquet | Columnar storage | Pending |
| DuckDB | Local analytical queries | Pending |
| Apache Airflow | Scheduling and orchestration | Pending |
| GitHub Actions | Continuous integration | Pending |

### AWS — Proposed Cloud Implementation

| AWS Service | Intended Purpose | Status |
|---|---|---|
| Amazon S3 | Raw and processed data storage | Planned |
| AWS Glue | ETL and transformations | Planned |
| AWS Glue Data Catalog | Data cataloging | Planned |
| Amazon Athena | Analytical SQL queries | Planned |
| AWS IAM | Access and permission management | Planned |
| Amazon CloudWatch | Monitoring and alerting | Planned |

Local development is prioritized to avoid infrastructure costs. Cloud deployment is separate from the local MVP.

## Metadata and Control Tables

Operational and financial metadata are separated so that the core execution tracking components can be reused across different data domains.

| Table | Description |
|---|---|
| `pipeline_batches` | Incoming batches, checksum, record counts, and status. |
| `pipeline_runs` | Executions, trigger information, processing metrics, heartbeats, and retries. |
| `pipeline_errors` | Errors associated with runs or transactions. |
| `pipeline_checkpoints` | Last confirmed processing position within a batch. |
| `pipeline_watermarks` | Incremental processing progress by source. |
| `financial_batch_metrics` | Batch-level input and output monetary totals and fees by currency. |
| `financial_run_metrics` | Run-level input and output monetary totals and fees by currency. |
| `ingestion_attempts` | Tracks individual ingestion attempts, extraction windows, execution stages, final statuses, errors, and associated batch and run identifiers. |

The initial canonical schema also defines `merchants`, `data_sources`, `orders`, and `payments`. Loading these business tables is pending.

| Module | Functions / Responsibility |
|---|---|
| `metadata_manager.py` | `register_batch`, `register_run`, `update_run`, `register_error`, `get_checkpoint`, `update_checkpoint`, `get_watermark`, `update_watermark` |
| `financial_metadata_manager.py` | `register_financial_batch_metrics`, `register_financial_run_metrics`, `update_financial_batch_metrics`, `update_financial_run_metrics` |
| `raw_storage.py` | `build_raw_path`, `sanitize_data`, `serialize_data`, `calculate_checksum`, `write_raw_file` |
| `mercadopago_adapter.py` | Configuration, authentication, UTC date formatting, order retrieval and pagination |
| `ingestion.py` | `ingest_mercadopago`: coordinates extraction, raw persistence and metadata registration |

Database connections are passed into metadata functions so related operations can share a transaction. Financial totals are aggregated using `Decimal`; unavailable fees are stored as `NULL`, not zero. Order totals represent source order amounts, not confirmed settlement or net revenue.

## Project Structure

```text
data-engineering-portfolio/
├── src/
│   ├── database.py
│   ├── metadata_manager.py
│   ├── financial_metadata_manager.py
│   ├── retry_handler.py
│   ├── mercadopago_adapter.py
│   ├── raw_storage.py
│   └── ingestion.py
│   └── daily_ingestion.py
│   └── mercadopago_schema.py
│   └── raw_reader.py
│   └── mercadopago_transformations.py
├── tests/
│   ├── test_metadata_manager.py
│   ├── test_financial_metadata_manager.py
│   ├── test_retry_handler.py
│   └── test_raw_storage.py
│   └── test_orphan_recovery.py
│   └── test_raw_reader.py
│   └── test_mercadopago_transformations.py
├── sql/
│   ├── 001_create_metadata_tables.sql
│   ├── 002_create_progress_tables.sql
│   ├── 003_create_canonical_tables.sql
│   └── 004_refactor_metadata.sql
│   └── 005_add_batch_extraction_window.sql
│   └── 006_create_ingestion_attempts.sql
├── tools/
│   └── mercadopago/
│       └── token_generator.html
├── data/                  # Local generated data; excluded from Git
├── compose.yaml
├── requirements.txt
├── .env.example
├── .gitignore
└── README.md
```

## Testing

### Latest Automated Test Results

Local regression run on December 23, 2026 (Mexico local time):

| Test Suite | Tests | Result |
|---|---:|---|
| Metadata Manager | 13 | Passed |
| Financial Metadata Manager | 10 | Passed |
| Retry Handler | 11 | Passed |
| Raw Storage | 11 | Passed |
| Data Validator | 10 | Passed |
| Ingestion | 16 | Passed |
| Orphan Recovery | 13 | Passed |
| Ingestion Attempts | 8 | Passed |
| Daily Ingestion | 9 | Passed |
| Mercado Pago Adapter | 15 | Passed |
| Raw Reader | 5 | Passed |
| Mercado Pago Transformations | 8 | Passed |
| **Total** | **129** | **Passed** |

The latest additions cover ingestion coordination, data validation, financial metrics across multiple currencies, sensitive data sanitization, and secure logging. They also verify the expected behavior when failures occur during extraction, raw storage, data validation, and metadata registration.

The full suite completed in 1.820 seconds in the local development environment.

Coverage includes HTTP success and failure scenarios, authenticated requests, retries and exhaustion; metadata transactions, referential integrity, currency-specific financial metrics, checkpoints and watermarks; UTC path construction, recursive sanitization, non-mutation, deterministic serialization, checksums, overwrite prevention and temporary-file cleanup after a simulated publication failure.

Database tests use unique identifiers and roll back test records. Raw storage tests use temporary directories. HTTP tests use mocks.

Batch-level idempotency has been implemented and validated through automated tests and real sandbox executions. Repeated extractions with the same source, extraction window, and checksum are skipped without creating additional raw files or metadata records.

Concurrent ingestion handling, orphan raw file recovery, and incremental extraction using watermarks remain under development.

### First Manual End-to-End Ingestion Validation

| Check | Observed result |
|---|---|
| Source | Mercado Pago Checkout API sandbox |
| Extraction interval | December 10 to December 11, 2026 (UTC boundaries) |
| Orders retrieved | 1 |
| Raw file | Successfully stored; SHA-256 independently verified |
| Metadata | One batch and one run committed, both `PENDING` |
| Financial input amount | MXN 1,000.00, recorded at batch and run levels |
| Financial input fees | `NULL` (not yet available/validated) |
| Trigger | `MANUAL` |

During integration, a lowercase trigger type violated a PostgreSQL CHECK constraint. The metadata transaction rolled back, while raw files were preserved. Three orphan files were observed with identical checksums. Normalization and early validation of trigger types resolved the failure; a subsequent ingestion completed successfully. The incident confirmed the separation between database atomicity and filesystem persistence.

Dedicated automated tests for the adapter and ingestion coordinator, multi-page extraction validation, and orphan-file recovery are still pending.

## Local Setup

The development environment uses Ubuntu through WSL2, Python 3.14, Docker Engine, and PostgreSQL 17.

### Prerequisites

- Python 3.14
- Docker Engine or Docker Desktop with Docker Compose
- Git and a Bash-compatible terminal
- Java 17 (OpenJDK), required for local Spark execution.

### 1. Environment configuration

From the repository root:

```bash
cp .env.example .env
java --version
```

Configure database credentials in `.env` before starting PostgreSQL. For sandbox ingestion, also configure `MERCADOPAGO_TEST_ACCESS_TOKEN` using your own test credentials. The sandbox token-generation utility additionally uses a test public key. Do not use production credentials or commit secrets.

### 2. Python environment

```bash
python3 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt
```

### 3. Start PostgreSQL

```bash
docker compose up -d
docker compose ps
docker compose exec postgres pg_isready
```

### 4. Initialize the database schema

For a **new, empty database**, execute the four SQL scripts in order:

```bash
for script in sql/001_create_metadata_tables.sql \
              sql/002_create_progress_tables.sql \
              sql/003_create_canonical_tables.sql \
              sql/004_refactor_metadata.sql \
              sql/005_add_batch_extraction_window.sql \
              sql/006_create_ingestion_attempts.sql; do
    docker compose exec -T postgres psql \
        -U portfolio_user -d portfolio_db \
        -v ON_ERROR_STOP=1 --single-transaction \
        -f - < "$script" || break
done
```

Adjust the database name and user if you changed the defaults. Do not rerun initialization blindly against an existing database. Migration 004 requires empty operational batch and run tables; existing records would require a separate migration/backfill strategy. A clean installation of the complete four-script sequence has not yet been independently validated.

### 5. Verify connectivity and run tests

```bash
python -m src.database
python -m unittest discover -s tests -v
```

PostgreSQL must be running with the current schema before executing database integration tests.

### 6. Run the sandbox ingestion example

```bash
python -m src.ingestion
```

The current module entry point uses a fixed example date interval. Adjust the interval to match orders in your own sandbox account. Run from the repository root. Repeated executions may create additional batches and raw files for the same source data; automatic scheduling and deduplication are pending.

The command returns an ingestion summary with batch and run identifiers, raw path, checksum, record count and ingestion status. Local files can be inspected with:

```bash
find data/raw -type f
```

### 7. Stop the local environment

```bash
deactivate
docker compose stop
```

The database remains available in its Docker persistent volume.

## Development Roadmap

### Phase 1 — Project Foundations

- [x] Define the initial pipeline architecture and MVP product scope.
- [x] Establish the local development environment using Python,
      Docker and PostgreSQL.
- [x] Design operational and financial metadata tables.
- [x] Implement database connectivity and metadata management modules.
- [x] Implement reusable HTTP retry mechanisms with exponential
      backoff and jitter.
- [x] Establish automated testing and project documentation.

### Phase 2 — Data Ingestion

- [x] Perform Mercado Pago API discovery and sandbox validation.
- [x] Implement authenticated, paginated API extraction.
- [x] Implement partitioned raw storage and overwrite protection.
- [x] Implement source data validation and sensitive field sanitization.
- [x] Generate operational and currency-level financial metadata.
- [x] Implement checksum-based batch deduplication and ingestion
      idempotency.
- [x] Implement transactional metadata registration and database
      retry mechanisms.
- [x] Implement raw file manifests and orphan batch recovery.
- [x] Implement ingestion attempt tracking, stage tracking and
      secure logging.
- [x] Implement UTC-based daily extraction windows and
      watermark management.
- [x] Complete automated testing and functional sandbox validation.

### Phase 3 — Data Processing

- [x] Establish a local Apache Spark environment using PySpark.
- [x] Explore nested transactional JSON structures.
- [x] Define explicit schemas for Mercado Pago orders and payments.
- [x] Implement structured raw JSON reading, empty extraction
      handling and fail-fast parsing.
- [x] Implement automated tests for the raw reading layer.
- [x] Flatten nested transactional structures into separate
      order-level and payment-level datasets.
- [x] Implement reusable source-specific transformations and
      batch metadata enrichment.
- [x] Validate transformation cardinality, schema consistency
      and empty or null payment handling.
- [ ] Implement canonical data models and standardized data types.
- [ ] Implement data quality rules and monetary precision controls.
- [ ] Implement partitioned analytical storage using Parquet.
- [ ] Implement checkpoint-based processing and recovery.
- [ ] Implement processing metadata and financial control totals.
- [ ] Implement local analytical queries using DuckDB.
- [ ] Generate the daily Activity Report.
- [ ] Validate processing idempotency, data lineage and
      financial consistency.

### Phase 4 — Orchestration and Monitoring

- [ ] Implement daily ingestion, processing and reporting workflows
      using Apache Airflow.
- [ ] Define workflow dependencies, scheduling and retry policies.
- [ ] Implement independent ingestion and reporting recovery workflows.
- [ ] Implement failure detection, operational monitoring and alerting.
- [ ] Define configurable SLA-based execution and recovery policies.
- [ ] Implement continuous integration using GitHub Actions.
- [ ] Complete end-to-end pipeline validation.
- [ ] Release the first local MVP: Daily Activity Report.

### Phase 5 — Cloud Architecture and Platform Evolution (Post-MVP)

- [ ] Adapt local storage to Amazon S3.
- [ ] Explore Databricks as a distributed data processing platform.
- [ ] Explore Delta Lake and medallion architecture patterns.
- [ ] Adapt analytical datasets and queries to Amazon Athena.
- [ ] Explore AWS Glue and Glue Data Catalog.
- [ ] Define IAM permissions and cloud security controls.
- [ ] Explore CloudWatch for operational monitoring and alerting.
- [ ] Evaluate cloud deployment costs and scalability.

### Future Product Enhancements (Post-MVP)

- [ ] Integrate additional transactional data providers.
- [ ] Implement file-based ingestion alongside API extraction.
- [ ] Develop transaction lifecycle reporting.
- [ ] Develop financial reconciliation capabilities.
- [ ] Explore business intelligence and analytical dashboards.

## Current Status and Limitations

Version v0.3.0 established the complete local data ingestion layer.
The project is currently progressing through Phase 3 — Data Processing,
with 121 automated tests successfully validated.

The pipeline is capable of extracting transactional data from the
Mercado Pago Orders API, storing sanitized raw data, registering
operational and financial metadata, detecting duplicate extractions,
and tracking ingestion attempts throughout their execution lifecycle.

Daily ingestion uses UTC-based extraction windows with an inclusive
start and exclusive end boundary.

Watermarks track the latest successfully reached extraction window.
They do not guarantee historical completeness, since failed windows
will be handled independently through future recovery workflows.

The current implementation supports transactional metadata retries
and manual orphan batch recovery through raw file manifests.
Scheduled execution, automated recovery pipelines, SLA-based
monitoring, and alerting remain planned for the orchestration phase.

The data processing layer now includes a local PySpark environment,
explicit schemas for Mercado Pago orders and nested payment structures,
and a reusable raw JSON reader.

The reader preserves schema consistency across populated and empty
extractions and uses fail-fast parsing to prevent malformed JSON
records from being silently accepted.

The processing layer now includes reusable PySpark transformations
that flatten nested order and payment structures into independent
datasets while preserving their respective granularity.

Both datasets are enriched with merchant, source and batch
identifiers to support data lineage and traceability.

Canonical data type conversion, business-level data quality
rules, deduplication across batches and analytical storage
remain under development.

The project currently operates in a local development environment
using Mercado Pago sandbox data. Production-scale performance,
cloud deployment, automated orchestration, and operational SLA
compliance have not yet been validated.

Through my previous professional experience, I've had the opportunity
to support production data pipelines, contribute to process improvements,
and troubleshoot issues affecting data processing and delivery.
With this project, I want to build on that experience by taking
ownership of the architecture, implementation, testing, and eventual
orchestration of an end-to-end pipeline.

I'll continue updating this repository as I implement and test
each remaining component.