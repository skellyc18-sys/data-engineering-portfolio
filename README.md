# Reliable Data Processing Pipeline

**Current version:** v0.1.0 — Project Foundations  
**Status:** In Development

## About the Project

This is a personal Data Engineering project that I'm developing to put into practice different concepts, tools, and technologies involved in building and maintaining data pipelines.

Based on my previous experience supporting production data workflows, I wanted to develop a project where I could work not only on data ingestion and processing, but also on some of the operational challenges that come with maintaining these processes, such as data validation, error handling, execution monitoring, and recovery from failures.

The idea is to build an end-to-end pipeline for transactional data, starting with a local implementation and gradually incorporating additional technologies such as PySpark, Apache Airflow, and AWS services.

For now, I'm focusing on building the main components of the pipeline locally while keeping in mind how these components could be integrated into a cloud-based architecture in the future.

## Current Implementation

At this stage, the project focuses mainly on the infrastructure and metadata management components of the pipeline.

The following functionalities have been implemented:

- PostgreSQL database running in a Docker container with persistent storage.
- Metadata and control tables to keep track of batches, executions, errors, checkpoints, and watermarks.
- Python modules for database connectivity and metadata management.
- Parameterized SQL queries and transaction management.
- Automatic rollback when related database operations fail.
- Checkpoint and watermark updates that prevent processing progress from moving backwards.
- HTTP retry handling using exponential backoff and jitter.
- Environment-based configuration to avoid exposing credentials in the source code.
- Automated unit and integration tests.

Although the actual data processing pipeline is still pending, these components will be used throughout its development.

## Architecture

The following diagram represents the general architecture that I'm working towards, including both the components that have already been implemented and those that are still pending.

```mermaid
flowchart TD
    A[Data Sources] -.-> B[Data Ingestion - Python]
    B -.-> C[Raw Storage - Local / AWS S3]
    C -.-> D[Data Processing - PySpark / AWS Glue]
    D -.-> E[Processed Data - Parquet / S3]
    E -.-> F[Analytical Layer - DuckDB / Athena]

    O[Apache Airflow] -.-> B
    O -.-> D
    O -.-> M[Metadata Manager]

    B -.-> R[HTTP Retry Handler]

    M --> DB[Database Connection Module]
    DB --> P[(PostgreSQL Control Tables)]
    P --> V[Docker Persistent Volume]

    T[Automated Tests] --> M
    T --> R

    classDef implemented fill:#dcfce7,stroke:#16a34a,color:#14532d
    classDef planned fill:#f1f5f9,stroke:#94a3b8,color:#475569,stroke-dasharray:5 5

    class M,R,DB,P,V,T implemented
    class A,B,C,D,E,F,O planned
```

- **Green:** Components already implemented.
- **Gray:** Components pending implementation.

The AWS components represent the proposed cloud architecture. The current version runs locally and does not require an AWS account.

## Tools and Technologies

The following table includes the technologies currently being used in the project, as well as those that I plan to incorporate during the next stages of development.

| Technology | Purpose | Status |
|---|---|---|
| Python | Pipeline development, automation, and data processing | Implemented |
| SQL | Data manipulation and metadata management | Implemented |
| PostgreSQL | Metadata and operational control tables | Implemented |
| Docker | Local containerized infrastructure | Implemented |
| Docker Compose | Container configuration and management | Implemented |
| Psycopg 3 | Python and PostgreSQL integration | Implemented |
| Requests | HTTP requests and retry handling | Implemented |
| unittest | Unit and integration testing | Implemented |
| Git / GitHub | Version control and project documentation | Implemented |
| Pandas | Data manipulation and validation | Pending |
| PySpark | Distributed data processing | Pending |
| Apache Parquet | Columnar data storage | Pending |
| DuckDB | Local analytical queries | Pending |
| Apache Airflow | Pipeline scheduling and orchestration | Pending |
| GitHub Actions | Continuous integration and automated testing | Pending |

### AWS — Proposed Cloud Implementation

One of the objectives of this project is to develop a local solution that could eventually be adapted to an AWS environment.

The AWS services currently considered for the project are:

| AWS Service | Intended Purpose | Status |
|---|---|---|
| Amazon S3 | Raw and processed data storage | Planned |
| AWS Glue | ETL processes and data transformations | Planned |
| AWS Glue Data Catalog | Data cataloging and schema management | Planned |
| Amazon Athena | SQL queries over data stored in S3 | Planned |
| AWS IAM | Access and permission management | Planned |
| Amazon CloudWatch | Monitoring, logging, and alerting | Planned |

I'm currently prioritizing local development to avoid infrastructure costs. The AWS implementation will be considered separately from the local MVP.

## Metadata and Control Tables

One of the first things I decided to implement was the metadata management layer.

Instead of focusing exclusively on processing data, I wanted to have a way to keep track of what happens during each execution, identify failures, and determine where the pipeline should resume when something goes wrong.

The current database consists of five control tables:

| Table | Description |
|---|---|
| `pipeline_batches` | Stores information about incoming batches, input metrics, and processing status. |
| `pipeline_runs` | Keeps track of individual executions, processing metrics, status, heartbeats, and retries. |
| `pipeline_errors` | Stores errors associated with pipeline executions or individual transactions. |
| `pipeline_checkpoints` | Keeps track of the last confirmed processing position within a batch. |
| `pipeline_watermarks` | Keeps track of incremental processing progress for each data source. |

The metadata operations are managed through a Python module that currently includes eight functions:

| Function | Description |
|---|---|
| `register_batch()` | Registers a new batch. |
| `register_run()` | Registers a new pipeline execution. |
| `update_run()` | Updates execution status and processing metrics. |
| `register_error()` | Registers a pipeline error. |
| `get_checkpoint()` | Retrieves the current checkpoint. |
| `update_checkpoint()` | Inserts or advances a checkpoint. |
| `get_watermark()` | Retrieves the current watermark. |
| `update_watermark()` | Inserts or advances a watermark. |

For the database operations, I decided to pass the connection as a parameter instead of creating a new connection inside each function. This allows related operations, such as registering a batch and its corresponding execution, to be performed within the same transaction.

If one of these operations fails, the transaction can be rolled back without leaving incomplete records in the database.

## Project Structure

```text
data-engineering-portfolio/
│
├── src/
│   ├── database.py
│   ├── metadata_manager.py
│   └── retry_handler.py
│
├── tests/
│   ├── test_metadata_manager.py
│   └── test_retry_handler.py
│
├── sql/
│   ├── 001_create_metadata_tables.sql
│   └── 002_create_progress_tables.sql
│
├── compose.yaml
├── requirements.txt
├── .env.example
├── .gitignore
└── README.md
```

## Testing

The project currently includes two sets of automated tests:

- Unit tests for the HTTP retry handler, using mocks to simulate different HTTP responses and connection errors.
- Integration tests for the metadata management module, using a real PostgreSQL database.

### Current Test Results

| Test Suite | Tests | Latest Local Result |
|---|---:|---|
| Retry Handler | 8 | Passed |
| Metadata Manager | 7 | Passed |
| **Total** | **15** | **Passed** |

Some of the scenarios covered by these tests include:

- Successful HTTP requests.
- Transient and permanent HTTP errors.
- Connection errors and timeouts.
- Retry exhaustion.
- Batch and execution registration.
- Database constraint violations and transaction rollback.
- Execution status and metadata updates.
- Pipeline error registration.
- Checkpoint and watermark initialization.
- Prevention of checkpoint and watermark regression.

For the integration tests, each test uses its own database connection and unique identifiers. Test records are rolled back after execution to avoid leaving unnecessary data in the database.

Additional tests will be incorporated as the pipeline develops, particularly for data quality, idempotency, and recovery from processing failures.

## Local Setup

The following instructions are based on my current development environment, which uses Ubuntu through WSL2, Python 3.14, Docker Engine, and PostgreSQL 17.

### Prerequisites

- Python 3.14
- Docker Engine or Docker Desktop
- Docker Compose
- Git
- Bash-compatible terminal

### 1. Environment configuration

From the root directory of the project, create a local configuration file:

```bash
cp .env.example .env
```

Update the database password in `.env` before starting PostgreSQL.

The `.env` file is excluded from version control to avoid exposing local credentials.

### 2. Python environment

Create and activate a virtual environment:

```bash
python3 -m venv .venv
source .venv/bin/activate
```

Install the required dependencies:

```bash
python -m pip install -r requirements.txt
```

### 3. Start PostgreSQL

```bash
docker compose up -d
docker compose ps
docker compose exec postgres pg_isready
```

Make sure PostgreSQL is ready to accept connections before continuing.

### 4. Create the control tables

For a new database, execute the following SQL scripts in order:

```bash
docker compose exec -T postgres psql \
    -U portfolio_user \
    -d portfolio_db \
    -v ON_ERROR_STOP=1 \
    --single-transaction \
    -f - < sql/001_create_metadata_tables.sql
```

```bash
docker compose exec -T postgres psql \
    -U portfolio_user \
    -d portfolio_db \
    -v ON_ERROR_STOP=1 \
    --single-transaction \
    -f - < sql/002_create_progress_tables.sql
```

These scripts only need to be executed when initializing a new database.

If you modified the default database name or username in your environment configuration, make sure to update the commands accordingly.

### 5. Verify database connectivity

```bash
python -m src.database
```

### 6. Run the automated tests

```bash
python -m unittest discover -s tests -v
```

PostgreSQL must be running and the control tables must have been created before executing the integration tests.

### 7. Stop the local environment

```bash
deactivate
docker compose stop
```

The database and its tables will remain available in the Docker persistent volume.

## Development Roadmap

The project is being developed incrementally. My intention is to have each main component working and tested before integrating it into the complete pipeline.

### Phase 1 — Project Foundations

- [x] Local development environment.
- [x] Docker and PostgreSQL configuration.
- [x] Metadata and control tables.
- [x] Database connectivity.
- [x] HTTP retry handler.
- [x] Metadata management module.
- [x] Unit and integration testing.
- [x] Initial project documentation.

### Phase 2 — Data Ingestion

- [ ] Define transactional data sources.
- [ ] Implement data extraction from APIs and files.
- [ ] Store and organize raw data.
- [ ] Implement data validation.
- [ ] Generate ingestion metadata.
- [ ] Integrate incremental ingestion with watermarks.

### Phase 3 — Data Processing

- [ ] Data cleaning and transformations.
- [ ] Distributed processing using PySpark.
- [ ] Checkpoint-based processing and recovery.
- [ ] Store processed data in Parquet format.
- [ ] Implement an analytical layer using DuckDB.
- [ ] Data reconciliation and aggregation.
- [ ] End-to-end idempotency testing.

### Phase 4 — Orchestration and Monitoring

- [ ] Implement Apache Airflow DAGs.
- [ ] Configure scheduled executions and dependencies.
- [ ] Implement logging and monitoring.
- [ ] Integrate retry and recovery mechanisms.
- [ ] Implement continuous integration using GitHub Actions.
- [ ] Complete end-to-end pipeline testing.

### Phase 5 — Cloud Architecture

- [ ] Adapt the storage layer to Amazon S3.
- [ ] Explore AWS Glue for ETL and distributed processing.
- [ ] Integrate AWS Glue Data Catalog.
- [ ] Adapt analytical queries to Amazon Athena.
- [ ] Define IAM roles and permissions.
- [ ] Explore CloudWatch for logging and monitoring.

The first MVP will focus on the local implementation. Cloud deployment is a subsequent objective and is not required to run the current project.

## Current Status and Limitations

Version v0.1.0 represents the initial foundation of the project.

At this point, the database infrastructure, metadata management functions, retry handler, and their corresponding tests have been implemented.

The ingestion, transformation, analytical, and orchestration layers are still under development. The current checkpoint and watermark mechanisms have been tested independently, but they still need to be integrated with the actual data processing pipeline.

Through my previous professional experience, I've had the opportunity to work with production data pipelines, support their daily operations, contribute to process and design improvements, and troubleshoot issues affecting data processing and delivery.

With this project, I want to build on that experience and further strengthen my Data Engineering skills by taking ownership of the entire development process, from the initial architecture and design decisions to the implementation, testing, and orchestration of an end-to-end data pipeline.

I'll continue updating this repository as I implement and test each of the remaining components.