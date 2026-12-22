# Nedbank Data Engineering Challenge

**Data Engineering Track | 2026**

A PySpark and Delta Lake data engineering pipeline designed to ingest, transform, validate and provision transactional banking data through a Bronze–Silver–Gold architecture, with an additional file-based micro-batch ingestion path for near-real-time account updates.

---

## 1. Project Overview

This project addresses a data engineering challenge based on a South African retail banking and fintech partnership.

The business scenario involves a bank partnering with a mobile-first fintech that manages virtual accounts and transactional activity. The bank requires clean, structured and auditable data to support analytical reporting, regulatory requirements and future AI-driven decision-making.

The solution implements a medallion data architecture that processes three primary datasets:

- Accounts
- Customers
- Transactions

The pipeline transforms the source data into validated Delta tables and provisions a dimensional Gold layer for analytical consumption.

A subsequent Stage 3 extension introduces a directory-based micro-batch ingestion process that updates account balances and recent transaction records.

### Key objectives

- Build a structured, repeatable data ingestion pipeline.
- Preserve source data and ingestion metadata.
- Standardise and validate records before analytical provisioning.
- Identify, resolve and audit duplicate transactions.
- Enforce referential integrity between accounts, customers and transactions.
- Produce a dimensional Gold model with stable surrogate keys.
- Generate data quality reporting and quarantine invalid records.
- Extend the batch architecture with incremental Delta Lake updates.
- Operate within the challenge's constrained Docker environment.

---

## 2. Architecture

The solution follows a Bronze–Silver–Gold medallion architecture.

```text
                  SOURCE DATA
                       |
          +------------+------------+
          |            |            |
       Accounts     Customers   Transactions
          |            |            |
          +------------+------------+
                       |
                       v
              BRONZE: INGESTION
                       |
          Raw Delta datasets with:
          - Source metadata
          - Ingestion timestamps
          - Original source values
                       |
                       v
             SILVER: TRANSFORMATION
                       |
          - Data type standardisation
          - Date and timestamp parsing
          - Currency normalisation
          - Duplicate resolution
          - Referential integrity checks
          - Data quality classification
          - Quarantine and audit outputs
                       |
                       v
               GOLD: PROVISIONING
                       |
          +------------+------------+
          |            |            |
       Fact         Customer      Account
    Transactions    Dimension    Dimension
          |            |            |
          +------------+------------+
                       |
                       v
              ANALYTICAL OUTPUTS

                       |
                       |
              STAGE 3 EXTENSION
                       |
                Stream JSONL Files
                       |
                       v
             DIRECTORY POLLING
                       |
                       v
              MICRO-BATCH PROCESSING
                       |
                 DELTA MERGE
                       |
          +------------+------------+
          |                         |
     Current Balances       Recent Transactions
```

The batch and streaming outputs are separated because they serve different analytical and operational purposes.

- `gold/` contains the batch dimensional model.
- `stream_gold/` contains account-level state and recent transaction records.

---

## 3. Technology Stack

| Technology | Purpose |
|---|---|
| Python 3.11 | Pipeline implementation |
| Apache Spark 3.5.0 | Distributed data processing |
| PySpark | DataFrame transformations |
| Delta Lake 3.1.0 | Transactional storage and merge operations |
| Parquet | Columnar data storage |
| PyYAML | Configuration loading |
| DuckDB | SQL-based validation |
| Docker | Reproducible execution environment |
| Git | Version control |

The implementation uses native Spark DataFrame operations for large-scale processing rather than collecting datasets into Python or Pandas.

---

## 4. Repository Structure

```text
Novation-data-engineering-rebuild/
│
├── adr/
│   └── stage3_adr.md
│
├── config/
│   ├── dq_rules.yaml
│   └── pipeline_config.yaml
│
├── docs/
│   ├── adr_template.md
│   ├── challenge_brief.md
│   ├── challenge_rules.md
│   ├── data_dictionary.md
│   ├── docker_interface_contract.md
│   ├── dq_report_template.json
│   ├── output_schema_spec.md
│   ├── README_DOCKER.md
│   ├── resource_constraints.md
│   ├── stage2_spec_addendum.md
│   ├── stage3_spec_addendum.md
│   ├── stream_interface_spec.md
│   ├── submission_guide.md
│   └── validation_queries.sql
│
├── infrastructure/
│   ├── Dockerfile.base
│   └── run_tests.sh
│
├── pipeline/
│   ├── __init__.py
│   ├── check_gold_schema.py
│   ├── config_loader.py
│   ├── ingest.py
│   ├── provision.py
│   ├── run_all.py
│   ├── spark_session.py
│   ├── stream_ingest.py
│   ├── transform.py
│   └── validate_gold.py
├── stream/
│   └── README.md
│
├── .dockerignore
├── .gitignore
├── Dockerfile
├── MANIFEST.md
├── README.md
├── README_FIRST.md
└── requirements.txt
```

Historical backups and generated datasets are excluded from the primary source-code structure.

---

## 5. Pipeline Execution

The pipeline is orchestrated through:

```text
pipeline/run_all.py
```

The entry point executes the batch stages sequentially:

1. `pipeline.ingest`
2. `pipeline.transform`
3. `pipeline.provision`

Each module runs as a separate Python subprocess.

Execution behaviour is controlled by `pipeline.mode` and `streaming.enabled`:

- `batch`: executes the three batch stages. Streaming is skipped.
- `full` with streaming enabled: executes the batch stages followed by `pipeline.stream_ingest`.
- `full` with streaming disabled: executes the batch stages only.

The orchestrator stops execution if a stage returns a non-zero exit code. A successful completion is reported only after all configured stages finish.

### Local execution

From the repository root, with the required Python and Spark environment configured:

```powershell
python -m pipeline.run_all
```

### Docker build

```powershell
docker build -t my-submission:test .
```

The challenge environment supplies the required input and output mounts and applies the resource and security restrictions described in the Docker interface contract.

---

## 6. Bronze Layer — Ingestion

**Module:** `pipeline/ingest.py`

The ingestion layer reads the three source datasets:

| Source | Format |
|---|---|
| Accounts | CSV |
| Customers | CSV |
| Transactions | JSONL |

Before Spark processing begins, the pipeline verifies that all required source files exist.

The accounts and customers CSV files are read with schema inference disabled, preserving their original source values as strings. Transactions are handled separately: Spark infers the nested JSON schema, then parses the original JSON lines while retaining the raw JSON for validation and audit purposes.

Each ingested record receives additional metadata:

- `ingestion_timestamp`
- `source_file`

The datasets are written independently as Delta tables.

### Design considerations

- Source records are preserved before standardisation.
- Missing input files cause execution to fail.
- Reserved metadata column collisions are rejected.
- Bronze ingestion uses overwrite semantics for a complete batch run.

**Output:**

```text
data/output/bronze/
├── accounts/
├── customers/
└── transactions/
```

---

## 7. Silver Layer — Transformation and Data Quality

**Module:** `pipeline/transform.py`

The Silver layer converts raw Bronze records into standardised, validated datasets.

### Data standardisation

The transformation process includes:

- Text trimming and normalisation.
- Data type conversion.
- Date and timestamp parsing.
- Decimal amount handling.
- Currency standardisation.
- Transaction type validation.
- Required-field validation.

Recognised currency representations, including `ZAR`, `R`, `RAND`, `RANDS` and `710`, are standardised to `ZAR`.

### Duplicate resolution

Transactions are evaluated using `transaction_id`.

When multiple records share an identifier, the pipeline ranks records using the following selection criteria:

1. Records not marked as retries.
2. Earlier transaction timestamps.
3. Earlier ingestion timestamps.
4. Source filename ordering.

The selection is deterministic when the ordering fields distinguish the competing records. If records tie across all four fields, their relative selection is not guaranteed.

One record is retained and removed duplicates are written to an audit dataset.

Duplicate resolution also records the relevant duplicate information for investigation.

### Data quality handling

The pipeline identifies and handles several categories of data quality issues:

| Data quality issue | Handling |
|---|---|
| Orphaned account references | Flagging and quarantine |
| Invalid or incorrectly typed amounts | Flagging and quarantine |
| Invalid dates | Validation and quarantine where required |
| Missing required fields | Flagging and quarantine |
| Invalid currency variants | Normalisation or quarantine |
| Duplicate transactions | Deterministic resolution and audit |

The Silver transformation produces both individual and consolidated data quality flags.

The primary `dq_flag` field records the first applicable issue, while `dq_flags` retains the associated issue classifications.

### Data quality outputs

```text
data/output/
├── silver/
│   ├── accounts/
│   ├── customers/
│   └── transactions/
│
├── quarantine/
├── audit/
│   └── duplicates/
│
└── dq_report.json
```

The data quality report includes processing counts, issue metrics and duplicate-resolution information.

The DQ implementation is configuration-backed, although not every YAML rule action is dynamically interpreted by the transformation engine.

---

## 8. Gold Layer — Dimensional Modelling

**Module:** `pipeline/provision.py`

The Gold layer provisions three analytical Delta tables.

### Fact table: `fact_transactions`

The transaction fact table contains transaction-level information and foreign keys to the account and customer dimensions.

Key attributes include:

- Transaction identifier.
- Account and customer surrogate keys.
- Transaction date and timestamp.
- Transaction type.
- Merchant category and subcategory.
- Transaction amount.
- Currency.
- Channel.
- Province.
- Data quality flag.
- Ingestion timestamp.

### Dimension: `dim_accounts`

Contains account-level descriptive information, including:

- Account identifier.
- Customer identifier.
- Account type and status.
- Opening date.
- Product tier.
- Digital channel.
- Credit limit.
- Current balance.
- Last activity date.

### Dimension: `dim_customers`

Contains customer-level descriptive information, including:

- Customer identifier.
- Gender.
- Province.
- Income band.
- Customer segment.
- Risk score.
- KYC status.
- Derived age band.

### Surrogate key strategy

The pipeline generates deterministic surrogate keys using SHA-256 hashes of natural identifiers.

The hash is converted into a 60-bit integer representation suitable for a BIGINT field.

This approach provides stable keys across repeated executions using the same natural identifiers.

### Gold validation

Before writing the Gold tables, the pipeline checks:

- Required fields and nullability.
- Exact output column order.
- Primary-key uniqueness.
- Allowed values.
- Referential integrity.
- Province consistency.
- Currency standardisation.

The three Gold datasets are written as Delta tables.

```text
data/output/gold/
├── fact_transactions/
├── dim_accounts/
└── dim_customers/
```

---

## 9. Stage 3 — File-Based Micro-Batch Processing

**Module:** `pipeline/stream_ingest.py`

Stage 3 extends the batch pipeline with a file-based micro-batch ingestion process.

The implementation uses directory polling and Delta Lake MERGE operations. It does not use the Spark Structured Streaming API or an external message broker.

### Input

The challenge supplies 12 JSONL files in `/data/stream/` at container startup. The implementation polls this directory, discovers unprocessed files and processes them in lexicographical filename order.

Files follow this naming convention:

```text
stream_YYYYMMDD_HHMMSS_NNNN.jsonl
```

The pipeline discovers files matching `stream_*.jsonl` and processes them in lexicographic filename order.

The configured polling interval is 10 seconds.

### Initial account balances

Before applying stream events, the pipeline seeds the streaming balance table from the batch Gold `dim_accounts` dataset.

This provides an initial account balance snapshot against which subsequent transaction events are applied.

### Current balances

Output:

```text
data/output/stream_gold/current_balances/
```

The table maintains one record per account.

Updates use Delta MERGE operations keyed on `account_id`.

Supported transaction balance movements:

| Transaction type | Balance treatment |
|---|---|
| CREDIT | Increase |
| REVERSAL | Increase |
| DEBIT | Decrease |
| FEE | Decrease |

### Recent transactions

Output:

```text
data/output/stream_gold/recent_transactions/
```

The table uses Delta MERGE operations keyed on:

```text
(account_id, transaction_id)
```

It retains the latest 50 transactions per account, ordered by transaction timestamp.

### Processing and reliability considerations

The implementation tracks processed filenames in an in-memory set during execution.

This prevents repeated processing during the same uninterrupted run, but the tracking state does not persist across process restarts.

Consequently, restarting the pipeline can cause previously processed files to be discovered again. Because balance updates are additive, this creates a potential duplicate-application risk.

The balance and recent-transaction tables are also updated separately rather than as one atomic operation.

These are recognised limitations and potential areas for future reliability improvements.

### Runtime

The streaming process has a default maximum runtime of 900 seconds.

The runtime can be configured using:

```text
STREAM_MAX_RUNTIME_SECONDS
```

The polling loop is bounded rather than continuously running indefinitely.

---

## 10. Data Quality and Validation

Validation is performed at multiple points in the pipeline.

### Silver validation

The transformation layer evaluates source records for:

- Missing required values.
- Invalid or incorrectly typed transaction amounts.
- Invalid dates.
- Invalid currencies.
- Orphaned account references.
- Duplicate transactions.

Invalid records are classified, quarantined where appropriate and reflected in the data quality report.

### Gold validation

The Gold provisioning module validates the dimensional model before writing the analytical tables.

Two supporting utilities are available:

- `pipeline/check_gold_schema.py` — inspects Gold table row counts, column names and Spark schemas.
- `pipeline/validate_gold.py` — performs formal Gold-layer validation, including schema, completeness, uniqueness and referential integrity checks.

### Challenge SQL validation

The supplied validation queries are documented in:

```text
docs/validation_queries.sql
```

They evaluate three principal requirements:

| Query | Validation | Acceptance criterion |
|---|---|---|
| 1 | Transaction volume by type | Four transaction types; counts within ±2% |
| 2 | Unlinked accounts | Zero unlinked accounts |
| 3 | Province distribution | Nine provinces; counts within ±5% |

The additional Stage 2 DQ query provides a self-check of flagged and unflagged transaction records.

The SQL validation queries use DuckDB's Delta extension to read the Gold tables.

### Spark execution-plan diagnostic

`tests/inspect_transaction_plan.py` provides a diagnostic for examining the physical execution plan used during transaction deduplication.

It uses the Bronze transactions Delta table at `/data/output/bronze/transactions` and displays the formatted Spark execution plan. Run it in an environment where this table is accessible.

This diagnostic supports performance investigation; it is not part of the production pipeline or the official challenge validation suite.

---

## 11. Docker Deployment and Resource Constraints

The solution is designed around the supplied challenge Docker base image:

```text
nedbank-de-challenge/base:1.0
```

The Docker environment provides the required Python, Spark and Delta dependencies.

The implementation is designed to operate within the challenge constraints:

| Constraint | Limit |
|---|---:|
| Memory | 2 GB |
| CPU | 2 vCPU |
| Batch execution time | 30 minutes |
| Network access | Disabled during execution |
| Root filesystem | Read-only |
| Temporary storage | Restricted writable `/tmp` |

### Snappy compatibility

The Docker implementation includes an additional build-time step to extract the Snappy native library from the supplied PySpark distribution.

The library is made available from:

```text
/usr/local/lib/snappy
```

This avoids relying on runtime downloads or writing native libraries into restricted temporary locations.

Delta dependencies are also made available during image construction to avoid runtime network access.

---

## 12. Output Structure

The principal output structure is:

```text
data/output/
│
├── bronze/
│   ├── accounts/
│   ├── customers/
│   └── transactions/
│
├── silver/
│   ├── accounts/
│   ├── customers/
│   └── transactions/
│
├── gold/
│   ├── fact_transactions/
│   ├── dim_accounts/
│   └── dim_customers/
│
├── stream_gold/
│   ├── current_balances/
│   └── recent_transactions/
│
├── quarantine/
│
├── audit/
│   └── duplicates/
│
└── dq_report.json
```

Each Delta dataset contains transaction-log metadata under `_delta_log/` alongside its Parquet data files.

Generated data and runtime outputs are excluded from source control.

---

## 13. Validation Results

The pipeline was subjected to automated regression testing, isolated end-to-end execution, official-style Docker deployment testing, independent Gold-layer validation and Delta Lake read-back verification.

### Regression testing

The Stage 2 regression suite completed successfully.

| Test category | Tests | Result |
|---|---:|---|
| Customer transformations | 14 | PASS |
| Data quality reporting | 3 | PASS |
| Gold provisioning | 13 | PASS |
| Transaction transformations | 19 | PASS |
| **Total** | **49** | **PASS** |

### End-to-end pipeline execution

Three successful full batch executions were completed using isolated output directories.

| Execution | Configuration | Duration | Result |
|---|---|---:|---|
| Corrected isolated run | Separate input, config and output mounts | 775 seconds | PASS |
| Single-mount compatibility run | Official-style `/data` mount with explicit Spark local directory | 790 seconds | PASS |
| Final default-configuration run | Single `/data` mount using the Docker image's default Spark configuration | 892 seconds | PASS |

The final execution used the Docker image's default `SPARK_LOCAL_DIRS=/data/output/_spark-local` setting without manually supplying the environment variable.

The final run completed under the following resource and security restrictions:

- Network disabled (`--network=none`).
- Memory limited to 2 GB, including swap.
- CPU limited to 2 cores.
- Process limit of 512.
- Read-only container filesystem.
- Writable 512 MB `/tmp` temporary filesystem.
- All Linux capabilities dropped.
- No privilege escalation.
- A single host directory mounted at `/data`.

| Metric | Result |
|---|---:|
| Execution mode | Batch |
| Final execution time | 892 seconds |
| Configured execution budget | 1,800 seconds |
| Remaining execution budget | 908 seconds |
| Pipeline completion | PASS |

The final execution completed in approximately 49.6% of the available execution budget.

### Gold validation results

The independent Gold validator was executed successfully against the final default-configuration output.

| Validation category | Result |
|---|---:|
| Total checks | 58 |
| Passed | 58 |
| Failed | 0 |
| Exit code | 0 |

The validator checked:

- Exact schema conformance.
- Silver-to-Gold record reconciliation.
- Required-field completeness.
- Business rules and permitted values.
- Primary-key uniqueness.
- Referential integrity.
- Recognised transaction types.
- Provincial account distribution.

**All 58 validation checks passed.**

### Record reconciliation

The final pipeline produced the following Gold record counts:

| Gold table | Records |
|---|---:|
| `dim_customers` | 240,000 |
| `dim_accounts` | 298,500 |
| `fact_transactions` | 2,835,755 |
| **Total** | **3,374,255** |

All three Gold tables reconciled with their corresponding Silver datasets.

### Independent Delta Lake read-back

All six Silver and Gold Delta tables were independently opened and queried using Spark during the corrected isolated execution. Their Delta transaction histories and actual record counts were inspected.

| Dataset | Delta version | Records | Result |
|---|---:|---:|---|
| Silver customers | 0 | 240,000 | PASS |
| Silver accounts | 0 | 298,500 | PASS |
| Silver transactions | 0 | 2,835,755 | PASS |
| Gold customers | 0 | 240,000 | PASS |
| Gold accounts | 0 | 298,500 | PASS |
| Gold fact transactions | 0 | 2,835,755 | PASS |

### Data quality reporting

The corrected DQ reporting implementation was tested against regression fixtures and exercised during the full pipeline executions.

The final execution produced a valid Stage 2 report conforming to the `nedbank-de-challenge/dq-report/v1` schema.

| Data quality issue | Records affected | Percentage |
|---|---:|---:|
| Duplicate transactions | 150,000 | 4.76% |
| Orphaned transactions | 78,398 | 2.49% |
| Invalid types | 94,463 | 3.00% |
| Invalid dates | 147,658 | 4.00% |
| Currency variants | 23,678 | 0.75% |
| Missing required fields | 1,500 | 0.04% |

The report also records the handling action and number of affected records retained in the Silver output.

### Independent SQL validation

The Stage 1 challenge harness successfully executed its three DuckDB SQL validation queries:

| SQL validation | Result |
|---|---|
| Transaction-type aggregation | PASS — four transaction types |
| Orphaned account references | PASS — zero orphaned accounts |
| Province distribution | PASS — all nine provinces represented |

The corrected Stage 2 Gold validator independently confirmed the presence of all four transaction types and all nine provinces.

### Validation scope

The challenge's hidden answer-key comparisons and their published tolerances were not independently reproduced. The validation results documented here therefore represent the checks actually executed, rather than a claim of complete equivalence with the hidden scoring answer key.

The independent Delta read-back of all six tables was completed on the corrected isolated execution. The final default-configuration execution was separately verified through its DQ report and the 58-check Gold validation.

## 14. Limitations and Future Improvements

The implementation meets the core architectural objectives of the challenge, but several areas could be strengthened.

### Pipeline architecture

- Centralise schemas into a shared schema registry.
- Separate orchestration logic from the main pipeline entry point.
- Introduce reusable validation and Delta writing utilities.

### Data quality

- Extend YAML-driven DQ configuration so that handling actions and rule parameters control transformation behaviour, rather than primarily serving as reporting metadata.
- Improve reconciliation between dataset-level and transaction-level quality metrics.
- Expand automated testing for edge cases.

### Streaming reliability

- Introduce durable processed-file tracking.
- Make balance updates idempotent across process restarts.
- Improve recovery after interrupted processing.
- Consider transactional coordination between the two streaming outputs.
- Add explicit per-event SLA measurements.

### Operational monitoring

- Add structured execution metrics.
- Improve error reporting and processing observability.
- Track processing latency and resource utilisation.

These improvements would move the implementation closer to a production-oriented data platform while retaining the lightweight architecture required by the challenge.

---

## 15. Project Summary

This project demonstrates the implementation of a multi-stage banking data engineering pipeline using Python, PySpark, Delta Lake and Docker.

The solution covers:

- Structured ingestion of heterogeneous source datasets.
- Medallion data architecture.
- Data standardisation and quality management.
- Deterministic duplicate resolution.
- Dimensional modelling.
- Referential integrity and schema validation.
- Delta Lake storage and merge operations.
- File-based micro-batch processing.
- Execution within constrained container environments.

The project also highlights the engineering trade-offs involved in extending a batch-oriented data architecture to support incremental account-level updates.

**The emphasis is on correctness, scalability, maintainability, reproducibility and transparent technical decision-making.**