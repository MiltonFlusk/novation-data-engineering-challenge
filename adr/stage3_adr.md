# Architecture Decision Record: Stage 3 Streaming Extension

**File:** `adr/stage3_adr.md`  
**Status:** Final
**Author:** Milton Flusk
**Date:** 21 December 2026
---

## Context

Stage 3 extended the existing batch medallion pipeline to support file-based micro-batch processing for the mobile product team's account-level transaction requirements. The interface supplied 12 JSONL files in `/data/stream/` at container startup, using the prescribed filename convention. The pipeline had to poll the directory, process unprocessed files in lexicographical order, and maintain two Delta output tables under `/data/output/stream_gold/`. `current_balances` maintains the latest balance for each account, while `recent_transactions` retains the latest 50 transactions per account. The specified latency target required each output update to occur within five minutes of the corresponding source event timestamp, measured as the difference between updated_at and transaction_timestamp. The implementation uses a bounded polling process with a configurable interval and a default maximum runtime of 900 seconds. This is file-based micro-batch ingestion rather than Spark Structured Streaming.

Before Stage 3, the project had a functioning Bronze, Silver and Gold batch pipeline. Its main components were `pipeline/ingest.py`, `pipeline/transform.py`, `pipeline/provision.py` and `pipeline/run_all.py`. The pipeline used PySpark and Delta Lake, with YAML-based configuration and data-quality rules. Stage 2 had also introduced more comprehensive transformation, quarantine, duplicate auditing and Gold validation logic. The Docker environment had been tested under the challenge's restricted resource and network conditions. Stage 3 therefore extended an established batch implementation by adding `pipeline/stream_ingest.py` and modifying `pipeline/run_all.py`, rather than replacing the original pipeline.

---

## Decision 1: How did your existing Stage 1 architecture facilitate or hinder the streaming extension?

The separation of responsibilities across `pipeline/ingest.py`, `pipeline/transform.py` and `pipeline/provision.py` made the Stage 3 extension relatively straightforward. Rather than modifying the existing batch transformations to accommodate a different input pattern, I added `pipeline/stream_ingest.py` as a separate processing component. The existing Spark session configuration, YAML configuration loader and Delta Lake conventions also provided a foundation for the new implementation. In particular, the Gold `dim_accounts` table supplied the opening account balances required by the streaming process. The existing use of Delta tables made it possible to apply MERGE operations when updating `current_balances` and `recent_transactions`.

However, the original architecture was primarily designed around complete batch datasets rather than continuously maintained account state. The stream therefore required its own event validation, deduplication, balance calculation and recent-transaction retention logic. Its schemas were defined within `stream_ingest.py` rather than through a shared schema registry. The original `run_all.py` was also designed around sequential batch execution and had to be extended to invoke the streaming process. A further implementation challenge arose when creating empty Spark DataFrames triggered a pandas, PyArrow and NumPy compatibility issue in the restricted Docker environment. I replaced that approach with Spark SQL table creation.

Most of the original Stage 1 and Stage 2 batch implementation remained intact. As a qualitative architectural estimate, approximately four-fifths of the original batch implementation was retained, rather than rewritten. This is not a measured line-count comparison. The batch ingestion, transformation and Gold provisioning responsibilities were preserved. Stage 3 was primarily additive: the streaming module introduced new processing logic, while the entry point was extended to include it. Although much of the original code survived, only selected components and established patterns were reused directly by the streaming implementation.

---

## Decision 2: What design decisions in Stage 1 would you change in hindsight?

In hindsight, I would separate schema definitions from individual processing modules from the beginning. The batch and streaming implementations both depend on explicit schemas, but the new `current_balances` and `recent_transactions` schemas were defined directly inside `pipeline/stream_ingest.py`. I would instead introduce a central schema module, such as `pipeline/schemas.py`, containing the definitions for Bronze, Silver, batch Gold and streaming outputs. This would make schema changes easier to review and reduce the risk of inconsistent field names, types or column ordering between pipeline components. It would also make validation and testing more consistent as new output tables are introduced.

I would also make the orchestration layer more explicit. `pipeline/run_all.py` currently executes the required stages sequentially through separate Python subprocesses. This is appropriate for the challenge's end-to-end execution contract, but I would separate the orchestration responsibilities into reusable batch and streaming functions while preserving `run_all.py` as the single scoring entry point. This would allow the batch and streaming paths to be tested independently without duplicating execution logic.

Finally, I would have designed the streaming state updates with restart behaviour and idempotency in mind. The current `processed_files` set is held in memory and resets when the process restarts. A controlled restart test demonstrated the consequence: replaying a previously processed 120-event file changed 120 account balances. The expected aggregate balance adjustment was -31,358.39, and the actual adjustment matched that amount, confirming that the transactions were applied again. Although the recent-transactions table retained unique transaction keys, the balance updates were not independently idempotent. I would introduce a durable processing manifest and a transaction-level application strategy so that processing history and balance updates could be reconciled. The current implementation satisfies the specified bounded file-processing approach, but these improvements would be important for a longer-running production service.

---

## Decision 3: How would you approach this differently if you had known Stage 3 was coming from the start?

If I had known the full Stage 3 requirements from the beginning, I would have designed the project around shared processing components with separate batch and micro-batch ingestion interfaces. Both paths would use a common event schema, validation functions, Spark session configuration and Delta writing utilities. The batch interface would read the original CSV and JSONL sources, while the micro-batch interface would discover and process stream files in lexicographical order. This would allow source-specific reading and scheduling behaviour to remain separate without duplicating common transformation and validation logic.

I would also have designed account state as a first-class data product from Day 1. `current_balances` would be a state table keyed by `account_id`, while `recent_transactions` would be maintained using the composite key `(account_id, transaction_id)`. Delta Lake would remain the preferred storage technology because it fits the challenge's offline Docker environment and existing output requirements. However, I would introduce a durable processing manifest to record completed files and make restart behaviour explicit. Balance updates would also need an idempotent application strategy so that replaying a file could not apply the same transaction delta twice. These measures are operational improvements; the challenge specification accepts in-memory processed-file tracking and does not assess exactly-once delivery.

For the overall structure, I would retain separate batch and streaming execution paths while sharing common libraries. The batch Gold outputs and streaming account-state outputs would remain logically separate because they serve different analytical purposes. I would also introduce shared schema definitions, reusable validation components and a more explicit orchestration interface from the beginning. Finally, I would build the Docker testing process around all three stages early in development, including tests for stream deduplication, balance reconciliation, restart behaviour and output freshness. This would reduce the amount of retrospective integration work and make the architecture easier to extend beyond the original challenge requirements.

---

## Appendix: Implementation Considerations

The current implementation has several deliberate constraints and areas for future improvement:

- **Processing model:** Directory polling with file-based micro-batches and Delta MERGE operations; not Spark Structured Streaming.
- **File tracking:** Processed filenames are held in an in-memory set and are not preserved across process restarts.
- **Balance updates:** Additive balance updates are not independently idempotent across a restart and replay.
- **Output consistency:** Updates to `current_balances` and `recent_transactions` are separate operations rather than one atomic transaction.
- **Data quality:** Rejected stream events are counted during processing, but there is no persistent stream-specific quarantine dataset or stream DQ report.
- **Runtime:** The polling process is bounded by a default maximum runtime of 900 seconds, configurable through `STREAM_MAX_RUNTIME_SECONDS`.
- **Latency:** The five-minute target is a specification requirement measured as `updated_at - transaction_timestamp`. Although the streaming outputs were successfully updated, the validation dataset contained source event timestamps from March 2026, while integrated testing occurred in December 2026. Consequently, the integrated run does not establish that the five-minute latency target was achieved. A dedicated test using appropriately timed event timestamps and measured output-update timestamps would be required.
- **Integrated execution validation:** The complete batch and streaming pipeline was executed successfully in Docker under the challenge resource and network restrictions. The container exited with code 0 and was not OOM-terminated. All 12 streaming files were processed, containing 2,415 events. The three batch Gold tables and two streaming Gold tables were published as Delta tables, with transaction logs and Parquet data files independently verified. The final DQ report contained the expected Gold record counts. The pipeline reported an execution duration of 1,755 seconds, while Docker recorded approximately 1,756 seconds of wall-clock execution against the 1,800-second limit. This left approximately 44 seconds of execution headroom, representing a performance risk if runtime conditions vary.

These limitations do not change the implemented batch pipeline or the successful Gold validation results. They identify areas that would require additional engineering for a production-grade, continuously operating streaming service.