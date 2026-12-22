#!/usr/bin/env bash
# =============================================================================
# run_tests.sh — Nedbank DE Challenge: Local Testing Harness
#
# Runs 7 checks against your pipeline submission before you push a stage tag.
# These checks mirror what the automated scoring system does. Fix any FAILs
# before submitting.
#
# Usage:
#   bash run_tests.sh [options]
#
# Options:
#   --keep-output      Preserve temporary output directory after testing
#   --stage N           Stage number to test: 1, 2, or 3 (default: 1)
#   --data-dir PATH     Host directory to mount as /data (default: ./sample)
#   --stream-dir PATH   Host directory to mount as /data/stream (Stage 3 only)
#   --image NAME        Docker image to test (default: my-submission:test)
#   --build             Build the image before testing (runs docker build .)
#   --timeout N         Per-container timeout in seconds (default: 900 for Stage 1, 1800 for Stages 2 and 3)
#   --help              Show this help message
#
# Examples:
#   bash run_tests.sh
#   bash run_tests.sh --stage 2 --data-dir /tmp/test-data --image my-sub:latest
#   bash run_tests.sh --stage 3 --stream-dir /tmp/stream-data --build
#
# Exit codes:
#   0   No checks failed (validation may include skipped checks)
#   1   One or more checks failed
# =============================================================================

set -euo pipefail

# ── Defaults ─────────────────────────────────────────────────────────────────
STAGE=1
DATA_DIR="./sample"
DATA_DIR_EXPLICIT=false
STREAM_DIR=""
IMAGE="my-submission:test"
DO_BUILD=false
KEEP_OUTPUT=false
TIMEOUT_SECS=""
TIMEOUT_EXPLICIT=false
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

# ── Colour helpers ────────────────────────────────────────────────────────────
# Disable colour if output is not a terminal (e.g. CI logs)
if [ -t 1 ]; then
    GREEN="\033[0;32m"
    RED="\033[0;31m"
    YELLOW="\033[0;33m"
    BOLD="\033[1m"
    RESET="\033[0m"
else
    GREEN="" RED="" YELLOW="" BOLD="" RESET=""
fi

pass() { echo -e "  ${GREEN}[PASS]${RESET} $1"; PASSES=$((PASSES + 1)); }
fail() { echo -e "  ${RED}[FAIL]${RESET} $1"; FAILURES=$((FAILURES + 1)); }
skip() { echo -e "  ${YELLOW}[SKIP]${RESET} $1"; SKIPPED=$((SKIPPED + 1)); }
info() { echo -e "  ${YELLOW}[INFO]${RESET} $1"; }
header() { echo -e "\n${BOLD}$1${RESET}"; }

PASSES=0
FAILURES=0
SKIPPED=0

# Clean up temporary resources whenever the script exits.
cleanup() {
    if [[ -n "${CONTAINER_NAME:-}" ]]; then
        docker rm -f "$CONTAINER_NAME" >/dev/null 2>&1 || true
    fi

    if [[ -n "${OUTPUT_DIR:-}" ]]; then
        if [[ "$KEEP_OUTPUT" == true ]]; then
            info "Preserving test output at: $OUTPUT_DIR"
        else
            rm -rf "$OUTPUT_DIR"
        fi
    fi
    if [[ -n "${SPARK_LOCAL_VOLUME:-}" ]]; then
        docker volume rm "$SPARK_LOCAL_VOLUME" >/dev/null 2>&1 || true
    fi
}

trap cleanup EXIT

# ── Argument parsing ──────────────────────────────────────────────────────────
while [[ $# -gt 0 ]]; do
    case "$1" in
        --stage|--data-dir|--stream-dir|--image|--timeout)
            OPTION="$1"

            if [[ $# -lt 2 || -z "$2" || "$2" == --* ]]; then
                echo "Error: $OPTION requires a value."
                exit 1
            fi

            case "$OPTION" in
                --stage)      STAGE="$2" ;;
                --data-dir)
                    DATA_DIR="$2"
                    DATA_DIR_EXPLICIT=true
                    ;;
                --stream-dir) STREAM_DIR="$2" ;;
                --image)      IMAGE="$2" ;;
                --timeout)
                    TIMEOUT_SECS="$2"
                    TIMEOUT_EXPLICIT=true
                    ;;
            esac

            shift 2
            ;;
        --build)
            DO_BUILD=true
            shift
            ;;
        --keep-output)
            KEEP_OUTPUT=true
            shift
            ;;
        --help)
            sed -n '/^# Usage/,/^[^#]/p' "$0" | grep '^#' | sed 's/^# \?//'
            exit 0
            ;;
        *)
            echo "Unknown option: $1 (run with --help for usage)"
            exit 1
            ;;
    esac
done

# ── Validate stage argument ───────────────────────────────────────────────────
if [[ ! "$STAGE" =~ ^[123]$ ]]; then
    echo "Error: --stage must be 1, 2, or 3 (got: $STAGE)"
    exit 1
fi

# Set the default timeout according to the challenge stage.
if [[ "$TIMEOUT_EXPLICIT" == false ]]; then
    if [[ "$STAGE" == "1" ]]; then
        TIMEOUT_SECS=900
    else
        TIMEOUT_SECS=1800
    fi
fi

# Validate timeout.
if [[ ! "$TIMEOUT_SECS" =~ ^[1-9][0-9]*$ ]]; then
    echo "Error: --timeout must be a positive integer (got: $TIMEOUT_SECS)"
    exit 1
fi

# Validate explicitly supplied data directory.
if [[ "$DATA_DIR_EXPLICIT" == true && ! -d "$DATA_DIR" ]]; then
    echo "Error: Data directory does not exist: $DATA_DIR"
    exit 1
fi

# Stage 3 requires a streaming input directory.
if [[ "$STAGE" == "3" ]]; then
    if [[ -z "$STREAM_DIR" ]]; then
        echo "Error: Stage 3 requires --stream-dir."
        exit 1
    fi

    if [[ ! -d "$STREAM_DIR" ]]; then
        echo "Error: Streaming directory does not exist: $STREAM_DIR"
        exit 1
    fi
elif [[ -n "$STREAM_DIR" && ! -d "$STREAM_DIR" ]]; then
    echo "Error: Streaming directory does not exist: $STREAM_DIR"
    exit 1
fi

# Verify Windows path conversion utility.
if ! command -v cygpath >/dev/null 2>&1; then
    echo "Error: cygpath is required for Docker Desktop path conversion."
    exit 1
fi

# ── Resolve data directory ────────────────────────────────────────────────────
# If --data-dir was not explicitly set and the default ./sample doesn't exist,
# fall back gracefully but warn the user.
if [[ "$DATA_DIR" == "./sample" ]] && [[ ! -d "$DATA_DIR" ]]; then
    info "No --data-dir supplied and ./sample not found."
    info "Create a data directory with accounts.csv, transactions.jsonl,"
    info "customers.csv, and config/pipeline_config.yaml, then re-run with:"
    info "  bash run_tests.sh --data-dir /path/to/your/data"
    DATA_DIR=""
fi

# Convert to absolute path if provided
if [[ -n "$DATA_DIR" ]]; then
    DATA_DIR="$(cd "$DATA_DIR" && pwd)"
fi

if [[ -n "$STREAM_DIR" ]]; then
    STREAM_DIR="$(cd "$STREAM_DIR" && pwd)"
fi

# Convert host paths to Windows format for Docker Desktop.
DATA_DIR_DOCKER=""
if [[ -n "$DATA_DIR" ]]; then
    DATA_DIR_DOCKER="$(cygpath -m "$DATA_DIR")"
fi

STREAM_DIR_DOCKER=""
if [[ -n "$STREAM_DIR" ]]; then
    STREAM_DIR_DOCKER="$(cygpath -m "$STREAM_DIR")"
fi

# ── Summary banner ────────────────────────────────────────────────────────────
echo ""
echo -e "${BOLD}=== Nedbank DE Challenge — Local Test Harness ===${RESET}"
echo "  Stage:      $STAGE"
echo "  Image:      $IMAGE"
echo "  Data dir:   ${DATA_DIR:-'(not set)'}"
[[ "$STAGE" == "3" ]] && echo "  Stream dir: ${STREAM_DIR:-'(not set)'}"
echo "  Timeout:    ${TIMEOUT_SECS}s"
echo ""

# =============================================================================
# CHECK 1: Docker image builds successfully
# =============================================================================
header "Check 1: Docker image builds"

if $DO_BUILD; then
    info "Building image from current directory..."
    if docker build -t "$IMAGE" . > /tmp/docker_build.log 2>&1; then
        pass "docker build succeeded"
    else
        fail "docker build failed — see /tmp/docker_build.log for details"
        echo ""
        echo "  Last 20 lines of build log:"
        tail -20 /tmp/docker_build.log | sed 's/^/    /'
        echo ""
        echo -e "${RED}Build failed. Fix the Dockerfile before running other checks.${RESET}"
        exit 1
    fi
else
    # Check that the image exists locally
    if docker image inspect "$IMAGE" > /dev/null 2>&1; then
        pass "Image '$IMAGE' found locally (use --build to rebuild)"
    else
        fail "Image '$IMAGE' not found. Build it first or pass --build"
        echo "  Hint: docker build -t $IMAGE ."
        # Cannot proceed without an image
        echo ""
        echo -e "${RED}Cannot run remaining checks without a valid image.${RESET}"
        exit 1
    fi
fi

# =============================================================================
# CHECK 2: Container starts and exits with code 0
# =============================================================================
header "Check 2: Container runs and exits 0"

if [[ -z "$DATA_DIR" ]]; then
    skip "No data directory available — container run skipped"
    info "Provide sample data with --data-dir to enable this check"
else
    # Prepare a fresh, empty output directory so we test against a clean run
    OUTPUT_DIR="$(mktemp -d /tmp/de_test_output.XXXXXX)"
	mkdir -p "$OUTPUT_DIR"
	OUTPUT_DIR_DOCKER="$(cygpath -m "$OUTPUT_DIR")"
        OUTPUT_DIR_DUCKDB="$(cygpath -m "$OUTPUT_DIR")"

	# Use a Docker-managed volume for Spark shuffle storage
	SPARK_LOCAL_VOLUME="de_test_spark_$$"
	docker volume create "$SPARK_LOCAL_VOLUME" >/dev/null

    # Build the docker run command using the same security flags as the scorer
    CONTAINER_NAME="de_test_${STAGE}_$$"

    DOCKER_RUN_CMD=(
        docker run --rm
        --name "$CONTAINER_NAME"
        --network=none
        --memory=2g --memory-swap=2g
        --cpus=2
        --pids-limit=512
        --read-only
        --tmpfs /tmp:rw,size=512m
        --cap-drop=ALL
        --security-opt no-new-privileges
        -e PYTHONDONTWRITEBYTECODE=1
        -e "PIPELINE_TIMEOUT_SECONDS=${TIMEOUT_SECS}"
	-e SPARK_LOCAL_DIRS=/spark-local
	--mount "type=volume,source=${SPARK_LOCAL_VOLUME},target=/spark-local"
        -v "${DATA_DIR_DOCKER}/input:/data/input:ro"
        -v "${DATA_DIR_DOCKER}/config:/data/config:ro"
        -v "${OUTPUT_DIR_DOCKER}:/data/output:rw"
    )

    # Stage 3: also mount the stream directory
    if [[ "$STAGE" == "3" ]] && [[ -n "$STREAM_DIR" ]]; then
        DOCKER_RUN_CMD+=(-v "${STREAM_DIR_DOCKER}:/data/stream:ro")
    fi

    DOCKER_RUN_CMD+=("$IMAGE")

    info "Running container (timeout: ${TIMEOUT_SECS}s)..."

    # Require the timeout utility to prevent indefinitely running containers.
    if ! command -v timeout > /dev/null 2>&1; then
        fail "Required utility 'timeout' is unavailable. Install it before running the test harness."
        exit 1
    fi

    TIMED_OUT=false
    if MSYS_NO_PATHCONV=1 timeout "$TIMEOUT_SECS" "${DOCKER_RUN_CMD[@]}" > /tmp/container_run.log 2>&1; then
        EXIT_CODE=0
    else
        EXIT_CODE=$?
        if [[ $EXIT_CODE -eq 124 ]]; then
            TIMED_OUT=true
            info "Stopping timed-out container '$CONTAINER_NAME'..."
            docker stop --time 10 "$CONTAINER_NAME" >/dev/null 2>&1 || true
            docker rm -f "$CONTAINER_NAME" >/dev/null 2>&1 || true
        fi
    fi

    if $TIMED_OUT; then
        fail "Container timed out after ${TIMEOUT_SECS}s (exit code 124)"
        info "The scoring system allows 30 minutes. Optimise your pipeline."
    elif [[ $EXIT_CODE -eq 0 ]]; then
        pass "Container exited with code 0"
    elif [[ $EXIT_CODE -eq 137 ]]; then
        fail "Container killed by OOM (exit 137). Reduce memory usage."
        info "Hard limit is 2 GB. Use local[2] Spark, avoid .toPandas() on large frames."
    else
        fail "Container exited with code $EXIT_CODE (expected 0)"
        info "Check /tmp/container_run.log for the Python traceback"
        echo ""
        echo "  Last 30 lines of container output:"
        tail -30 /tmp/container_run.log | sed 's/^/    /'
    fi

    # ==========================================================================
    # CHECK 3: Output directory structure exists
    # ==========================================================================
    header "Check 3: Output directory structure"

    EXPECTED_DIRS=(
        "bronze"
        "silver"
        "gold"
    )

    ALL_DIRS_OK=true
    for dir in "${EXPECTED_DIRS[@]}"; do
        if [[ -d "$OUTPUT_DIR/$dir" ]]; then
            pass "/data/output/$dir/ exists"
        else
            fail "/data/output/$dir/ not found — your pipeline must create this directory"
            ALL_DIRS_OK=false
        fi
    done

    # Stage 3: stream_gold directories
    if [[ "$STAGE" == "3" ]]; then
        for dir in "stream_gold/current_balances" "stream_gold/recent_transactions"; do
            if [[ -d "$OUTPUT_DIR/$dir" ]]; then
                pass "/data/output/$dir/ exists"
            else
                fail "/data/output/$dir/ not found"
                ALL_DIRS_OK=false
            fi
        done
    fi

    # ==========================================================================
    # CHECK 4: Gold layer Delta tables are readable by DuckDB
    # ==========================================================================
    header "Check 4: Gold layer Delta tables readable by DuckDB"

    # DuckDB is detected and executed directly on the host.
    # If unavailable, only the Delta table structure can be checked.

    GOLD_TABLES=("fact_transactions" "dim_accounts" "dim_customers")
    DUCKDB_AVAILABLE=false

    # Try to locate duckdb on the host first (fast path)
    if command -v duckdb > /dev/null 2>&1; then
        DUCKDB_AVAILABLE=true
    fi

    check_gold_table_duckdb() {
        local table="$1"
        local table_path="$OUTPUT_DIR/gold/$table"
        local table_path_duckdb
        table_path_duckdb="$(cygpath -m "$table_path")"

        if [[ ! -d "$table_path" ]]; then
            fail "gold/$table/ directory not found"
            return
        fi

        if $DUCKDB_AVAILABLE; then
            # Run DuckDB directly on the host
            local row_count
            row_count=$(duckdb -csv -noheader -c "INSTALL delta; LOAD delta; SELECT COUNT(*) FROM delta_scan('${table_path_duckdb}');" 2>/dev/null | grep -E '^[0-9]+$' | head -1 || echo "ERROR")

            if [[ ! "$row_count" =~ ^[0-9]+$ ]]; then
                fail "gold/$table/ exists but DuckDB could not return a valid row count"
                info "Ensure your pipeline writes valid Delta Lake format (_delta_log/ must be present)"
            elif [[ "$row_count" -eq 0 ]]; then
                fail "gold/$table/ is a valid Delta table but contains 0 rows"
            else
                pass "gold/$table/ readable by DuckDB ($row_count rows)"
            fi
         else
            # Structural validation only; DuckDB read-back is unavailable.
            if [[ -d "$table_path/_delta_log" ]]; then
                pass "gold/$table/ contains _delta_log/ (Delta transaction log present)"
                skip "gold/$table/ DuckDB read-back not performed (DuckDB unavailable)"
            else
                fail "gold/$table/ found but _delta_log/ missing — not a valid Delta table"
                info "Write using delta format in PySpark: df.write.format('delta').save(path)"
            fi
        fi
    }

    for table in "${GOLD_TABLES[@]}"; do
        check_gold_table_duckdb "$table"
    done

    # ==========================================================================
    # CHECK 5: Validation queries execute without error
    # ==========================================================================
    header "Check 5: Validation queries execute without error"

    # These are the three queries from validation_queries.sql.
    # We check structural correctness (query runs, returns expected row counts)
    # rather than exact values (exact values require the full dataset answer key).

    if $DUCKDB_AVAILABLE; then
        # Build a DuckDB script that registers the Gold tables and runs all 3 queries
        DUCKDB_SCRIPT=$(cat <<DUCKDB_EOF
INSTALL delta;
LOAD delta;

-- Register Gold tables as views
CREATE VIEW fact_transactions AS SELECT * FROM delta_scan('${OUTPUT_DIR_DUCKDB}/gold/fact_transactions');
CREATE VIEW dim_accounts      AS SELECT * FROM delta_scan('${OUTPUT_DIR_DUCKDB}/gold/dim_accounts');
CREATE VIEW dim_customers     AS SELECT * FROM delta_scan('${OUTPUT_DIR_DUCKDB}/gold/dim_customers');

-- Q1: Transaction volume by type (expected: 4 rows)
SELECT 'Q1' AS query, COUNT(*) AS result_rows FROM (
    SELECT transaction_type, COUNT(*) AS cnt, SUM(amount) AS total_amount
    FROM fact_transactions
    GROUP BY transaction_type
    ORDER BY transaction_type
);

-- Q2: Orphaned accounts (expected: 0)
SELECT 'Q2' AS query, COUNT(*) AS unlinked_accounts
FROM dim_accounts a
LEFT JOIN dim_customers c ON a.customer_id = c.customer_id
WHERE c.customer_id IS NULL;

-- Q3: Province distribution (expected: up to 9 rows)
SELECT 'Q3' AS query, COUNT(*) AS result_rows FROM (
    SELECT c.province, COUNT(DISTINCT a.account_id) AS account_count
    FROM dim_accounts a
    JOIN dim_customers c ON a.customer_id = c.customer_id
    GROUP BY c.province
    ORDER BY c.province
);
DUCKDB_EOF
)
        set +e
        QUERY_OUTPUT=$(echo "$DUCKDB_SCRIPT" | duckdb -csv -noheader 2>/tmp/duckdb_queries.log)
        QUERY_STATUS=$?
        set -e

        if [[ "$QUERY_STATUS" -ne 0 ]] || grep -q "Error" /tmp/duckdb_queries.log 2>/dev/null; then
            fail "One or more validation queries failed to execute"
            info "See /tmp/duckdb_queries.log for the error"
            tail -10 /tmp/duckdb_queries.log | sed 's/^/    /'
        else
            # Q1: expect all 4 transaction types
            Q1_TYPES=$(echo "$QUERY_OUTPUT" | awk -F',' '$1 == "Q1" {print $2}')
            if [[ "$Q1_TYPES" =~ ^[0-9]+$ ]] && [[ "$Q1_TYPES" == "4" ]]; then
                pass "Q1 (transaction_type distribution) found all 4 expected transaction types"
            else
                fail "Q1 returned '${Q1_TYPES:-no result}' (expected 4 transaction types: CREDIT, DEBIT, FEE, REVERSAL)"
            fi

            # Q2: expect 0 orphaned accounts
            Q2_ORPHANS=$(echo "$QUERY_OUTPUT" | awk -F',' '$1 == "Q2" {print $2}')
            if [[ "$Q2_ORPHANS" =~ ^[0-9]+$ ]] && [[ "$Q2_ORPHANS" == "0" ]]; then
                pass "Q2 (orphaned accounts) returned 0 — all accounts link to a customer"
            else
                fail "Q2 returned '${Q2_ORPHANS:-no result}' (expected 0 orphaned accounts)"
            fi

            # Q3: expect between 1 and 9 provinces
            Q3_ROWS=$(echo "$QUERY_OUTPUT" | awk -F',' '$1 == "Q3" {print $2}')
            if [[ ! "$Q3_ROWS" =~ ^[0-9]+$ ]]; then
                fail "Q3 returned '${Q3_ROWS:-no result}' (expected a numeric province count)"
            elif [[ "$Q3_ROWS" -ge 1 ]] && [[ "$Q3_ROWS" -le 9 ]]; then
                pass "Q3 (province distribution) returned $Q3_ROWS province rows (expected at most 9)"
            elif [[ "$Q3_ROWS" -eq 0 ]]; then
                fail "Q3 returned 0 rows — province join produced no results"
            else
                fail "Q3 returned $Q3_ROWS rows (expected at most 9 — one per SA province)"
            fi
        fi
    else
        skip "Validation query execution not performed (DuckDB unavailable)"
        info "Install DuckDB (https://duckdb.org) to enable this check"
        info "The scoring system always runs these queries; install duckdb before submitting"
    fi

    # ==========================================================================
    # CHECK 6 (Stage 2+): DQ report structure and content
    # ==========================================================================
    if [[ "$STAGE" -ge 2 ]]; then
        header "Check 6: DQ report (Stage 2+)"

        DQ_REPORT="$OUTPUT_DIR/dq_report.json"
        DQ_REPORT_WINDOWS="$(cygpath -w "$DQ_REPORT")"

        if [[ ! -f "$DQ_REPORT" ]]; then
            fail "dq_report.json not found at /data/output/dq_report.json"
        elif command -v python3 > /dev/null 2>&1; then

            set +e
            VALIDATION_RESULT=$(DQ_REPORT_WINDOWS="$DQ_REPORT_WINDOWS" python3 - <<'PYEOF' 2>&1
import json
import os
import sys

report_path = os.environ["DQ_REPORT_WINDOWS"]

required_top_level = {
    "$schema",
    "run_timestamp",
    "stage",
    "source_record_counts",
    "dq_issues",
    "gold_layer_record_counts",
    "execution_duration_seconds",
}

required_source_counts = {
    "accounts_raw",
    "transactions_raw",
    "customers_raw",
}

required_gold_counts = {
    "fact_transactions",
    "dim_accounts",
    "dim_customers",
}

required_issue_fields = {
    "issue_type",
    "records_affected",
    "percentage_of_total",
    "handling_action",
    "records_in_output",
}

try:
    with open(report_path, encoding="utf-8") as file:
        report = json.load(file)
except (OSError, json.JSONDecodeError) as error:
    print(f"INVALID_REPORT: {error}")
    sys.exit(1)

if not isinstance(report, dict):
    print("INVALID_REPORT: Top-level JSON value must be an object")
    sys.exit(1)

missing = required_top_level - report.keys()
if missing:
    print(f"MISSING_KEYS: {', '.join(sorted(missing))}")
    sys.exit(1)

if report["$schema"] != "nedbank-de-challenge/dq-report/v1":
    print("INVALID_SCHEMA: Unexpected DQ report schema identifier")
    sys.exit(1)

if report["stage"] not in ("2", "3"):
    print("INVALID_STAGE: Expected stage 2 or 3")
    sys.exit(1)

for field in ("source_record_counts", "gold_layer_record_counts"):
    if not isinstance(report[field], dict):
        print(f"INVALID_FIELD: {field} must be an object")
        sys.exit(1)

missing_sources = required_source_counts - report["source_record_counts"].keys()
if missing_sources:
    print(f"MISSING_SOURCE_COUNTS: {', '.join(sorted(missing_sources))}")
    sys.exit(1)

missing_gold = required_gold_counts - report["gold_layer_record_counts"].keys()
if missing_gold:
    print(f"MISSING_GOLD_COUNTS: {', '.join(sorted(missing_gold))}")
    sys.exit(1)

for section in ("source_record_counts", "gold_layer_record_counts"):
    for name, value in report[section].items():
        if type(value) is not int or value < 0:
            print(f"INVALID_COUNT: {section}.{name}")
            sys.exit(1)

duration = report["execution_duration_seconds"]
if type(duration) is not int or duration < 0:
    print("INVALID_DURATION: execution_duration_seconds must be a non-negative integer")
    sys.exit(1)

if not isinstance(report["run_timestamp"], str) or not report["run_timestamp"]:
    print("INVALID_TIMESTAMP: run_timestamp must be a non-empty string")
    sys.exit(1)

issues = report["dq_issues"]
if not isinstance(issues, list):
    print("INVALID_DQ_ISSUES: dq_issues must be a list")
    sys.exit(1)

for index, issue in enumerate(issues):
    if not isinstance(issue, dict):
        print(f"INVALID_ISSUE: Entry {index} must be an object")
        sys.exit(1)

    missing_fields = required_issue_fields - issue.keys()
    if missing_fields:
        print(f"MISSING_ISSUE_FIELDS: Entry {index}: {', '.join(sorted(missing_fields))}")
        sys.exit(1)

    if not isinstance(issue["issue_type"], str) or not issue["issue_type"]:
        print(f"INVALID_ISSUE_TYPE: Entry {index}")
        sys.exit(1)

    if not isinstance(issue["handling_action"], str) or not issue["handling_action"]:
        print(f"INVALID_HANDLING_ACTION: Entry {index}")
        sys.exit(1)

    for field in ("records_affected", "records_in_output"):
        value = issue[field]
        if type(value) is not int or value < 0:
            print(f"INVALID_ISSUE_COUNT: Entry {index}, field {field}")
            sys.exit(1)

    percentage = issue["percentage_of_total"]
    if (
        isinstance(percentage, bool)
        or not isinstance(percentage, (int, float))
        or not 0 <= percentage <= 100
    ):
        print(f"INVALID_PERCENTAGE: Entry {index}")
        sys.exit(1)

print(
    "OK: "
    f"stage={report['stage']}, "
    f"source_counts={len(required_source_counts)}, "
    f"dq_issues={len(issues)}, "
    f"gold_counts={len(required_gold_counts)}"
)
PYEOF
)
            set -e

            if echo "$VALIDATION_RESULT" | grep -q "^OK:"; then
                pass "DQ report structure and contents validated ($VALIDATION_RESULT)"
            else
                fail "DQ report validation failed: $VALIDATION_RESULT"
            fi

        else
            skip "DQ report validation not performed (Python 3 unavailable)"
        fi
    fi

    # ==========================================================================
    # CHECK 7 (Stage 3): Streaming output tables exist and are non-empty
    # ==========================================================================
    if [[ "$STAGE" -eq 3 ]]; then
        header "Check 7: Streaming tables (Stage 3)"

        STREAM_TABLES=("current_balances" "recent_transactions")

        for table in "${STREAM_TABLES[@]}"; do
            TABLE_PATH="$OUTPUT_DIR/stream_gold/$table"
            TABLE_PATH_DUCKDB="$(cygpath -m "$TABLE_PATH")"

            if [[ ! -d "$TABLE_PATH" ]]; then
                fail "stream_gold/$table/ not found"
                info "Your streaming pipeline must write to /data/output/stream_gold/$table/"
                continue
            fi

            if [[ ! -d "$TABLE_PATH/_delta_log" ]]; then
                fail "stream_gold/$table/ exists but has no _delta_log/ — not a Delta table"
                continue
            fi

            # Check for at least one parquet file (non-empty table)
            PARQUET_COUNT=$(find "$TABLE_PATH" -name "*.parquet" | wc -l)
            if [[ "$PARQUET_COUNT" -gt 0 ]]; then
                if $DUCKDB_AVAILABLE; then
                    if ROW_COUNT=$(duckdb -csv -noheader -c "INSTALL delta; LOAD delta; SELECT COUNT(*) FROM delta_scan('${TABLE_PATH_DUCKDB}');" 2>/dev/null) && [[ "$ROW_COUNT" =~ ^[0-9]+$ ]]; then
                        if [[ "$ROW_COUNT" -gt 0 ]]; then
                            pass "stream_gold/$table/ is a non-empty Delta table ($ROW_COUNT rows)"
                        else
                            fail "stream_gold/$table/ is a Delta table but contains 0 rows"
                        fi
                    else
                        fail "stream_gold/$table/ exists but DuckDB could not read it as a Delta table"
                    fi
                else
                    pass "stream_gold/$table/ contains Parquet data files ($PARQUET_COUNT file(s))"
                    skip "stream_gold/$table/ DuckDB read-back not performed (DuckDB unavailable)"
                fi
            else
                fail "stream_gold/$table/ has _delta_log/ but no parquet files — table is empty"
            fi
        done
    fi

fi

# =============================================================================
# Final summary
# =============================================================================
echo ""
echo -e "${BOLD}=== Test Summary ===${RESET}"
echo "  Stage tested: $STAGE"

echo "  PASS: $PASSES"
echo "  FAIL: $FAILURES"
echo "  SKIP: $SKIPPED"
echo ""

if [[ $FAILURES -gt 0 ]]; then
    echo -e "  ${RED}${FAILURES} check(s) failed.${RESET} Fix the issues above before submitting."
    echo ""
    echo "  The scoring system will record zero correctness points for any"
    echo "  stage where the container exits non-zero or outputs are absent."
    exit 1
elif [[ $SKIPPED -gt 0 ]]; then
    echo -e "  ${YELLOW}No failures detected, but validation is incomplete.${RESET}"
    echo "  Resolve the skipped checks before treating this run as release-ready."
    exit 0
else
    echo -e "  ${GREEN}All checks passed.${RESET} Validation is complete."
    echo ""
    echo "  Next step (after reviewing your changes and obtaining approval):"
    echo "    git tag -a stage${STAGE}-submission -m \"Stage ${STAGE} submission\""
    echo "    git push origin stage${STAGE}-submission"
    exit 0
fi
