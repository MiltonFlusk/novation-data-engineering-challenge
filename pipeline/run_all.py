"""
Pipeline entry point.

Executes the configured batch and streaming pipeline stages
in separate Python processes.
"""

import json
import os
import subprocess
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

from pipeline.config_loader import load_pipeline_config, resolve_path


PROJECT_ROOT = Path(__file__).resolve().parents[1]

DEFAULT_EXECUTION_TIMEOUT_SECONDS = 1800

STREAM_INITIALISATION_ALLOWANCE_SECONDS = 30
SHUTDOWN_ALLOWANCE_SECONDS = 60


def run_stage(module_name, env=None):
    """Run a pipeline stage in a separate Python process."""

    print("=" * 80, flush=True)
    print(f"Running stage: {module_name}", flush=True)
    print("=" * 80, flush=True)

    result = subprocess.run(
        [sys.executable, "-m", module_name],
        cwd=str(PROJECT_ROOT),
        env=env,
    )

    if result.returncode != 0:
        raise RuntimeError(
            f"Stage failed: {module_name} "
            f"with exit code {result.returncode}"
        )

    print(f"Completed stage: {module_name}", flush=True)


def update_pipeline_metadata(run_timestamp, duration):
    """Safely update execution metadata without changing DQ stage."""

    config = load_pipeline_config()
    report_path = resolve_path(config["output"]["dq_report_path"])

    if not report_path.exists():
        print(
            "No DQ report found; metadata update skipped.",
            flush=True,
        )
        return

    with report_path.open("r", encoding="utf-8") as handle:
        report = json.load(handle)

    if not isinstance(report, dict):
        raise ValueError("DQ report must contain a JSON object.")

    report["run_timestamp"] = run_timestamp
    report["execution_duration_seconds"] = int(duration)

    temporary_path = report_path.with_suffix(
        report_path.suffix + ".tmp"
    )

    with temporary_path.open("w", encoding="utf-8") as handle:
        json.dump(report, handle, indent=4, default=str)
        handle.write("\n")

    temporary_path.replace(report_path)

    print(
        f"Updated execution metadata in DQ report: {report_path}",
        flush=True,
    )


def main():
    """Execute the pipeline according to its configuration."""

    pipeline_started = time.monotonic()
    pipeline_timestamp = datetime.now(timezone.utc).isoformat()

    config = load_pipeline_config()

    pipeline_config = config.get("pipeline", {})
    streaming_config = config.get("streaming", {})

    mode = str(pipeline_config.get("mode", "batch")).lower()
    streaming_enabled = streaming_config.get("enabled", False)

    if mode not in {"batch", "full"}:
        raise ValueError(
            f"Unsupported pipeline mode: {mode}. "
            "Expected 'batch' or 'full'."
        )

    if not isinstance(streaming_enabled, bool):
        raise ValueError(
            "streaming.enabled must be a boolean value."
        )

    if mode == "batch" and streaming_enabled:
        print(
            "Batch mode selected. Streaming will not execute.",
            flush=True,
        )

    execution_timeout = int(
        os.environ.get(
            "PIPELINE_TIMEOUT_SECONDS",
            DEFAULT_EXECUTION_TIMEOUT_SECONDS,
        )
    )

    if execution_timeout <= 0:
        raise ValueError(
            "PIPELINE_TIMEOUT_SECONDS must be a positive integer."
        )

    print("=" * 80, flush=True)
    print("Nedbank Data Engineering Pipeline", flush=True)
    print(f"Execution mode: {mode}", flush=True)
    print(f"Execution budget: {execution_timeout} seconds", flush=True)
    print("=" * 80, flush=True)

    batch_stages = [
        "pipeline.ingest",
        "pipeline.transform",
        "pipeline.provision",
    ]

    for stage in batch_stages:
        run_stage(stage)

    if mode == "full" and streaming_enabled:
        elapsed = time.monotonic() - pipeline_started

        remaining = (
            execution_timeout
            - elapsed
            - STREAM_INITIALISATION_ALLOWANCE_SECONDS
            - SHUTDOWN_ALLOWANCE_SECONDS
        )

        if remaining <= 0:
            raise RuntimeError(
                "Insufficient execution time remaining "
                "to start the streaming stage safely."
            )

        stream_runtime = int(remaining)

        stage_env = os.environ.copy()
        stage_env["STREAM_MAX_RUNTIME_SECONDS"] = str(
            stream_runtime
        )

        print(
            f"Stage 3 polling budget: {stream_runtime} seconds",
            flush=True,
        )

        run_stage("pipeline.stream_ingest", env=stage_env)

    elif mode == "full":
        print(
            "Full mode selected, but streaming is disabled.",
            flush=True,
        )

    pipeline_duration = int(
        time.monotonic() - pipeline_started
    )

    update_pipeline_metadata(
        pipeline_timestamp,
        pipeline_duration,
    )

    print("=" * 80, flush=True)
    print("Pipeline completed successfully.", flush=True)
    print(
        f"Total execution time: {pipeline_duration} seconds",
        flush=True,
    )
    print("=" * 80, flush=True)


if __name__ == "__main__":
    main()
