#!/usr/bin/env python3
"""E1 — Run the whole lakehouse with one command.

Real data (default):
    python scripts/download_sources.py            # once: 6 months + reference files
    python lakehouse_pipeline.py                   # reference -> bronze -> profile -> silver
                                                   # -> cdc -> evolution -> time travel -> gold
    python lakehouse_pipeline.py --with-benchmark  # + D2 performance lab

Synthetic fixture (B1-v1.0 contract, exact 3,060 / 2,880 / 180 reconciliation):
    python lakehouse_pipeline.py --source fixture

Useful flags:
    --steps silver gold      run only some steps (each step is idempotent)
    --rebuild                drop Silver/Gold state first (Bronze is never dropped)
    --dev-sample 1           deterministic 1% sample, written to data/lakehouse-dev

Every run writes docs/pipeline_run.json (step results, timings, counts) and
docs/RESULTS.md (the numbers the report quotes).
Live logs and an independent run report are kept in logs/<run_id>/.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import threading
import time
import traceback
from contextlib import contextmanager, redirect_stderr, redirect_stdout
from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional
from uuid import uuid4

from src.config import DEFAULT_MONTHS, LakehousePaths, get_paths

TLC_STEPS = ["reference", "bronze", "profile", "silver", "cdc", "evolution", "time_travel", "gold", "benchmark"]
STEP_DESCRIPTIONS = {
    "reference": "Load taxi zones and CBD reference files; write Bronze lookups and Silver dim_zone",
    "bronze": "Read monthly source files; add metadata; append new batches to Bronze (skip existing batches)",
    "profile": "Profile Bronze values, duplicate keys and DQ rules; write docs/profile reports",
    "silver": "Validate Bronze batches; separate rejects; deduplicate and MERGE accepted rows into Silver",
    "cdc": "Apply the correction feed with MERGE; verify inserted/updated counts and row conservation",
    "evolution": "Inspect Delta schema history; verify new columns and NULL values in older rows",
    "time_travel": "Query old Delta versions; export history; demonstrate VACUUM on a scratch copy",
    "gold": "Aggregate Silver into Gold tables; compare results with manual SQL and external data",
    "benchmark": "Compare query timings, files scanned and results across storage layouts",
    "fixture_bronze": "Read the three synthetic JSON batches; rebuild fixture Bronze with ingest metadata",
    "fixture_silver": "Clean fixture Bronze; write accepted and rejected Silver rows; verify counts",
}


def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds")


def json_default(value: Any) -> Any:
    if isinstance(value, Decimal):
        return float(value)
    if hasattr(value, "asDict"):
        return value.asDict(recursive=True)
    if hasattr(value, "isoformat"):
        return value.isoformat()
    return str(value)


class PipelineLogger:
    """Flush each event to the terminal, a readable log and structured JSONL.

    Python prints from the existing stages are captured too. JVM/native Spark
    output still uses its own logging configuration and is not redirected here.
    """

    def __init__(self, directory: Path, run_id: str):
        directory.mkdir(parents=True, exist_ok=False)
        self.run_id = run_id
        self.step = "pipeline"
        self.console = sys.stdout
        self.lock = threading.Lock()
        self.text_file = (directory / "pipeline.log").open("w", encoding="utf-8")
        self.events_file = (directory / "events.jsonl").open("w", encoding="utf-8")

    def event(self, event: str, message: str, level: str = "INFO", **details: Any) -> None:
        record = {"timestamp": utc_now(), "level": level, "run_id": self.run_id,
                  "step": self.step, "event": event, "message": message, **details}
        readable_details = {key: value for key, value in details.items() if key != "traceback"}
        extra = " | " + json.dumps(readable_details, ensure_ascii=False, default=json_default) if readable_details else ""
        line = f"{record['timestamp']} | {level:7} | {self.run_id} | {self.step} | {event} | {message}{extra}\n"
        if details.get("traceback"):
            line += str(details["traceback"]).rstrip() + "\n"
        with self.lock:
            self.text_file.write(line)
            self.text_file.flush()
            self.events_file.write(json.dumps(record, ensure_ascii=False, default=json_default) + "\n")
            self.events_file.flush()
            self.console.write(line)
            self.console.flush()

    @contextmanager
    def capture(self):
        stdout, stderr = StageOutput(self), StageOutput(self, "WARNING")
        with redirect_stdout(stdout), redirect_stderr(stderr):
            try:
                yield
            finally:
                stdout.flush()
                stderr.flush()

    @contextmanager
    def heartbeat(self, interval: float):
        stopped = threading.Event()
        started = time.perf_counter()

        def report():
            while not stopped.wait(interval):
                self.event("STEP_RUNNING", "Step is still running", seconds=round(time.perf_counter() - started, 1))

        worker = threading.Thread(target=report, daemon=True)
        worker.start()
        try:
            yield
        finally:
            stopped.set()
            worker.join()

    def close(self) -> None:
        self.text_file.close()
        self.events_file.close()


class StageOutput:
    """Turn each complete Python stdout/stderr line into a contextual log event."""

    def __init__(self, logger: PipelineLogger, level: str = "INFO"):
        self.logger, self.level, self.pending = logger, level, ""

    def write(self, text: str) -> int:
        self.pending += text
        while "\n" in self.pending:
            line, self.pending = self.pending.split("\n", 1)
            if line.strip():
                self.logger.event("STAGE_OUTPUT", line.rstrip(), self.level)
        return len(text)

    def flush(self) -> None:
        if self.pending.strip():
            self.logger.event("STAGE_OUTPUT", self.pending, self.level)
        self.pending = ""


def save_snapshot(path: Path, run: Dict[str, Any]) -> None:
    """Replace the snapshot atomically, including while a step is running."""
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_name(path.name + ".tmp")
    temporary.write_text(json.dumps(run, indent=2, ensure_ascii=False, default=json_default) + "\n", encoding="utf-8")
    temporary.replace(path)


def log_result(logger: PipelineLogger, result: Dict[str, Any]) -> None:
    # Keep row samples and large analytical arrays in run.json, not the console.
    summary = {key: value for key, value in result.items()
               if isinstance(value, (str, int, float, bool)) or value is None}
    for key in ("totals", "merge_metrics", "planned", "checks", "conservation", "reject_reason_counts",
                "table_versions", "rows_per_batch", "processed_this_run", "skipped", "harmonized"):
        if key in result:
            summary[key] = result[key]
    logger.event("STEP_RESULT", "Processing results", metrics=summary)
    for batch in result.get("ingested", []) + result.get("batches", []):
        logger.event("BATCH_RESULT", "Batch metrics (the Silver batches list includes historical batches)", batch=batch)
    if result.get("already_applied"):
        logger.event("WORK_SKIPPED", "Feed was already applied; no new changes")
    if result.get("cbd_reference_available") is False:
        logger.event("DQ_WARNING", "CBD reference data is unavailable", "WARNING")
    for key in ("verification", "external_reconciliation"):
        check = result.get(key, {})
        if check:
            logger.event("VALIDATION_RESULT", key, "WARNING" if check.get("status") == "SKIPPED" else "INFO",
                         **{k: v for k, v in check.items() if k in ("status", "reason", "all_match", "totals")})


def build_tlc_steps(spark, paths: LakehousePaths, args: argparse.Namespace) -> Dict[str, Callable[[], Dict[str, Any]]]:
    import optimization_benchmark
    from src import gold, reference_data, time_travel, tlc_bronze, tlc_profile, tlc_silver

    return {
        "reference": lambda: reference_data.run(spark, paths),
        "bronze": lambda: tlc_bronze.run(spark, args.months, overwrite=False, paths=paths,
                                         dev_sample_pct=args.dev_sample),
        "profile": lambda: tlc_profile.run(spark, paths),
        "silver": lambda: tlc_silver.build(spark, paths, rebuild=args.rebuild),
        "cdc": lambda: tlc_silver.apply_cdc(spark, paths),
        "evolution": lambda: tlc_silver.apply_evolution(spark, paths),
        "time_travel": lambda: time_travel.run(spark, paths),
        "gold": lambda: gold.run(spark, paths, args.months),
        "benchmark": lambda: optimization_benchmark.run(spark, paths, rounds=args.bench_rounds,
                                                        target_file_mb=args.target_file_mb),
    }


def build_fixture_steps(spark, paths: LakehousePaths) -> Dict[str, Callable[[], Dict[str, Any]]]:
    """Give fixture Bronze and Silver the same per-step logging as the TLC lane."""
    from src.bronze import run_bronze
    from src.silver import build as build_b1_silver

    lake = paths.lake
    raw_dir = paths.root / "data" / "raw"
    manifest = paths.docs_dir / "error_manifest.json"   # B1-v1.0 contract (team file)
    bronze = str(lake / "bronze" / "fixture_trips")

    def bronze_step():
        import shutil
        for name in ("batch_01.json", "batch_02.json", "batch_03.json"):
            if not (raw_dir / name).exists():
                raise FileNotFoundError(f"{raw_dir / name} missing; run `python -m src.generator --output-dir data/raw`")
        if Path(bronze).exists():
            shutil.rmtree(bronze)  # Existing fixture behavior: repeat the exact 3,060 check.
        return run_bronze(spark, str(raw_dir), bronze)

    return {
        "fixture_bronze": bronze_step,
        "fixture_silver": lambda: build_b1_silver(
            spark, bronze, str(lake / "silver" / "fixture_trips"), str(lake / "silver" / "fixture_trips_rejected"),
            manifest_path=str(manifest) if manifest.exists() else None),
    }


def run_fixture(spark, paths: LakehousePaths) -> Dict[str, Any]:
    return {name.removeprefix("fixture_"): action() for name, action in build_fixture_steps(spark, paths).items()}


def render_results(run: Dict[str, Any], paths: LakehousePaths) -> str:
    steps = {s["step"]: s for s in run["steps"]}
    lines = ["# Pipeline results (auto-generated)", "",
             f"Run started {run['started_at']} · status **{run['status']}** · source `{run['source']}` · "
             f"months {', '.join(run['months'])}", "",
             f"Mode: **{run.get('mode', 'EXECUTION')}**", "",
             f"Run ID: `{run.get('run_id', '')}` · logs: `{run.get('log_dir', '')}`", "",
             "| Step | Status | Seconds | Key result |", "|---|---|---:|---|"]
    key_fields = {
        "fixture_bronze": ("bronze_count",),
        "fixture_silver": ("silver_count", "rejected_count"),
        "reference": ("zones", "cbd_zones"), "bronze": ("bronze_count", "bronze_version"),
        "profile": ("keys_seen_in_more_than_one_file",), "silver": ("silver_count", "rejected_count", "conservation_ok"),
        "cdc": ("checks_ok",), "evolution": ("status",), "time_travel": ("silver_versions", "merge_commits"),
        "gold": ("gold_trips", "zone_hourly_rows"), "benchmark": ("rows",),
    }
    for step in run["steps"]:
        res = step.get("result") or {}
        key = ", ".join(f"{k}={res.get(k)}" for k in key_fields.get(step["step"], ()) if k in res)
        detail = key or step.get("error", step.get("reason", ""))
        lines.append(f"| {step['step']} | {step['status']} | {step['seconds']} | {detail[:160]} |")

    if run.get("error"):
        lines += ["", f"Failure phase: `{run.get('failed_phase')}`", "", "```text", run["error"], "```"]

    silver = steps.get("silver", {}).get("result")
    if silver:
        lines += ["", "## Silver reconciliation", "",
                  f"Bronze {silver['bronze_count']:,} = rejected {silver['totals']['rejected_rows']:,} + inserted "
                  f"{silver['totals']['expected_inserts']:,} + updated {silver['totals']['expected_updates']:,} + "
                  f"no-op {silver['totals']['expected_noop']:,}", "",
                  "| Batch | Bronze rows | Rejected | Inserted | Updated | No-op | Silver version |",
                  "|---|---:|---:|---:|---:|---:|---:|"]
        for b in silver["batches"]:
            lines.append(f"| {b['batch_id']} | {b['bronze_rows']:,} | {b['rejected_rows']:,} | {b['expected_inserts']:,} | "
                         f"{b['expected_updates']:,} | {b['expected_noop']:,} | {b['silver_version']} |")
        lines += ["", "Reject reasons: " + ", ".join(f"{k} {v:,}" for k, v in silver["reject_reason_counts"].items())]
    cdc = steps.get("cdc", {}).get("result")
    if cdc and "merge_metrics" in cdc:
        lines += ["", "## CDC MERGE (C1)", "",
                  f"Silver v{cdc['silver_version_before']} -> v{cdc['silver_version_after']}: planned {cdc['planned']}, "
                  f"Delta metrics {cdc['merge_metrics']}, rows {cdc['count_before']:,} -> {cdc['count_after']:,}. "
                  f"Checks: {cdc['checks']}"]
    gold = steps.get("gold", {}).get("result")
    if gold:
        lines += ["", "## CBD flows, 2025 vs 2024 (trips per calendar day)", "",
                  "| Month | Flow | 2024/day | 2025/day | YoY % | vs non-CBD (pp) |", "|---:|---|---:|---:|---:|---:|"]
        for r in gold.get("cbd_yoy", []):
            lines.append(f"| {r['month_of_year']} | {r['cbd_flow']} | {r['trips_per_day_prev']} | {r['trips_per_day']} | "
                         f"{r['yoy_trips_per_day_pct']} | {r['relative_to_non_cbd_pp']} |")
        lines += ["", f"Gold vs manual SQL on Silver: all_match = {gold['verification']['all_match']}. "
                  f"External reconciliation: {gold['external_reconciliation'].get('status')}."]
    lines += ["", "Evidence files: docs/evidence/, docs/profile/, docs/benchmark/."]
    return "\n".join(lines) + "\n"


def main(argv: Optional[List[str]] = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--source", choices=["tlc", "fixture"], default="tlc")
    parser.add_argument("--months", nargs="+", default=DEFAULT_MONTHS)
    parser.add_argument("--steps", nargs="+", choices=TLC_STEPS, help="subset of steps (default: all except benchmark)")
    parser.add_argument("--with-benchmark", action="store_true")
    parser.add_argument("--bench-rounds", type=int, default=5)
    parser.add_argument("--target-file-mb", type=int, default=32)
    parser.add_argument("--rebuild", action="store_true", help="drop Silver state before building (Bronze is kept)")
    parser.add_argument("--dev-sample", type=float, default=None, help="percent of rows to keep, e.g. 1 for 1%%")
    parser.add_argument("--master", default=None)
    parser.add_argument("--log-dir", type=Path, help="log root (default: <project root>/logs)")
    parser.add_argument("--heartbeat-seconds", type=float, default=30, help="progress interval for long steps (default: 30)")
    args = parser.parse_args(argv)
    if args.heartbeat_seconds <= 0:
        parser.error("--heartbeat-seconds must be greater than zero")

    if args.dev_sample and "LAKEHOUSE_DIR" not in os.environ:
        os.environ["LAKEHOUSE_DIR"] = str(Path(get_paths().root) / "data" / "lakehouse-dev")
    paths = get_paths()

    selected = (["fixture_bronze", "fixture_silver"] if args.source == "fixture" else
                list(args.steps or [s for s in TLC_STEPS if s != "benchmark"]))
    if args.source == "tlc" and args.with_benchmark and "benchmark" not in selected:
        selected.append("benchmark")
    run_id = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S_%fZ") + "_" + uuid4().hex[:8]
    run_dir = (args.log_dir or paths.root / "logs").resolve() / run_id
    logger = PipelineLogger(run_dir, run_id)
    run: Dict[str, Any] = {"run_id": run_id, "started_at": utc_now(),
                           "source": args.source, "months": sorted(args.months), "lake": str(paths.lake),
                           "spark": None, "steps": [], "status": "RUNNING", "selected_steps": selected,
                           "parameters": {**vars(args), "log_dir": str(run_dir.parent)},
                           "log_dir": str(run_dir)}
    spark = None
    exit_code = 0
    run_started = time.perf_counter()
    phase = "spark_init"
    try:
        logger.event("RUN_START", "Pipeline started", source=args.source, months=run["months"],
                     lake=str(paths.lake), steps=selected, parameters=run["parameters"], log_dir=str(run_dir))
        save_snapshot(run_dir / "run.json", run)
        logger.step = phase
        logger.event("SPARK_START", "Initializing Spark and Delta Lake")
        with logger.capture(), logger.heartbeat(args.heartbeat_seconds):
            from src.spark_session import create_spark
            spark = create_spark("lakehouse-pipeline", master=args.master)
        run["spark"] = spark.version
        logger.event("SPARK_READY", "Spark is ready", spark_version=spark.version)
        phase = "step_setup"
        logger.step = phase
        with logger.capture():
            steps = build_fixture_steps(spark, paths) if args.source == "fixture" else build_tlc_steps(spark, paths, args)
        for index, name in enumerate(selected, 1):
            phase = name
            logger.step = name
            started = time.perf_counter()
            entry: Dict[str, Any] = {"step": name, "status": "RUNNING", "started_at": utc_now()}
            run["steps"].append(entry)
            save_snapshot(run_dir / "run.json", run)
            logger.event("STEP_START", STEP_DESCRIPTIONS[name], position=index, total_steps=len(selected))
            try:
                with logger.capture(), logger.heartbeat(args.heartbeat_seconds):
                    entry["result"] = steps[name]()
                entry["status"] = "OK"
                log_result(logger, entry["result"])
            except (Exception, KeyboardInterrupt) as exc:
                entry["status"] = "INTERRUPTED" if isinstance(exc, KeyboardInterrupt) else "FAILED"
                entry["error"] = f"{type(exc).__name__}: {exc}"
                entry["traceback"] = traceback.format_exc()
                logger.event("STEP_FAILED", entry["error"], "ERROR", traceback=entry["traceback"])
                raise
            finally:
                entry["finished_at"] = utc_now()
                entry["seconds"] = round(time.perf_counter() - started, 3)
                save_snapshot(run_dir / "run.json", run)
                logger.event("STEP_END", "Step finished", "INFO" if entry["status"] == "OK" else "ERROR",
                             status=entry["status"], seconds=entry["seconds"])
        run["status"] = "SUCCESS"
    except (Exception, KeyboardInterrupt) as exc:
        interrupted = isinstance(exc, KeyboardInterrupt)
        run["status"] = "INTERRUPTED" if interrupted else "FAILED"
        exit_code = 130 if interrupted else 1
        run["failed_phase"] = phase
        run["error"] = f"{type(exc).__name__}: {exc}"
        run["traceback"] = traceback.format_exc()
        # Ctrl+C also needs an explicit terminal status for the active step.
        if run["steps"] and run["steps"][-1]["status"] == "RUNNING":
            run["steps"][-1].update(status=run["status"], error=run["error"], traceback=run["traceback"])
        logger.event("RUN_FAILED", run["error"], "ERROR", phase=phase, traceback=run["traceback"])
        attempted = {entry["step"] for entry in run["steps"]}
        for name in selected:
            if name not in attempted:
                run["steps"].append({"step": name, "status": "SKIPPED", "seconds": 0,
                                     "reason": f"Pipeline stopped at {phase}"})
                logger.step = name
                logger.event("STEP_SKIPPED", f"Pipeline stopped at {phase}", "WARNING")
    finally:
        logger.step = "spark_shutdown"
        if spark is not None:
            try:
                logger.event("SPARK_STOP", "Stopping Spark")
                with logger.capture(), logger.heartbeat(args.heartbeat_seconds):
                    spark.stop()
                logger.event("SPARK_STOPPED", "Spark stopped")
            except Exception as exc:
                run["shutdown_error"] = f"{type(exc).__name__}: {exc}"
                logger.event("SPARK_STOP_FAILED", run["shutdown_error"], "WARNING", traceback=traceback.format_exc())
        logger.step = "pipeline"
        run["finished_at"] = utc_now()
        run["seconds"] = round(time.perf_counter() - run_started, 3)
        run["exit_code"] = exit_code
        suffix = "" if args.source == "tlc" and not args.dev_sample else f"_{args.source}{'_dev' if args.dev_sample else ''}"
        try:
            save_snapshot(run_dir / "run.json", run)
            save_snapshot(paths.docs_dir / f"pipeline_run{suffix}.json", run)
            report = render_results(run, paths)
            (run_dir / "RESULTS.md").write_text(report, encoding="utf-8")
            (paths.docs_dir / f"RESULTS{suffix}.md").write_text(report, encoding="utf-8")
            logger.event("REPORT_SAVED", "Run reports saved", archive=str(run_dir / "run.json"),
                         latest=str(paths.docs_dir / f"pipeline_run{suffix}.json"))
        except Exception as exc:  # noqa: BLE001
            exit_code = exit_code or 1
            run.update(status="FAILED", exit_code=exit_code, report_error=f"{type(exc).__name__}: {exc}")
            logger.event("REPORT_FAILED", run["report_error"], "ERROR", traceback=traceback.format_exc())
            # The private archive remains useful even when the latest report cannot be written.
            try:
                save_snapshot(run_dir / "run.json", run)
            except OSError:
                pass
        finally:
            logger.event("RUN_END", "Pipeline finished", "INFO" if exit_code == 0 else "ERROR",
                         status=run["status"], seconds=run["seconds"], exit_code=exit_code, log_dir=str(run_dir))
            logger.close()
    return exit_code


if __name__ == "__main__":
    sys.exit(main())
