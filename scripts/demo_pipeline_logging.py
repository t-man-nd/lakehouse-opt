"""Replay recorded step results through the real logging runner, without Spark.

This demonstrates the logs only: no source data is read or Delta table updated.
All events and snapshots are explicitly marked REPLAY_DEMO. For actual ETL,
run lakehouse_pipeline.py in a configured Spark/Delta environment instead.

    .venv/Scripts/python.exe scripts/demo_pipeline_logging.py
    .venv/Scripts/python.exe scripts/demo_pipeline_logging.py --fail-step silver
"""

from __future__ import annotations

import argparse
import copy
import json
import sys
import time
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

import lakehouse_pipeline as pipeline
from src.config import get_paths


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--recording", type=Path, default=ROOT / "docs/pipeline_run_tlc_dev.json")
    parser.add_argument("--output-dir", type=Path, default=ROOT / "artifacts/logging-replay-demo")
    parser.add_argument("--fail-step", choices=pipeline.TLC_STEPS)
    args = parser.parse_args()
    recording = json.loads(args.recording.read_text(encoding="utf-8"))
    saved = {entry["step"]: entry["result"] for entry in recording["steps"] if entry.get("result") is not None}
    if args.fail_step and args.fail_step not in saved:
        parser.error(f"the recording has no result for {args.fail_step}")
    paths = get_paths(root=args.output_dir, lake=args.output_dir / "data/lakehouse")
    original_event = pipeline.PipelineLogger.event
    original_snapshot = pipeline.save_snapshot

    def demo_event(logger, event, message, level="INFO", **details):
        original_event(logger, event, f"[REPLAY DEMO] {message}", level, mode="REPLAY_DEMO", **details)

    def demo_snapshot(path, run):
        run["mode"] = "REPLAY_DEMO"
        run["recording"] = str(args.recording.resolve())
        original_snapshot(path, run)

    def replay(name):
        def action():
            print(f"Replaying the saved {name} result; no ETL work is performed")
            time.sleep(0.15)
            if name == args.fail_step:
                raise RuntimeError(f"DEMO ONLY: simulated failure in {name}")
            result = copy.deepcopy(saved[name])
            result["replay_demo"] = True
            return result
        return action

    session = SimpleNamespace(version="REPLAY_DEMO_NO_SPARK", stop=lambda: None)
    fake_spark_module = SimpleNamespace(create_spark=lambda *a, **kw: session)
    steps = {name: replay(name) for name in saved}
    print("REPLAY DEMO: saved results only; no Spark session or data processing.\n", flush=True)
    with patch.dict(sys.modules, {"src.spark_session": fake_spark_module}), \
            patch.object(pipeline, "get_paths", return_value=paths), \
            patch.object(pipeline, "build_tlc_steps", return_value=steps), \
            patch.object(pipeline.PipelineLogger, "event", demo_event), \
            patch.object(pipeline, "save_snapshot", demo_snapshot):
        return pipeline.main(["--steps", *saved, "--months", *recording["months"], "--heartbeat-seconds", "0.1"])


if __name__ == "__main__":
    sys.exit(main())
