"""Exercise the pipeline runner without requiring a JVM or Delta data.

Only the stage functions and Spark session are substituted. The real runner,
terminal capture, JSONL writer, snapshots and reports execute in these tests.
"""

import io
import json
import tempfile
import time
import unittest
from contextlib import redirect_stdout
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock, patch

import lakehouse_pipeline as pipeline
from src.config import get_paths


class PipelineLoggingTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.paths = get_paths(root=self.root)
        self.spark = SimpleNamespace(version="test-session", stop=Mock())
        self.create_spark = Mock(return_value=self.spark)

    def run_pipeline(self, steps, selected=None, source="tlc"):
        output = io.StringIO()
        module = SimpleNamespace(create_spark=self.create_spark)
        args = ["--source", source, "--heartbeat-seconds", "0.01"]
        if source == "tlc":
            args += ["--steps", *(selected or steps.keys())]
        with patch.object(pipeline, "get_paths", return_value=self.paths), \
                patch.object(pipeline, "build_tlc_steps", return_value=steps), \
                patch.object(pipeline, "build_fixture_steps", return_value=steps), \
                patch.dict("sys.modules", {"src.spark_session": module}), redirect_stdout(output):
            code = pipeline.main(args)
        directories = sorted((self.root / "logs").iterdir())
        directory = directories[-1]
        run = json.loads((directory / "run.json").read_text(encoding="utf-8"))
        events = [json.loads(line) for line in (directory / "events.jsonl").read_text(encoding="utf-8").splitlines()]
        return code, run, events, output.getvalue(), directory

    def test_success_captures_prints_heartbeat_and_live_snapshot(self):
        def stage():
            snapshot = next((self.root / "logs").glob("*/run.json"))
            live = json.loads(snapshot.read_text(encoding="utf-8"))
            self.assertEqual(live["steps"][0]["status"], "RUNNING")
            print("reading batch_01 - đang nạp dữ liệu")
            print("partial message", end="")
            time.sleep(0.04)
            return {"bronze_count": 42, "skipped": ["batch_00"]}

        code, run, events, output, directory = self.run_pipeline({"bronze": stage})
        self.assertEqual((code, run["status"]), (0, "SUCCESS"))
        names = [event["event"] for event in events]
        for name in ("RUN_START", "SPARK_READY", "STEP_START", "STEP_RUNNING", "STEP_RESULT", "STEP_END", "RUN_END"):
            self.assertIn(name, names)
        self.assertIn("reading batch_01", output)
        self.assertIn("partial message", (directory / "pipeline.log").read_text(encoding="utf-8"))
        self.assertIn("đang nạp dữ liệu", (directory / "pipeline.log").read_text(encoding="utf-8"))
        self.assertEqual({e["run_id"] for e in events}, {run["run_id"]})
        self.assertEqual(events[-1]["status"], "SUCCESS")
        self.assertTrue((directory / "RESULTS.md").exists())
        self.spark.stop.assert_called_once()

    def test_step_failure_records_traceback_and_skips_remaining_work(self):
        later = Mock()

        def broken():
            print("loading source before failure")
            raise ValueError("invalid input batch")

        code, run, events, _, _ = self.run_pipeline({"bronze": broken, "silver": later})
        self.assertEqual((code, run["status"], run["failed_phase"]), (1, "FAILED", "bronze"))
        self.assertEqual([s["status"] for s in run["steps"]], ["FAILED", "SKIPPED"])
        self.assertIn("ValueError: invalid input batch", run["steps"][0]["traceback"])
        self.assertTrue(any(e["event"] == "STEP_FAILED" and e["level"] == "ERROR" for e in events))
        later.assert_not_called()
        self.spark.stop.assert_called_once()

    def test_initialization_failure_still_saves_reports(self):
        self.create_spark.side_effect = RuntimeError("Java was not found")
        code, run, events, _, directory = self.run_pipeline({"bronze": Mock()})
        self.assertEqual((code, run["failed_phase"]), (1, "spark_init"))
        self.assertEqual(run["steps"][0]["status"], "SKIPPED")
        self.assertIn("Java was not found", (directory / "RESULTS.md").read_text(encoding="utf-8"))
        self.assertEqual(events[-1]["status"], "FAILED")
        self.spark.stop.assert_not_called()

    def test_fixture_bronze_and_silver_are_logged_as_separate_steps(self):
        stages = {"fixture_bronze": lambda: {"bronze_count": 3060},
                  "fixture_silver": lambda: {"silver_count": 2880, "rejected_count": 180}}
        code, run, events, _, _ = self.run_pipeline(stages, source="fixture")
        self.assertEqual((code, run["status"]), (0, "SUCCESS"))
        self.assertEqual([e["step"] for e in events if e["event"] == "STEP_START"], list(stages))
        self.assertTrue((self.paths.docs_dir / "pipeline_run_fixture.json").exists())

    def test_repeated_runs_preserve_archives_and_update_latest(self):
        first = self.run_pipeline({"reference": lambda: {"zones": 10}})
        second = self.run_pipeline({"reference": lambda: {"zones": 20}})
        self.assertNotEqual(first[1]["run_id"], second[1]["run_id"])
        self.assertEqual(json.loads((first[4] / "run.json").read_text())["steps"][0]["result"]["zones"], 10)
        latest = json.loads((self.root / "docs/pipeline_run.json").read_text())
        self.assertEqual(latest["run_id"], second[1]["run_id"])

    def test_interruption_is_recorded_and_stops_later_steps(self):
        later = Mock()

        def interrupt():
            raise KeyboardInterrupt()

        code, run, _, _, _ = self.run_pipeline({"bronze": interrupt, "silver": later})
        self.assertEqual((code, run["status"]), (130, "INTERRUPTED"))
        self.assertEqual([s["status"] for s in run["steps"]], ["INTERRUPTED", "SKIPPED"])
        later.assert_not_called()

    def test_shutdown_error_does_not_hide_original_failure(self):
        self.spark.stop.side_effect = RuntimeError("JVM exited")
        code, run, events, _, _ = self.run_pipeline({"reference": Mock(side_effect=ValueError("source missing"))})
        self.assertEqual(code, 1)
        self.assertIn("source missing", run["error"])
        self.assertIn("JVM exited", run["shutdown_error"])
        self.assertTrue(any(e["event"] == "SPARK_STOP_FAILED" for e in events))

    def test_report_failure_is_returned_as_failure_and_keeps_private_archive(self):
        self.paths.docs_dir.write_text("a file blocks the docs directory", encoding="utf-8")
        code, run, events, _, _ = self.run_pipeline({"reference": lambda: {"zones": 10}})
        self.assertEqual((code, run["status"], events[-1]["status"]), (1, "FAILED", "FAILED"))
        self.assertIn("report_error", run)


if __name__ == "__main__":
    unittest.main()
