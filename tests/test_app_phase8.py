import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from app import jobs
from app.data import overview
from app import worker


class JobStorageTests(unittest.TestCase):
    def test_job_state_and_event_metrics(self):
        with TemporaryDirectory() as directory, patch.object(jobs, "JOBS", Path(directory)):
            job_id = "a" * 32
            folder = jobs.job_dir(job_id)
            folder.mkdir()
            jobs.write_job(job_id, {"id": job_id, "status": "queued"})
            jobs.update_job(job_id, status="completed")
            self.assertEqual(jobs.read_job(job_id)["status"], "completed")
            events = [{"confidence": 0.5, "track_id": 1}, {"confidence": 1.0, "track_id": 2}]
            (folder / "events.jsonl").write_text(
                "".join(json.dumps(event) + "\n" for event in events), encoding="utf-8"
            )
            result = jobs.event_details(job_id, limit=1)
            self.assertEqual(result["total"], 2)
            self.assertAlmostEqual(result["mean_confidence"], 0.75)
            self.assertEqual(result["events"][0]["track_id"], 2)

    def test_invalid_job_id(self):
        with self.assertRaises(ValueError):
            jobs.job_dir("../other")

    def test_event_breakdowns_cover_all_events_not_only_recent(self):
        with TemporaryDirectory() as directory, patch.object(jobs, "JOBS", Path(directory)):
            job_id = "c" * 32
            folder = jobs.job_dir(job_id)
            folder.mkdir()
            events = [
                {"vehicle_class": "car", "direction": "left_to_right", "confidence": .8},
                {"vehicle_class": "car", "direction": "left_to_right", "confidence": .6},
                {"vehicle_class": "truck", "direction": "right_to_left", "confidence": 1.0},
            ]
            (folder / "events.jsonl").write_text(
                "".join(json.dumps(event) + "\n" for event in events), encoding="utf-8")
            result = jobs.event_details(job_id, limit=1)
            self.assertEqual(result["categories"], {"car": 2, "truck": 1})
            self.assertEqual(result["direction_counts"], {"left_to_right": 2, "right_to_left": 1})
            self.assertEqual(len(result["events"]), 1)
            self.assertAlmostEqual(result["mean_confidence"], .8)

    def test_unknown_period(self):
        with self.assertRaises(ValueError):
            overview("unknown")

    def test_retry_dashboard_skips_completed_steps(self):
        with patch.object(worker, "update_job"), patch.object(worker, "run_spark") as run:
            worker.publish_pipeline("a" * 32, resume_from="dashboard")
        run.assert_called_once_with("spark_jobs.monitoring.publish_dashboard_data")

    def test_manual_mode_remains_optional(self):
        with TemporaryDirectory() as directory, patch.object(jobs, "JOBS", Path(directory)):
            job_id = "b" * 32
            jobs.job_dir(job_id).mkdir()
            jobs.write_job(job_id, {"id": job_id, "status": "queued", "counting_mode": "manual",
                                   "source_file": "source.mp4", "camera": "cam_test"})
            with patch("ingestion.kafka_producer.create_producer") as producer:
                worker.main(job_id)
            result = jobs.read_job(job_id)
            self.assertEqual(result["status"], "needs_configuration")
            producer.return_value.send.assert_not_called()


if __name__ == "__main__":
    unittest.main()
