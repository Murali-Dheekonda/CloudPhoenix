import json
from collections import Counter
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from pydantic import ValidationError

from src.custom_service import PipelineConfig, generate_workload, run_custom
from src.validator import validate_record


class TestCustomPipeline(unittest.TestCase):
    def run_isolated(self, config):
        with TemporaryDirectory() as directory:
            report_path = Path(directory) / "report.json"
            with patch("src.custom_service.REPORT_FILE", report_path):
                report = run_custom(config)
            self.assertEqual(json.loads(report_path.read_text()), report)
        self.assertEqual(report["status"], "HEALTHY")
        self.assertTrue(all(report["integrity_checks"].values()))
        return report

    def test_configurable_recovery(self):
        result = self.run_isolated(PipelineConfig())
        metrics = result["metrics"]
        self.assertEqual(metrics["total_records"], 100)
        self.assertEqual(metrics["delivered_records"], 85)
        self.assertEqual(metrics["rejected_records"], 15)
        self.assertEqual(metrics["recovered_records"], 4)
        self.assertEqual(metrics["recovered_messages"], 2)
        self.assertEqual(metrics["failed_attempts"], 4)
        self.assertEqual(metrics["dlq_transfers"], 1)
        self.assertGreater(metrics["duplicate_writes_prevented"], 0)
        self.assertGreater(metrics["records_per_second"], 0)
        self.assertEqual(result["failure_breakdown"], {"DUPLICATE_EVENT": 5, "INVALID_AMOUNT": 10})
        self.assertEqual(len(result["rejected_events"]), 15)

    def test_no_injected_failures(self):
        result = self.run_isolated(PipelineConfig(duplicate_percent=0, invalid_percent=0, failure_percent=0))
        metrics = result["metrics"]
        self.assertEqual(metrics["delivered_records"], 100)
        for name in ("rejected_records", "recovered_messages", "recovered_records", "failed_attempts", "dlq_transfers"):
            self.assertEqual(metrics[name], 0)
        self.assertEqual(result["failure_breakdown"], {})

    def test_single_delayed_record(self):
        result = self.run_isolated(PipelineConfig(duplicate_percent=0, invalid_percent=0, failure_percent=1))
        metrics = result["metrics"]
        self.assertEqual(metrics["recovered_messages"], 1)
        self.assertEqual(metrics["recovered_records"], 1)
        self.assertEqual(metrics["failed_attempts"], 1)
        self.assertEqual(metrics["dlq_transfers"], 0)

    def test_maximum_rates(self):
        result = self.run_isolated(PipelineConfig(duplicate_percent=30, invalid_percent=30, failure_percent=30))
        metrics = result["metrics"]
        self.assertEqual(metrics["delivered_records"], 40)
        self.assertEqual(metrics["rejected_records"], 60)
        self.assertEqual(metrics["recovered_records"], 12)
        self.assertEqual(result["failure_breakdown"], {"DUPLICATE_EVENT": 30, "INVALID_AMOUNT": 30})

    def test_large_workload_generation(self):
        config = PipelineConfig(records=10000, duplicate_percent=30, invalid_percent=30, failure_percent=30)
        workload = generate_workload(config)
        counts = Counter()
        for batch in ("probe", "main", "retry", "dlq"):
            seen = set()
            for row in workload[batch]:
                _, error = validate_record(json.dumps(row), seen)
                counts[error or "valid"] += 1
        self.assertEqual(counts, {"valid": 4000, "DUPLICATE_EVENT": 3000, "INVALID_AMOUNT": 3000})
        self.assertEqual(len(workload["retry"]) + len(workload["dlq"]), 1200)

    def test_reject_invalid_configuration(self):
        for value in ({"records": 99}, {"records": 10001}, {"records": 100.5},
                      {"records": "100"}, {"duplicate_percent": 31}, {"invalid_percent": -1},
                      {"failure_percent": 31}, {"extra": True}):
            with self.subTest(value=value), self.assertRaises(ValidationError):
                PipelineConfig(**value)


if __name__ == "__main__":
    unittest.main()
