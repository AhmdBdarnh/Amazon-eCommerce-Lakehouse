import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "jobs"))

from spark_job_runner import output_tail, spark_command


class SparkJobRunnerTests(unittest.TestCase):
    def test_only_allowlisted_jobs_can_run(self):
        self.assertEqual(
            spark_command("gold_facts.py"),
            [
                "/opt/spark/bin/spark-submit",
                "--master",
                "spark://spark-master:7077",
                "/jobs/gold_facts.py",
            ],
        )
        with self.assertRaises(ValueError):
            spark_command("../../etc/passwd")

    def test_output_is_bounded_and_decoded(self):
        self.assertEqual(output_tail(b"ok"), "ok")
        self.assertEqual(len(output_tail("x" * 20000)), 16000)


if __name__ == "__main__":
    unittest.main()
