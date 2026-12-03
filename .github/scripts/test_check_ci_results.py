import json
import os
from pathlib import Path
import subprocess
import sys
import unittest


class RequiredCiResultsTest(unittest.TestCase):
    def test_required_families_must_be_present_and_successful(self):
        helper = Path(__file__).with_name("check_ci_results.py")
        for result in ("success", "failure", "cancelled", "skipped", None):
            with self.subTest(result=result):
                needs = {"sdk": {"result": "success"}}
                if result is not None:
                    needs["bazel"] = {"result": result}
                process = subprocess.run(
                    [sys.executable, str(helper), "bazel", "sdk"],
                    env={**os.environ, "NEEDS": json.dumps(needs)},
                    capture_output=True,
                    text=True,
                )
                self.assertEqual(process.returncode == 0, result == "success")
                if result != "success":
                    self.assertIn("bazel", process.stdout + process.stderr)
