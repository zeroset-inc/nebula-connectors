import json
from pathlib import Path
import subprocess
import tempfile
import unittest


EXAMPLES = Path(__file__).parent
REPLAY = ["go", "run", "./cmd/nebula-dev"]


class ReplayTests(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.fixture = Path(directory.name) / "fixture.json"
        self.github = json.loads((EXAMPLES / "github.json").read_text())

    def replay(self):
        self.fixture.write_text(json.dumps(self.github))
        return subprocess.run([*REPLAY, self.fixture], text=True, capture_output=True)

    def test_issue_and_one_off_time_filter(self):
        result = json.loads(self.replay().stdout)
        self.assertEqual(result["state"], "sealed")
        issue = result["events"][1]
        self.assertEqual(issue["type"], "upsert")
        for part in ("Fix login", "Users see a 500."):
            self.assertIn(part, issue["content"]["text"])
        self.assertEqual(result["events"][-1]["cursor"], result["checkpoint"])
        self.github["recurring"] = False
        self.github["scope"]["modified"] = {"from_ms": 10, "to_ms": 20}
        self.assertEqual(json.loads(self.replay().stdout)["events"][0]["outcome"], "skipped")

    def test_wrong_arguments_and_unused_steps(self):
        self.github["steps"][1]["arguments"]["page"] = "2"
        self.assertIn("step 2", self.replay().stderr)
        self.github["steps"][1]["arguments"]["page"] = "1"
        self.github["steps"].append(self.github["steps"][0])
        self.assertIn("unused step 3", self.replay().stderr)

    def test_changes_resume_only_on_same_connection(self):
        full = subprocess.check_output([*REPLAY, EXAMPLES / "dropbox.json"])
        self.fixture.write_bytes(full)
        resume = ["--incremental", self.fixture]
        result = json.loads(subprocess.check_output([*REPLAY, EXAMPLES / "changes.json", *resume]))
        self.assertNotEqual(result["checkpoint"], json.loads(full)["checkpoint"])
        self.assertEqual([e["type"] for e in result["events"]], ["checkpoint"])
        mismatch = subprocess.run([*REPLAY, EXAMPLES / "github.json", *resume], capture_output=True)
        self.assertNotEqual(mismatch.returncode, 0)
        self.assertIn(b"same connection", mismatch.stderr)
