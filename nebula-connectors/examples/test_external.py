import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

import live

EXAMPLE = Path(__file__).with_name("external.py")
FIXTURE = EXAMPLE.with_name("github.json")
REPLAY = ["cargo", "run", "--locked", "-q", "-p", "nebula-connectors", "--example", "replay", "--"]


@unittest.skipUnless(os.name == "posix", "external launcher requires Unix")
class ExternalTests(unittest.TestCase):
    def test_no_registry_entry_required(self):
        fixture = json.loads(FIXTURE.read_text())
        fixture["provider"] = "unregistered"
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "fixture.json"
            path.write_text(json.dumps(fixture))
            output = subprocess.check_output([*REPLAY, path, "--", sys.executable, EXAMPLE],
                                             env=dict(os.environ, TMPDIR=directory))
            self.assertEqual(list(Path(directory).glob("nebula-*.json")), [])
        result = json.loads(output)
        self.assertEqual(result["connection"]["provider"], "unregistered")
        self.assertEqual(result["events"][1]["content"]["text"], "Fix login")
        self.assertEqual(result["checkpoint"]["value"], {"count": 1})

    def test_exit_status_alone_cannot_pass(self):
        for code, reason in [("pass", "without sealing"), ("sys.exit(4)", "connector exited with")]:
            command = [*REPLAY, FIXTURE, "--", sys.executable, "-c", "import sys; " + code]
            result = subprocess.run(command, capture_output=True, text=True)
            self.assertNotEqual(result.returncode, 0)
            self.assertIn(reason, result.stderr)

    def test_provider_error_cleans_up_run_file(self):
        scenario = json.loads(FIXTURE.read_text())
        scenario["steps"] = []
        with tempfile.TemporaryDirectory() as directory:
            with patch("tempfile.tempdir", directory), patch("live.download", side_effect=OSError):
                with self.assertRaises(OSError):
                    live.run(scenario, "test-only", [sys.executable, str(EXAMPLE)])
            self.assertEqual(list(Path(directory).iterdir()), [])

    def test_external_live_capture(self):
        scenario = json.loads(FIXTURE.read_text())
        replies = [json.dumps(step["reply"]).encode() for step in scenario["steps"]]
        scenario["steps"] = []
        with patch("live.download", side_effect=replies):
            result = live.run(scenario, "test-only", [sys.executable, str(EXAMPLE)])
        self.assertEqual(result["state"], "sealed")
        self.assertEqual(scenario, json.loads(FIXTURE.read_text()))
