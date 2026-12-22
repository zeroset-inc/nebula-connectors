import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import threading
import unittest
from unittest.mock import patch

import live
from live import HARNESS as REPLAY
from test_live import provider

EXAMPLE = Path(__file__).with_name("external.py")
FIXTURE = EXAMPLE.with_name("github.json")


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

    def test_interrupted_run_cleans_up_run_file(self):
        scenario = json.loads(FIXTURE.read_text())
        scenario["steps"] = []
        reached, released = threading.Event(), threading.Event()
        self.addCleanup(released.set)

        def interrupt(child, input=None):
            child.stdin.write(input)
            child.stdin.flush()
            if not reached.wait(120):
                raise TimeoutError("the connector never reached the provider")
            raise KeyboardInterrupt

        def hold(body):
            reached.set()
            released.wait(30)
            return 200, {}, b'{"id": 123}'

        with tempfile.TemporaryDirectory() as directory:
            with (patch("tempfile.tempdir", directory), patch.dict(os.environ, {"TMPDIR": directory}),
                  patch.object(subprocess.Popen, "communicate", interrupt), provider("github", {"user.get": hold})):
                with self.assertRaises(KeyboardInterrupt):
                    live.run(scenario, "test-only", [sys.executable, str(EXAMPLE)])
            self.assertEqual(list(Path(directory).iterdir()), [])

    def test_external_live_capture_matches_its_fixture(self):
        fixture = json.loads(FIXTURE.read_text())
        scenario = dict(fixture, steps=[])
        with provider("github", {step["operation"]: step["reply"] for step in fixture["steps"]}):
            result = live.run(scenario, "test-only", [sys.executable, str(EXAMPLE)])
        self.assertEqual(result["capture"], dict(fixture, recurring=True))
