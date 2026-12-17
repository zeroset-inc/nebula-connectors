import json
from pathlib import Path
import unittest
from unittest.mock import patch

from capture_github import capture

EXAMPLE = Path(__file__).with_name("github.json")


class CaptureTests(unittest.TestCase):
    @patch("capture_github.get")
    def test_example_matches_capture(self, get):
        example = json.loads(EXAMPLE.read_text())
        get.side_effect = [step["reply"] for step in example["steps"]]
        self.assertEqual(capture("acme/web"), example)

    @patch("capture_github.get")
    def test_comments_and_pagination(self, get):
        issue = {"number": 1, "comments": 1}
        get.side_effect = [{"id": 1}, [issue] + [{"comments": 0}] * 3, [{"body": "hi"}], []]
        steps = capture("acme/web")["steps"]
        self.assertEqual([step["operation"] for step in steps],
                         ["user.get", "issues.list", "issues.comments", "issues.list"])
        self.assertEqual(get.call_args_list[2].args[0], "/repos/acme/web/issues/1/comments?per_page=20")
        self.assertEqual(steps[-1]["arguments"]["page"], "2")

    @patch("capture_github.get")
    def test_never_seal_truncated_inventory(self, get):
        get.side_effect = [{"id": 1}] + [[{"comments": 0}] * 4] * 5
        with self.assertRaisesRegex(ValueError, "fewer than 20"):
            capture("acme/web")
