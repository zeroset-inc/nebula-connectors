import hashlib
import json
import subprocess
import tempfile
import unittest
from unittest.mock import patch
from urllib.parse import urlsplit

import live

GUID = "11111111-1111-4111-8111-111111111111"
GRAPH = {"me.get": {"id": GUID}}
CASES = {
    "box": ("123", "0", {"users.me": {"id": "123"}, "folders.items": {"entries": []}}),
    "confluence": ("ada", GUID + "~123", {"me.get": {"account_id": "ada"}, "pages.list": {"results": []}}),
    "dropbox": ("dbid:A", "id:F1", {"users.get_current_account": {"account_id": "dbid:A"},
                                   "files.list_folder": {"entries": [], "cursor": "c1", "has_more": False}}),
    "github": ("123", "acme/web", {"user.get": {"id": 123}, "issues.list": []}),
    "gmail": ("123", "INBOX", {"users.getProfile": {"emailAddress": "ada@example.com", "historyId": "123"},
                               "users.messages.list": {"messages": []}}),
    "google_drive": ("123", "folder", {"about.get": {"user": {"permissionId": "123"}},
                                       "files.list": {"files": [], "incompleteSearch": False}}),
    "jira": ("ada", GUID + "~WEB", {"me.get": {"account_id": "ada"}, "issues.search": {"issues": []}}),
    "notion": (GUID, GUID, {"users.me": {"object": "user"}, "pages.get": {"archived": True}}),
    "onedrive": (GUID, "folder", {**GRAPH, "items.children": {"value": []}}),
    "outlook": (GUID, "inbox", {**GRAPH, "messages.list": {"value": []}}),
    "sharepoint": (GUID, "drive", {**GRAPH, "drives.root.children": {"value": []}}),
    "slack": ("T123", "C123", {"auth.test": {"ok": True, "team_id": "T123"},
                               "conversations.history": {"ok": True, "messages": []}}),
    "teams": (GUID, GUID + "~19:abc@thread.tacv2", {**GRAPH, "messages.list": {"value": []}}),
}


class LiveTests(unittest.TestCase):
    def test_inventories_through_real_adapters(self):
        catalogs = {json.loads(path.read_text())["provider"] for path in live.POLICIES.glob("*-v1.json")}
        self.assertEqual(catalogs, set(CASES))
        for provider, (authority, container, replies) in CASES.items():
            def respond(request, op, limit):
                self.assertIn(urlsplit(request.full_url).hostname, live.HOSTS[provider])
                self.assertEqual(request.get_header("Authorization"), "Bearer test-only")
                return json.dumps(replies[op["id"]]).encode()

            with self.subTest(provider=provider), patch("live.download", respond):
                scenario = {"provider": provider, "authority": authority,
                            "scope": {"containers": [container]}, "steps": []}
                result = live.run(scenario, "test-only")
                self.assertEqual(result["state"], "sealed")
                self.assertEqual({step["operation"] for step in scenario["steps"]}, set(replies))
                self.assertNotIn("test-only", json.dumps([scenario, result]))
                with tempfile.NamedTemporaryFile(mode="w") as fixture:
                    json.dump(scenario, fixture)
                    fixture.flush()
                    replay = subprocess.check_output([
                        "cargo", "run", "--locked", "-q", "-p", "nebula-connectors",
                        "--example", "replay", "--", fixture.name,
                    ])
                self.assertEqual(json.loads(replay)["checkpoint"], result["checkpoint"])

    def test_escaped_text_at_download_limit(self):
        authority, folder, replies = CASES["dropbox"]
        scenario = {"provider": "dropbox", "authority": authority,
                    "scope": {"containers": [folder]}, "steps": []}

        def respond(request, op, limit):
            if op["id"] == "files.download":
                return b'"' * limit
            body = dict(replies[op["id"]])
            if op["id"] == "files.list_folder":
                body["entries"] = [{".tag": "file", "id": "id:A1", "name": "a.txt",
                                    "size": 196608, "is_downloadable": True, "content_hash": "a" * 64,
                                    "server_modified": "2026-10-27T18:46:00Z",
                                    "client_modified": "2026-10-27T18:40:00Z", "rev": "a1c10ce0dd78"}]
            return json.dumps(body).encode()

        with patch("live.download", respond):
            result = live.run(scenario, "test-only")
        self.assertEqual(result["events"][1]["content"]["text"], '"' * 196608)

    @patch("live.download", return_value=b"hello")
    def test_file_and_text(self, download):
        ops = live.catalog("onedrive")
        request = {"arguments": {"file": "F1"}, "max_response_bytes": 8}
        self.assertEqual(live.fetch("onedrive", "test", ops["items.content"], request), "hello")
        receipt = live.fetch("onedrive", "test", ops["items.original"], request)
        self.assertEqual(receipt, {"byte_length": 5, "sha256": hashlib.sha256(b"hello").hexdigest()})
        self.assertEqual(download.call_args.args[-1], 8)
        request["max_response_bytes"] = 4
        for name in ("items.original", "items.content"):
            self.assertEqual(live.fetch("onedrive", "test", ops[name], request)["code"], "response_limit")
        download.return_value = b"\xff"
        self.assertEqual(live.fetch("onedrive", "test", ops["items.content"], request)["code"], "invalid_response")

    @patch("live.download")
    def test_rejects_invalid_arguments_and_hosts_before_io(self, download):
        op = live.catalog("github")["user.get"]
        with self.assertRaises(ValueError):
            live.fetch("github", "test", op, {"arguments": {"extra": "x"}})
        with self.assertRaises(ValueError):
            live.fetch("github", "test", dict(op, host="example.com"), {"arguments": {}})
        download.assert_not_called()
