import contextlib
import hashlib
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import re
import subprocess
import tempfile
import threading
import unittest
from unittest.mock import patch
from urllib.parse import urlsplit

import live

POLICIES = Path(__file__).resolve().parents[1] / "policies"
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


class Provider(BaseHTTPRequestHandler):
    def do_GET(self):
        body = self.rfile.read(int(self.headers.get("Content-Length") or 0))
        host, path = self.headers["Host"], urlsplit(self.path).path
        self.server.requests.append({"host": host, "authorization": self.headers["Authorization"], "body": body})
        operation = next(op for op, method, op_host, pattern in self.server.routes
                         if method == self.command and op_host == host and pattern.fullmatch(path))
        reply = self.server.replies[operation]
        status, headers, data = reply(body) if callable(reply) else (200, {}, json.dumps(reply).encode())
        self.send_response(status)
        for name, value in headers.items():
            self.send_header(name, value)
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    do_POST = do_GET

    def log_message(self, *args):
        pass


@contextlib.contextmanager
def provider(name, replies):
    """Stand in for every host of a provider's catalog at a loopback address.

    A reply is JSON sent with status 200, or a function of the request body
    that returns the status, headers and body.
    """
    catalog = json.loads((POLICIES / f"{name.replace('_', '-')}-v1.json").read_text())
    server = ThreadingHTTPServer(("127.0.0.1", 0), Provider)
    server.replies, server.requests = replies, []
    server.routes = [(op["id"], op["method"], op["host"],
                      re.compile("/".join("[^/]+" if part.startswith("{") else re.escape(part)
                                          for part in op["path"].split("/"))))
                     for op in catalog["operations"] if op["caller"] == "runner" and op["id"] in replies]
    threading.Thread(target=server.serve_forever, daemon=True).start()
    try:
        with patch.dict(os.environ, {"NEBULA_DEV_PROVIDER_URL": f"http://127.0.0.1:{server.server_port}"}):
            yield server
    finally:
        server.shutdown()
        server.server_close()


def replay(capture, *arguments):
    with tempfile.NamedTemporaryFile(mode="w") as fixture:
        json.dump(capture, fixture)
        fixture.flush()
        return subprocess.run([*live.HARNESS, fixture.name, *arguments], capture_output=True, text=True)


def scenario(provider_name):
    authority, container, _ = CASES[provider_name]
    return {"provider": provider_name, "authority": authority, "scope": {"containers": [container]}, "steps": []}


class LiveTests(unittest.TestCase):
    def test_inventories_through_real_adapters(self):
        self.assertEqual(set(live.PROVIDERS), set(CASES))
        for name, (_, _, replies) in CASES.items():
            with self.subTest(provider=name), provider(name, replies) as stand_in:
                result = live.run(scenario(name), "test-only")
                capture = result["capture"]
                self.assertEqual(result["state"], "sealed")
                self.assertEqual({step["operation"] for step in capture["steps"]}, set(replies))
                self.assertEqual({r["authorization"] for r in stand_in.requests}, {"Bearer test-only"})
                self.assertNotIn("test-only", json.dumps(result))
                self.assertEqual(json.loads(replay(capture).stdout)["checkpoint"], result["checkpoint"])

    def test_escaped_text_at_download_limit(self):
        listing = {"entries": [{".tag": "file", "id": "id:A1", "name": "a.txt",
                                "size": 196608, "is_downloadable": True, "content_hash": "a" * 64,
                                "server_modified": "2026-10-27T18:46:00Z",
                                "client_modified": "2026-10-27T18:40:00Z", "rev": "a1c10ce0dd78"}],
                   "cursor": "c1", "has_more": False}
        replies = {**CASES["dropbox"][2], "files.list_folder": listing,
                   "files.download": lambda body: (200, {}, b'"' * 196608)}
        with provider("dropbox", replies):
            result = live.run(scenario("dropbox"), "test-only")
        self.assertEqual(result["events"][1]["content"]["text"], '"' * 196608)

    def test_retried_provider_failure_is_captured_and_replays(self):
        answers = iter([(429, {"Retry-After": "1"}, b"{}"),
                        (200, {}, json.dumps(CASES["dropbox"][2]["files.list_folder"]).encode())])
        replies = {**CASES["dropbox"][2], "files.list_folder": lambda body: next(answers)}
        with provider("dropbox", replies):
            result = live.run(scenario("dropbox"), "test-only")
        listings = [step["reply"] for step in result["capture"]["steps"] if step["operation"] == "files.list_folder"]
        self.assertEqual(listings[0], {"provider_status": 429, "code": "provider_rejected",
                                       "retryable": True, "retry_after_seconds": 1})
        self.assertEqual(listings[1], CASES["dropbox"][2]["files.list_folder"])
        self.assertEqual(json.loads(replay(result["capture"]).stdout)["checkpoint"], result["checkpoint"])

    def test_run_ended_by_a_provider_refusal_still_captures_it(self):
        replies = {"user.get": lambda body: (404, {}, b'{"message":"Not Found"}')}
        with provider("github", replies):
            result = live.run(scenario("github"), "test-only")
        self.assertEqual(result["state"], "failed")
        self.assertEqual(result["capture"]["steps"][0]["reply"]["provider_status"], 404)
        replayed = replay(result["capture"])
        self.assertNotEqual(replayed.returncode, 0)
        self.assertIn("connector exited", replayed.stderr)

    def test_change_feed_continues_from_the_cursor_the_harness_holds(self):
        with provider("dropbox", CASES["dropbox"][2]):
            full = live.run(scenario("dropbox"), "test-only")
        changes = {"entries": [], "cursor": "c2", "has_more": False}
        replies = {"users.get_current_account": CASES["dropbox"][2]["users.get_current_account"],
                   "files.list_folder_changes_by_reference": changes}
        with tempfile.NamedTemporaryFile(mode="w") as previous, provider("dropbox", replies) as stand_in:
            json.dump(full, previous)
            previous.flush()
            result = live.run(scenario("dropbox"), "test-only", previous=previous.name)
            reference = [step for step in result["capture"]["steps"]
                         if step["operation"] == "files.list_folder_changes_by_reference"]
            self.assertEqual(reference[0]["arguments"]["cursor_sha256"], hashlib.sha256(b"c1").hexdigest())
            self.assertIn({"cursor": "c1"}, [json.loads(r["body"]) for r in stand_in.requests if r["body"]])
            self.assertNotEqual(result["checkpoint"], full["checkpoint"])
            again = replay(result["capture"], "--incremental", previous.name)
        self.assertEqual(json.loads(again.stdout)["checkpoint"], result["checkpoint"])
