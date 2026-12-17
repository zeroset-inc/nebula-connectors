"""Drive the replay example against one test account. Run from the workspace root."""

import argparse
import getpass
import hashlib
import json
import os
from pathlib import Path
import signal
import subprocess
import sys
import tempfile
from urllib.error import HTTPError
from urllib.parse import quote, urlencode, urlsplit
from urllib.request import HTTPRedirectHandler, Request, build_opener

from jsonschema import Draft202012Validator

POLICIES = Path(__file__).resolve().parents[1] / "policies"
HOSTS = {
    "box": ("api.box.com",),
    "jira": ("api.atlassian.com",),
    "confluence": ("api.atlassian.com",),
    "dropbox": ("api.dropboxapi.com", "content.dropboxapi.com"),
    "github": ("api.github.com",),
    "gmail": ("gmail.googleapis.com",),
    "google_drive": ("www.googleapis.com",),
    "notion": ("api.notion.com",),
    "slack": ("slack.com",),
    **{name: ("graph.microsoft.com",) for name in ("onedrive", "sharepoint", "outlook", "teams")},
}


def catalog(provider):
    path = POLICIES / (provider.replace("_", "-") + "-v1.json")
    policy = json.loads(path.read_text())
    if policy["provider"] != provider:
        raise ValueError("wrong provider catalog")
    return {op["id"]: op for op in policy["operations"] if op["caller"] == "runner"}


class NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, *args):
        return None


def download(request, op, limit):
    opener = build_opener(NoRedirect)
    try:
        response = opener.open(request, timeout=op["timeout_seconds"])
    except HTTPError as error:
        if error.code not in (301, 302, 303, 307, 308):
            raise
        location = error.headers.get("Location", "")
        url = urlsplit(location)
        hosts = op.get("redirect_hosts", [])
        host = url.hostname or ""
        if (url.scheme != "https" or url.username is not None or url.port not in (None, 443)
                or not any(host.endswith(h[1:]) if h.startswith("*.") else host == h for h in hosts)):
            raise ValueError("unexpected download redirect") from None
        # A signed download URL gets a fresh GET without the provider credential.
        response = opener.open(Request(location), timeout=op["timeout_seconds"])
    with response:
        return response.read(limit + 1)


def fetch(provider, token, op, request):
    args = request["arguments"]
    if (op["host"] not in HOSTS[provider] or op["method"] not in ("GET", "POST")
            or op["credential"] != "bearer" or op["caller"] != "runner"
            or not op["path"].startswith("/") or not Draft202012Validator(op["arguments"]).is_valid(args)):
        raise ValueError("request outside the runner catalog")
    path = op["path"].format_map({k: quote(v, safe="") for k, v in args.items()})
    if any(part in (".", "..") for part in path.split("/")):
        raise ValueError("invalid path")
    query = {k: args[v] for k, v in op["query"].items() if v in args}
    query.update({k: v.format_map(args) for k, v in op.get("query_templates", {}).items()})
    url = "https://" + op["host"] + path + ("?" + urlencode(query) if query else "")
    body = None
    if "body_template" in op:
        body = json.dumps({k: v.format_map(args) if isinstance(v, str) else v
                           for k, v in op["body_template"].items()}).encode()
    req = Request(url, data=body, headers=op.get("headers", {}), method=op["method"])
    req.add_unredirected_header("Authorization", "Bearer " + token)
    limit = min(op["max_response_bytes"], request.get("max_response_bytes", op["max_response_bytes"]))
    data = download(req, op, limit)
    if len(data) > limit:
        return {"provider_status": 200, "code": "response_limit"}
    if op.get("response") == "file":
        return {"byte_length": len(data), "sha256": hashlib.sha256(data).hexdigest()}
    if op.get("response") == "text":
        try:
            return data.decode("utf-8")
        except UnicodeDecodeError:
            return {"provider_status": 200, "code": "invalid_response"}
    return json.loads(data)


def interrupted(signum, frame):
    raise SystemExit(128 + signum)


def timed_out(signum, frame):
    raise TimeoutError("inventory exceeded ten minutes")


def run(scenario, token, external=None):
    provider = scenario["provider"]
    operations = catalog(provider)
    command = ["cargo", "run", "--locked", "-q", "-p", "nebula-connectors",
               "--example", "replay", "--", "--pipe"]
    if external:
        command.extend(["--", *external])
    # Own the run file directory even if a provider error interrupts the Rust launcher.
    with tempfile.TemporaryDirectory() as directory, subprocess.Popen(
        command, text=True, encoding="utf-8", stdin=subprocess.PIPE, stdout=subprocess.PIPE,
        env=dict(os.environ, TMPDIR=directory), start_new_session=True,
    ) as child:
        try:
            print(json.dumps(scenario), file=child.stdin, flush=True)
            for line in child.stdout:
                message = json.loads(line)
                if "request" not in message:
                    if child.wait() or message.get("state") != "sealed":
                        raise ValueError("incomplete inventory")
                    for item in message["eligibility"]:
                        scenario.setdefault("eligibility", {})[item["filename"]] = {
                            "eligible": True, "max_bytes": 64 << 20, "reason": None,
                        }
                    return message
                request = message["request"]
                name = request["operation"]
                print(name, file=sys.stderr)
                op = operations[name]
                reply = fetch(provider, token, op, request)
                if op.get("response") == "file":
                    scenario.setdefault("transfers", {}).setdefault(request["filename"], []).append(reply)
                else:
                    scenario["steps"].append({"operation": name, "arguments": request["arguments"],
                                              "reply": reply})
                print(json.dumps(reply), file=child.stdin, flush=True)
            raise ValueError("runner exited without a result")
        finally:
            if child.poll() is None:
                try:
                    os.killpg(child.pid, signal.SIGKILL)
                except ProcessLookupError:
                    pass


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("provider", choices=sorted(HOSTS))
    parser.add_argument("authority")
    parser.add_argument("container", nargs="+")
    parser.add_argument("--save", type=Path, help="write a new private replay fixture")
    parser.add_argument("--exec", dest="external", nargs=argparse.REMAINDER,
                        help="last option, followed by an executable and its arguments")
    args = parser.parse_args()
    if args.external == []:
        parser.error("--exec requires a connector command")
    scenario = {"provider": args.provider, "authority": args.authority,
                "scope": {"containers": args.container}, "steps": []}
    if not sys.stdin.isatty():
        parser.error("run interactively to enter a test account token")
    token = getpass.getpass(f"{args.provider} test access token: ")
    if not token or not token.isascii() or not token.isprintable():
        parser.error("expected a nonempty access token")
    if not hasattr(signal, "SIGALRM"):
        parser.error("live mode requires a POSIX terminal")
    signal.signal(signal.SIGHUP, interrupted)
    signal.signal(signal.SIGTERM, interrupted)
    signal.signal(signal.SIGALRM, timed_out)
    signal.alarm(600)
    try:
        result = run(scenario, token, args.external)
        signal.alarm(0)
        if args.save:
            with os.fdopen(os.open(args.save, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600), "w") as out:
                json.dump(scenario, out)
        print(json.dumps(result))
    except TimeoutError:
        parser.exit(1, "provider or inventory deadline exceeded\n")
    except HTTPError as error:
        parser.exit(1, f"provider HTTP {error.code}\n")
    except (OSError, ValueError, KeyError, TypeError) as error:
        parser.exit(1, f"live inventory failed ({type(error).__name__})\n")
