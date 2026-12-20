"""Capture a live inventory or change feed from one test account through the Go harness. Run from the repository root."""

import argparse
import getpass
import json
import os
from pathlib import Path
import signal
import subprocess
import sys
import tempfile

HARNESS = ["go", "run", "./cmd/nebula-dev"]
PROVIDERS = sorted(json.loads(path.read_text())["provider"]
                   for path in (Path(__file__).resolve().parents[1] / "policies").glob("*-v1.json"))


def interrupted(signum, frame):
    raise SystemExit(128 + signum)


def timed_out(signum, frame):
    raise TimeoutError("run exceeded ten minutes")


def run(scenario, token, external=None, previous=None):
    """Run the connector against the provider and return the harness result.

    Its "capture" replays the run, and its "state" is "failed" when the run did not seal.
    """
    command = [*HARNESS, "--pipe"]
    if previous:
        command.extend(["--incremental", str(previous)])
    if external:
        command.extend(["--", *external])
    # Own the run file directory even if the Go launcher is interrupted.
    with tempfile.TemporaryDirectory() as directory, subprocess.Popen(
        command, text=True, encoding="utf-8", stdin=subprocess.PIPE, stdout=subprocess.PIPE,
        env=dict(os.environ, TMPDIR=directory), start_new_session=True,
    ) as child:
        try:
            output, _ = child.communicate(f"{json.dumps(scenario)}\n{json.dumps({'access_token': token})}\n")
        finally:
            if child.poll() is None:
                try:
                    os.killpg(child.pid, signal.SIGKILL)
                except ProcessLookupError:
                    pass
    if not output:
        raise ValueError("harness exited without a result")
    return json.loads(output)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("provider", choices=PROVIDERS)
    parser.add_argument("authority")
    parser.add_argument("container", nargs="+")
    parser.add_argument("--incremental", type=Path, metavar="RESULT",
                        help="continue the change feed of an earlier live run's result")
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
        result = run(scenario, token, args.external, args.incremental)
        signal.alarm(0)
        capture = result.pop("capture")
        if args.save:
            with os.fdopen(os.open(args.save, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600), "w") as out:
                json.dump(capture, out)
        if result["state"] != "sealed":
            parser.exit(1, "connector run failed\n")
        print(json.dumps(result))
    except TimeoutError:
        parser.exit(1, "provider or run deadline exceeded\n")
    except (OSError, ValueError, KeyError, TypeError) as error:
        parser.exit(1, f"live run failed ({type(error).__name__})\n")
