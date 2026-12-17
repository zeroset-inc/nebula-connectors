"""Capture a small GitHub inventory for local replay via the user's gh CLI."""

import argparse
import json
import re
import subprocess
import sys
from urllib.parse import urlencode


def get(path):
    return json.loads(subprocess.check_output([
        "gh", "api", "--hostname", "github.com", "--method", "GET",
        "-H", "Accept: application/vnd.github+json",
        "-H", "X-GitHub-Api-Version: 2022-11-28", path,
    ]))


def capture(repository):
    if (not re.fullmatch(r"[a-zA-Z0-9-]{1,39}/[a-zA-Z0-9_.-]{1,100}", repository)
            or repository.split("/")[1] in (".", "..")):
        raise ValueError("expected OWNER/REPO")
    owner, repo = repository.split("/")
    account = get("/user")
    steps = [{"operation": "user.get", "arguments": {}, "reply": {"id": account["id"]}}]
    base = f"/repos/{repository}/issues"
    for page in range(1, 6):
        query = dict(state="all", sort="created", direction="asc", per_page="4", page=str(page))
        issues = get(f"{base}?{urlencode(query)}")
        steps.append({"operation": "issues.list", "arguments": dict(owner=owner, repo=repo, **query),
                      "reply": issues})
        for issue in issues:
            if issue["comments"]:
                number = int(issue["number"])
                steps.append({
                    "operation": "issues.comments",
                    "arguments": dict(owner=owner, repo=repo, number=str(number), per_page="20"),
                    "reply": get(f"{base}/{number}/comments?per_page=20"),
                })
        if len(issues) < 4:
            return {"provider": "github", "authority": str(account["id"]),
                    "scope": {"containers": [repository]}, "steps": steps}
    raise ValueError("choose a test repository with fewer than 20 issues and pull requests")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("repository", metavar="OWNER/REPO")
    args = parser.parse_args()
    try:
        json.dump(capture(args.repository), sys.stdout)
    except (ValueError, OSError, subprocess.CalledProcessError) as error:
        parser.exit(1, f"capture failed: {error}\n")
