"""Minimal HTTP connector for github.json. Only one short page of issue titles."""

import json
import os
import time
import uuid
from pathlib import Path
from urllib.request import ProxyHandler, Request, build_opener

config = json.loads(Path(os.environ["CONNECTOR_RUN_FILE"]).read_text())
base = ("{endpoint}/v1/workspaces/{workspace_id}/collections/{collection_id}"
        "/connections/{connection_id}").format_map(config)
http = build_opener(ProxyHandler({}))


def call(path, payload=None):
    body = None if payload is None else json.dumps(payload).encode()
    headers = {"Authorization": "Bearer " + config["bearer"], "Content-Type": "application/json"}
    with http.open(Request(base + path, body, headers), timeout=10) as response:
        return json.load(response)


connection = call("")
if not config["complete_inventory"] or set(connection["scope"]) != {"containers"}:
    raise ValueError("example requires an unfiltered full inventory")
container, = connection["scope"]["containers"]
owner, repo = container.split("/")
run = call("/runs", {"id": config["run_id"], "scan_id": config["scan_id"], "complete_inventory": True})
path = "/runs/" + run["id"]


def read(operation, **arguments):
    return call(path + "/requests", {"id": str(uuid.uuid4()), "fence": run["fence"],
                                     "operation": operation, "arguments": arguments})["body"]


if str(read("user.get")["id"]) != connection["authority"]:
    raise ValueError("unexpected account")
issues = read("issues.list", owner=owner, repo=repo, state="all", sort="created",
              direction="asc", per_page="4", page="1")
if len(issues) >= 4:
    raise ValueError("example refuses to seal a potentially incomplete listing")

events = []
for issue in issues:
    source = {"authority": connection["authority"], "object_id": str(issue["id"]),
              "revision": issue["updated_at"]}
    common = {"source": source, "observation_id": str(issue["id"]),
              "observed_at_ms": time.time_ns() // 1_000_000}
    events.append(dict(common, type="item_observed", scan_id=run["scan_id"],
                       metadata={"container_id": container}, selection="selected",
                       outcome="fetched", reason="in_scope"))
    events.append(dict(common, type="upsert", change_id=str(issue["id"]), metadata={},
                       permissions={"state": "unavailable"},
                       content={"kind": "text", "text": issue["title"], "media_type": "text/plain",
                                "representation_version": "title-v1"}))
events.append({"type": "snapshot_complete", "scan_id": run["scan_id"], "scope_revision": run["scope_revision"]})
events.append({"type": "checkpoint", "cursor": {"version": 1, "value": {"count": len(issues)}}})
call(path + "/batches", {"protocol_version": 1, "batch_id": str(uuid.uuid4()),
                         "sequence": run["next_sequence"], "fence": run["fence"], "events": events})
