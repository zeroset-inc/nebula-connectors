# Develop a connector locally

Run from the repository root with Go 1.27.3 or newer. The default command
builds the bundled runner with the pinned Rust toolchain. External commands
need only Go and their own runtime. Once dependencies are cached, fixture
replay needs only a loopback socket.

## Replay an inventory

```sh
examples=nebula-connectors/examples
mkdir -p .nebula-dev
go run ./cmd/nebula-dev "$examples/github.json"
```

Look for the "Fix login" upsert, `snapshot_complete` and a checkpoint.
Change the expected page to "2" to see the actual request at step 2.
The [Go tester](cmd/nebula-dev) checks [v1 batches](protocol), [scope](scope)
and [catalog request plans](catalog). It simulates leases, eligibility and
upload receipts. It does not persist or ingest data, enforce grants or charge
quotas. Replay times out after 30 seconds once the runner is built.

## Run an external command

On Linux or macOS, append `-- COMMAND [ARGS...]` to run a trusted executable.
It inherits your environment and runs without a sandbox. Write logs to stderr.
The harness discards child stdout and prints the result from the service.

```sh
go run ./cmd/nebula-dev "$examples/github.json" -- python3 "$examples/external.py"
```

Follow [external.py](nebula-connectors/examples/external.py) for the HTTP calls.
Read `CONNECTOR_RUN_FILE` and send its temporary bearer only to the loopback
endpoint. Begin the run and submit [v1 batches](nebula-connector-sdk/schema/protocol-v1.json)
in sequence, each ending with a checkpoint. Seal a full scan with
`snapshot_complete` immediately before the final checkpoint. For a change feed,
resume the supplied cursor and POST the fence and next sequence to `/complete`.
Exit zero after the service seals the run.

Offline fixtures for unregistered providers check scripted requests without a catalog. Live commands use
`--exec COMMAND [ARGS...]` as the final option and require a provider catalog.

## Continue a change feed

```sh
go run ./cmd/nebula-dev "$examples/dropbox.json" > .nebula-dev/full.json
go run ./cmd/nebula-dev "$examples/changes.json" --incremental .nebula-dev/full.json
```

Use the same connection and a separate output file to preserve the input checkpoint.

## Run against a test account

Use a trusted checkout, a POSIX terminal and a small test container.
Use Python 3 to run
`live.py PROVIDER AUTHORITY CONTAINER [CONTAINER ...]` and enter a short-lived,
read-only bearer token at the prompt. Omit `--save` to skip capture.

```sh
umask 077
python3 "$examples/live.py" notion "$WORKSPACE_ID" "$PAGE_ID" --save .nebula-dev/page.json
go run ./cmd/nebula-dev .nebula-dev/page.json
```

| Provider | Authority | Container |
| --- | --- | --- |
| box | Numeric Box user ID | Folder ID |
| confluence | Atlassian account ID | `cloudID~spaceID` |
| dropbox | Account ID including `dbid:` | Folder ID including `id:` |
| github | Numeric user ID | `owner/repo` |
| gmail | Numeric Google account ID | Label ID |
| google_drive | Numeric Google account ID | Folder ID |
| jira | Atlassian account ID | `cloudID~PROJECT` |
| notion | Workspace ID | Page ID |
| onedrive | Entra object ID | Folder item ID |
| outlook | Entra object ID | Mail folder ID |
| sharepoint | Entra object ID | Document library drive ID |
| slack | Team ID | Channel ID |
| teams | Entra object ID | `teamID~channelID` |

Go builds and sends each request as the hosted service does. It adds the
bearer, follows only approved redirects, enforces response limits and answers
provider failures with the service's errors. The connector receives only the
local bearer. The capture records every reply, failures included, and a run
that fails still saves its capture. Live runs time out after ten minutes
once the runner is built.

To capture a change feed, save the result of a live inventory and continue
from it. The result holds the cursors the service would keep, so requests that
name a cursor only by its digest work as they do in production.

```sh
python3 "$examples/live.py" dropbox "$ACCOUNT_ID" "$FOLDER_ID" > .nebula-dev/full.json
python3 "$examples/live.py" dropbox "$ACCOUNT_ID" "$FOLDER_ID" \
  --incremental .nebula-dev/full.json --save .nebula-dev/changes.json
go run ./cmd/nebula-dev .nebula-dev/changes.json --incremental .nebula-dev/full.json
```

Original downloads retain only size and digest. Output and captures can contain
private text, links and cursors. Use a new file under `.nebula-dev/` for each
capture. Never commit captures, tokens or customer data.

## Add a bundled Rust adapter

Implement `Connector`, register it in [runner.rs](nebula-connectors/src/bin/runner.rs)
and update the runner list and usage. Add a catalog and a synthetic inventory
in `test_live.py`, which serves provider replies from a loopback address that
the harness reads from `NEBULA_DEV_PROVIDER_URL`.

Copy [github.json](nebula-connectors/examples/github.json) and specify each
operation, exact arguments and reply in order. Optional fields include `config`,
`recurring` (false for one-off upper time bounds), and filename-keyed
`eligibility` and `transfers` maps. Test pagination, failures and checkpoints.
Run the [workspace checks](README.md#conformance) plus the following checks.

```sh
python3 -m unittest discover -s nebula-connectors/examples -v
go test -mod=readonly ./...
```

## Code comments

Use names, types and local structure to explain how the code works. Avoid
comments that repeat names, narrate steps or record development history.
Before removing a useful explanation, make its meaning clear in the code.

Preserve licenses, tool directives, public API documentation, executable
examples and other documentation people or tools rely on. Use inline
comments for safety requirements and external constraints the code cannot
express, such as when a provider invalidates a cursor.

In tests, add a short comment only when the name, setup and assertions
leave out a fact a maintainer needs, such as which runner version produced
a wire fixture or why one request must stay pending until another finishes.
Put the comment beside the choice it explains. Describe shared context,
such as the limits of a simulated provider, once above the group.
