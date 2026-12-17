# Develop a connector locally

Run from the repository root with the pinned Rust toolchain. Once Cargo has
the dependencies, fixture replay needs only a loopback socket.

## Replay an inventory

```sh
examples=nebula-connectors/examples
mkdir -p .nebula-dev
cargo run --locked -p nebula-connectors --example replay -- "$examples/github.json"
```

Look for the "Fix login" upsert, `snapshot_complete` and a checkpoint.
Change the expected page to "2" to see the actual request at step 2.
The [test service](nebula-connectors/tests/common/mod.rs) validates batches
and simulates eligibility and uploads. Replay times out after 30 seconds.

## Run an external command

On Linux or macOS, append `-- COMMAND [ARGS...]` to run a trusted executable.
It inherits your environment and runs without a sandbox. Write logs to stderr.
The harness discards child stdout and prints the result from the service.

```sh
cargo run --locked -p nebula-connectors --example replay -- "$examples/github.json" -- python3 "$examples/external.py"
```

Follow [external.py](nebula-connectors/examples/external.py) for the HTTP calls.
Read `CONNECTOR_RUN_FILE` and send its temporary bearer only to the loopback
endpoint. Begin the run and submit [v1 batches](nebula-connector-sdk/schema/protocol-v1.json)
in sequence, each ending with a checkpoint. Seal a full scan with
`snapshot_complete` immediately before the final checkpoint. For a change feed,
resume the supplied cursor and POST the fence and next sequence to `/complete`.
Exit zero after the service seals the run.

Offline fixtures can name any provider without registration. Live commands use
`--exec COMMAND [ARGS...]` as the final option and require a provider catalog.
Production deployment is separate.

## Continue a change feed

```sh
cargo run --locked -p nebula-connectors --example replay -- "$examples/dropbox.json" > .nebula-dev/full.json
cargo run --locked -p nebula-connectors --example replay -- "$examples/changes.json" --incremental .nebula-dev/full.json
```

Use the same connection and a separate output file to preserve the input checkpoint.

## Run against a test account

Use a trusted checkout, a POSIX terminal and a small test container.
Install `requirements-ci.txt` in a virtual environment. Run
`live.py PROVIDER AUTHORITY CONTAINER [CONTAINER ...]` and enter a short-lived,
read-only bearer token at the prompt. Omit `--save` to skip capture.

```sh
umask 077
python3 "$examples/live.py" notion "$WORKSPACE_ID" "$PAGE_ID" --save .nebula-dev/page.json
cargo run --locked -p nebula-connectors --example replay -- .nebula-dev/page.json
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

Live mode runs full inventories for up to ten minutes. HTTP errors stop the run.
Original downloads retain only size and digest. Output and captures can contain
private text, links and cursors. Use a new file under `.nebula-dev/` for each
capture. Never commit captures, tokens or customer data.

## Add a bundled Rust adapter

Implement `Connector`, register it in [registry.rs](nebula-connectors/src/bin/runner/registry.rs)
and update the runner list and usage. Add a catalog, approved hosts in
`live.py` and a synthetic inventory in `test_live.py`.

Copy [github.json](nebula-connectors/examples/github.json) and specify each
operation, exact arguments and reply in order. Optional fields include `config`,
`recurring` (false for one-off upper time bounds), and filename-keyed
`eligibility` and `transfers` maps. Test pagination, failures and checkpoints.
Run the [workspace checks](README.md#conformance) plus the following checks.

```sh
python3 -m unittest discover -s nebula-connectors/examples -v
cargo test --locked -p nebula-connectors --example replay
```
