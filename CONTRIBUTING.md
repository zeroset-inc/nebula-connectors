# Develop a connector locally

Install Rust with rustup and use the pinned toolchain from the repository root.
Cargo needs access to dependencies on the first build. After that, fixture replay
only needs a loopback socket. No database, provider credentials or Nebula account
are required.

## Inspect a full inventory

```sh
examples=nebula-connectors/examples
mkdir -p .nebula-dev
cargo run --locked -p nebula-connectors --example replay -- "$examples/github.json" > .nebula-dev/result.json
python3 -m json.tool .nebula-dev/result.json
```

Look for the upsert containing "Fix login", then `snapshot_complete` and a
checkpoint. Edit the issue body in a copy of the scenario and rerun to see how
the adapter renders Markdown. If you change the expected page to "2", replay
fails at step 2 and shows the actual request.

The example runs the same adapter registry and SDK as the runner. The shared
[test service](nebula-connectors/tests/common/mod.rs) validates batches and
simulates a managed connection, eligibility and file transfers. It does not
enforce production broker policies, store file bytes, refresh credentials,
or ingest documents. Offline runs have a 30-second deadline. Timestamps and IDs can vary.

## Run an external command

On Linux or macOS, append `-- COMMAND [ARGS...]` to replay. No Rust adapter
registration is required. The harness itself still builds with Cargo.

```sh
examples=nebula-connectors/examples
cargo run --locked -p nebula-connectors --example replay -- "$examples/github.json" -- python3 "$examples/external.py"
```

The [Python example](nebula-connectors/examples/external.py) uses only the
standard library. It emits the title of each issue and refuses to seal a listing
that might need a second page. Replace the command with your own executable.
Only run trusted code. Commands inherit your environment and are not sandboxed.
Arguments pass directly to the program. Write diagnostics to stderr. The harness
discards child stdout and prints its own JSON result.

1. Read the JSON file named by `CONNECTOR_RUN_FILE`. It contains the loopback
   endpoint, temporary bearer, workspace, collection, connection, run and scan
   IDs and `complete_inventory`. Send the bearer only to this local service.
2. GET the connection at
   `/v1/workspaces/{workspace_id}/collections/{collection_id}/connections/{connection_id}`.
   POST to its `/runs` endpoint with `id`, `scan_id` and `complete_inventory`.
3. Under `/runs/{run_id}`, use `/requests` for provider operations. POST
   [v1 batches](nebula-connector-sdk/schema/protocol-v1.json) to `/batches`
   with the run fence and next sequence. End each batch with a checkpoint.
   For a full inventory put `snapshot_complete` immediately before the final
   checkpoint. For an incremental run use the supplied cursor and POST
   `fence` and `next_sequence` to `/complete` after the last batch.
4. Exit successfully after the service accepts the final request. Replay checks
   the recorded operations against the fixture. The service must have sealed
   the run, even if the process exits zero.

For a live test, append `--exec COMMAND [ARGS...]` to the live command below.
The same catalog and provider host restrictions apply. Offline scenarios can name
a new provider without a catalog. This local launcher does not register or
deploy third-party executables in production.

## Continue a change feed

```sh
examples=nebula-connectors/examples
mkdir -p .nebula-dev
cargo run --locked -p nebula-connectors --example replay -- "$examples/dropbox.json" > .nebula-dev/full.json
cargo run --locked -p nebula-connectors --example replay -- "$examples/changes.json" --incremental .nebula-dev/full.json
```

The second run checks the connection and passes the saved versioned cursor to
the SDK. The Dropbox example advances an empty folder's cursor from c1 to c2.
Only connectors implementing a change feed support this mode. Save each result
to a different file so the shell does not truncate the input.

## Run against a test account

Use a POSIX terminal, a trusted checkout, a small test container and a short-lived read-only bearer
token for that provider. Install the existing Python dependencies with
`python3 -m pip install -r requirements-ci.txt` in a virtual environment.
Run `live.py PROVIDER AUTHORITY CONTAINER [CONTAINER ...]` from the repo root.
The prompt reads the token without echo. Only the Python process needs it.

```sh
umask 077
mkdir -p .nebula-dev
python3 nebula-connectors/examples/live.py notion "$WORKSPACE_ID" "$PAGE_ID" --save .nebula-dev/page.json
cargo run --locked -p nebula-connectors --example replay -- .nebula-dev/page.json
```

The first command after setup runs the Rust adapter against Notion and prints
its events and checkpoint. The second replays the saved calls offline.
Omit `--save` to skip writing a fixture. Each capture needs a new filename.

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

Live runs support full inventories only, with a ten-minute deadline. The adapter
chooses the operations. Python validates arguments against the selected catalog
and makes the requests. Provider HTTP errors stop the run. Original file transfers
save a digest and size only. The local service simulates eligibility and upload
receipts. Use fixture replay for change feeds, retries and intentional failures.

Output and captures can include private messages, download links and cursors.
Keep them in the ignored `.nebula-dev/` folder. Never commit actual captures,
tokens or customer data. CI uses synthetic replies.

## Add a bundled Rust adapter

1. Implement `Connector` in the provider crate and expose the module. Register
   it in [registry.rs](nebula-connectors/src/bin/runner/registry.rs) and update
   the runner's provider list and usage. Add the provider operation catalog,
   its approved hosts in `live.py` and a synthetic inventory in `test_live.py`.
2. Copy [github.json](nebula-connectors/examples/github.json). Set the provider,
   authority, scope and optional config object. Set `recurring` to `false` for a
   one-off inventory with an upper modification time bound. List broker operations
   in order, each with exact arguments and a synthetic reply. Replay compares
   the recorded requests with the script and rejects unexpected or unused steps.
   Optional `eligibility` and `transfers` maps key responses by filename.
3. Exercise pagination, failures and checkpoint behavior in adapter tests.
   See [GitHub](nebula-connectors/tests/github.rs) and
   [Dropbox](nebula-connectors/tests/dropbox.rs). Run the
   [workspace checks](README.md#conformance) and the replay checks below.
   Maintainers separately verify service compatibility and provider activation.

```sh
python3 -m unittest discover -s nebula-connectors/examples -v
cargo test --locked -p nebula-connectors --example replay
```
