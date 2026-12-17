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
or ingest documents. Runs have a 30-second deadline. Timestamps and IDs can vary.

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

## Try real GitHub data

With Python 3 and GitHub CLI signed in to github.com, choose your own small
test repository with fewer than 20 issues and pull requests combined.
Capture reads the user ID, issues and up to 20 comments per issue via
`gh api`. Replay makes no outbound provider calls.

```sh
umask 077
mkdir -p .nebula-dev
python3 nebula-connectors/examples/capture_github.py OWNER/REPO > .nebula-dev/local.json &&
  cargo run --locked -p nebula-connectors --example replay -- .nebula-dev/local.json
```

Use only test data. Capture and output may contain private text, identities,
cursors and request arguments. Keep them in the ignored `.nebula-dev/` directory.
Never commit captures, provider credentials or customer data. CI uses synthetic
fixtures and does not require gh.

## Add an adapter

1. Implement `Connector` in the provider crate and expose the module. Register
   it in [registry.rs](nebula-connectors/src/bin/runner/registry.rs) and update
   the runner's provider list and usage. Add the provider operation catalog.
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
