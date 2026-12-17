# Nebula connectors

Apache-2.0 connector protocol, Rust SDK, provider adapters and shared control runtime.
Connectors may use any language; the JSON Schema and shared fixtures define the wire contract.

This is a foundation preview. The Slack adapter supports selected-channel inventories;
only OneDrive and SharePoint transfer original files, and the Databricks and Snowflake
table exports await broker support. Incremental synchronization and the remaining
provider ports are incomplete.
Publishing this package does not activate a provider or deploy a Nebula service.

`nebula-connector-sdk/schema/protocol-v1.json` is the canonical JSON Schema for
connector batches. `fixtures/protocol-v1.json` contains valid and invalid wire
messages for every SDK and third-party implementation. Protocol version, provider
configuration and cursor versions evolve independently.

## Conformance

Run the schema and fixture checks from the repository root:

```sh
uv run --with jsonschema==4.25.1 python -m unittest discover \
  -s nebula-connector-sdk/tests -v
```

Run Rust checks from this repository:

```sh
python3 check.py
cargo fmt --all --check
cargo clippy --locked --workspace --all-targets -- -D warnings
cargo test --locked --workspace
```

CI runs these checks on Linux x86_64 and ARM64, including Python schema conformance.
`check.py` also requires each package that builds a binary to resolve rustls with
`prefer-post-quantum`, so the runner and control runtime offer the hybrid
X25519MLKEM768 key exchange first in TLS.

Rust tests exercise generated decoding against shared fixtures, runtime integrity
and byte bounds, and the real HTTP client against a local stub service. Client
tests cover provider backoff and reserved lease capacity during slow reads;
they do not exercise live providers or the engine.

## Runner

Call `nebula_connector_sdk::runner::run(adapter, client, run_id, scan_id, complete_inventory)`
with an adapter implementing `Connector`. It loads connection configuration, checks
capabilities/configuration and passes explicit scan mode, scope and authority to the
adapter. One page stays in memory until its batch/checkpoint is accepted. Identical
batch retries never re-read the page; restart with the same run ID recovers the
accepted cursor or completed result. After lease expiry, use a new run ID with the
same scan ID to resume that inventory. A cursor of another version is reported as
`provider_cursor_expired`, so the service restarts the scan as a complete
inventory from an empty cursor.

`Context.scope` is a validated `scope::Filter`. Use `select` on item metadata before
downloading; its selection/reason distinguishes exclusions from missing metadata.
Go admission rechecks the same rules. Both implementations consume
`fixtures/scope-v1.json`, including half-open time ranges and recurring-sync limits,
and `fixtures/scope-v2.json`.

A version 1 scope lists `containers`; each covers what its connector read before
scopes chose recursion. A version 2 scope (`"version": 2`) lists `include` entries
of `id` and `recursive`. `includes_subfolders` reports a version 2 choice and is
false for version 1. A connector declares `capabilities.recursion`: `never` takes
only version 1 scopes, `optional` reads either choice, and `always` requires every
included container to include its subfolders. The runner refuses any other scope as
a configuration error before the run begins. Attribute an item found below a
container to the container the scope names, so `select` matches it.

The runner reserves two events for checkpoint/seal, allowing 98 adapter events,
1 MiB batches and 64 KiB versioned cursors. Each invocation allows 10,000 pages and
one hour. Lease renewal runs during provider reads, using database-reported duration
and a monotonic deadline; transient retries stay within that deadline. Cancellation
stops renewal and pending reads. Full inventories alone emit `snapshot_complete`;
incremental completion cannot authorize absence reconciliation.

Every connector implements `Connector::read`, the complete inventory. To read
incrementally, implement `ChangeFeed` and return it from `Connector::changes`;
complete-inventory runs call `read` and incremental runs call `read_changes`.
The full scan stays the fallback whenever the service cannot continue the feed.
Neither scan mode is declared: in the specification that runners report and
`spec` prints, `capabilities.complete_inventory` is always true and
`capabilities.incremental` follows from `changes`. Raise `cursor_version` when
adding a change feed, so the service never continues from a cursor an older
connector wrote. Every complete inventory must end with a cursor that can start
an incremental run: a change-feed position that misses no change made after the
listing began. Capture it before the listing and carry it through each
intermediate page cursor, unless the provider documents the listing's final
cursor as continuing with later changes. An incremental run emits upserts for
changed items in scope. It emits `withdraw` events only for deletions and scope
exits the feed ties to an item's stable ID, and leaves the rest to the next
complete inventory. When the provider rejects the cursor, return
`ConnectorError::CursorExpired`; the service then starts a complete inventory.
Read a change feed only through broker operations bound to a selected container.

An adapter error is reported to `POST …/runs/{run}/fail` as `{fence, code}`.
Only the fixed `ConnectorError` codes are sent; provider bodies and credentials
are never included. The service owns retry timing and keeps the accepted cursor.
Reporting takes at most five seconds within the run deadline and preserves the
original adapter error. Services without this endpoint recover through lease
expiry. Cancellation and ownership loss do not report an adapter failure.

Runner component tests use the real HTTP SDK with stub adapters/service responses
to cover lost replies, renewal overload/fencing, completion races and restart.
Go HTTP/PostgreSQL tests cover durable completion and stale-owner rejection. The Rust cases run here; Nebula service tests run in its own repository.

## Provider runner

A customer runner pairs once, then serves its explicitly bound connections:

```sh
nebula-connector pair --endpoint https://connectors.example.com
nebula-connector serve
```

Approve the printed code in connection setup. Other connections in the same tenant
can select that runner without pairing again. One process owns secret rotation;
each replacement secret is persisted before exchange. Credentials are atomically
saved in `~/.nebula-connector/runner.json` with owner-only permissions. Both commands
accept `--state-file` for a private directory. `serve` resumes after restart, handles
up to four independent assignments, and renews each run through the SDK. Hosted
tasks retain the one-assignment `run` command below.

The device poll supplies a locally persisted `secret`; matching delivery retries
return the same runner ID until pairing expires or the runner is revoked. Token
requests supply their persisted `replacement_secret` at token exchange. Matching
retries keep the same access token and expiry; a superseded exchange returns zero
remaining seconds and cannot replace a newer credential. Work polls send
`protocol_version: 1`, supported providers, and free assignment slots (`limit` 0–4).
A zero-slot poll maintains liveness without claiming work. Revoking the runner stops
all bindings; removing one binding leaves its other connections intact.

While the service's latest work reply lists both `cursor_versions` and
`incremental_providers` in `Runner-Poll-Fields`, polls also send them: each
supported provider's adapter `cursor_version`, and the sorted providers whose
adapters read incrementally. Older services reject unknown fields. A runner that
sends no versions counts as version 1 for every provider, so its first poll
claims nothing and returns at once. If a poll that carries the fields is
rejected with `400`, the runner waits for `Retry-After` and probes again. When
the reply no longer lists the fields, the service was rolled back and the runner
continues without them; otherwise it stops with the rejection. While the reply
also lists `recursion`, those polls send each supported provider's
`capabilities.recursion` too, so the service can keep a version 2 scope from a
runner whose connector cannot read it.

Deploy a Nebula service that lists both fields before adopting runners that
report versions, and roll back runners before the service. A connection served
by runners at different cursor versions restarts an unfinished scan whenever it
passes between them, so keep one runner version per provider.

`nebula-connector slack spec` prints capabilities. `nebula-connector slack run`
reads a private JSON file named by `CONNECTOR_RUN_FILE`, containing `endpoint`,
`workspace_id`, `collection_id`, `connection_id`, `run_id`, `scan_id`,
`complete_inventory` and a Nebula `bearer`. Provider credentials stay in the
broker. Output contains only completion identity; interruption leaves the accepted
checkpoint recoverable. Build with `cargo build --locked --release --bins`.

The Slack port currently supports managed, complete inventories of selected
public/private channels, with one structured source per message/reply. Discovery
reads those selected channels only. Configuration is `{}`; authority is the Slack
team ID. Pages contain at most 15 messages and retain at most 15 pending thread IDs.
Content type is `application/vnd.slack.message+json`; created/modified filters use
message/edit timestamps. The parent's revision stays stable when replies arrive.
Provider retention limits, failed threads and broken cursors prevent scan sealing.
Empty messages, file-bearing messages and representations over 48 KiB produce
explicit skipped observations and presence. File transfer, incremental changes,
permission mirroring and self-managed transport remain in progress.

`nebula-connectors/policies/slack-v1.json` permits four read operations through the
broker, binding channel arguments to selected containers. History/replies default
to one request/minute for new unlisted commercial installs; higher tiers need a
separately qualified policy. The runner honors broker/provider backoff with three
fresh attempts and at most 120 seconds per wait; lease loss cancels the wait.
The artifact is not activated by default. OAuth provisioning, download handles,
provider qualification and engine settlement are still required before rollout.

Slack component tests exercise the real adapter, SDK and executable against an
HTTP service stub; Go tests check its actual policy and PostgreSQL/HTTP quota
admission. This repository runs adapter tests; the Nebula service runs its PostgreSQL suite. These are not live Slack or complete ingestion tests.

The Google Drive port (`nebula-connector google_drive run`) supports managed,
complete inventories of the files directly inside each selected folder;
subfolders are selected separately. Configuration is `{}`; authority is the
Google account's numeric ID. Pages hold at most two files. Google Docs and
Slides export as `text/plain`, Sheets as CSV, and plain, Markdown and HTML files
are read as they are, up to 192 KiB each, as text content. Other files, larger
files and empty text produce explicit skipped observations and presence; a file
that cannot be read fails alone, while losing the folder fails the run. A read
file's source revision is a digest of its text, so renaming, moving or sharing
it keeps the revision; other files' revisions follow Drive's file version.

`nebula-connectors/policies/google-drive-v1.json` permits five read operations.
Listings bind the folder to a selected container through a query template, so
the runner cannot list other folders. Exports and downloads name a file ID that
the broker records but cannot yet trace to a selected folder; that check, file
transfer and incremental changes remain in progress. Drive component tests use
the same HTTP service stub as Slack's; they are not live Drive tests.

The Gmail port (`nebula-connector gmail run`) inventories every message carrying
a selected label, four per page. Text is the plain body, or the HTML body when
there is no plain one, behind the subject, sender, recipients and date, up to
96 KiB. Attachments are never read; empty and larger bodies are skipped with
presence, and a message that cannot be read fails alone. The source revision is
the message ID, since Gmail messages do not change. Authority is the Google
account's numeric ID, as for Drive. Every run records the mailbox history ID
before reading. An incremental run reads each selected label's history after
the previous run's ID; it rereads messages added, relabeled, trashed or marked
as spam, and withdraws those deleted or no longer in a selected label outside
Trash and Spam. A message read that may succeed later, or that Gmail refuses
with 403, fails the incremental run instead of failing alone. Expired history
(Gmail's 404), or a history record too large for the broker, restarts a
complete inventory.

`nebula-connectors/policies/gmail-v1.json` permits five read operations. Label
listings and history reads bind the label to a selected container; message
reads name a message ID that the broker records but cannot yet trace to a
selected label. Gmail component tests use the same HTTP service stub; they are
not live Gmail tests.

The Microsoft 365 ports read through Microsoft Graph for a work account,
whose authority is its Entra object ID. OneDrive inventories the files directly
inside each selected folder. SharePoint inventories every file in each selected
document library, listing a folder's subfolders before the rest of the level
above, so a scan's checkpoint grows with the depth of the library and not with
its size; a library too deep for the 64 KiB cursor fails the scan instead of
completing a partial inventory. Every OneDrive and SharePoint checkpoint carries
`"recursive": true`; a scan resumed from one without it, written before folders
were listed, starts again at its first container instead of passing folders by.
In both, plain, Markdown, CSV and HTML files
of up to 192 KiB are read as text, through Graph's download redirect, which the
broker follows without the credential to the catalog's Microsoft hosts. Every
other selected file, such as a PDF, an Office document or a larger text file,
is first checked with `source-eligibility`; one the engine accepts is stored
as an original by a `transfers` request naming `items.original` or
`drives.items.original`, and its upsert carries the upload the service holds.
The broker reads the file and stores it; the bytes never reach the runner. A
file the engine refuses is observed as skipped with the engine's reason
(`too_large`, `table_import_required`) and is not downloaded. An original has
its own source revision (`onedrive-file-v1`, `sharepoint-file-v1`), so a text
file that grows past 192 KiB is replaced by its original. Against a service
without the `transfers` route these files stay `unsupported`. Outlook reads every message in a
selected mail folder as its plain text body behind its headers, up to 96 KiB.
Teams reads a selected channel, named `team~channel`, one message at a time and
then its replies; deleted messages are left out so the inventory withdraws them.
Every run first checks that the token still belongs to the connection's account.

`onedrive-v1.json`, `sharepoint-v1.json`, `outlook-v1.json` and `teams-v1.json`
bind every listing to a selected container; Teams binds the team and channel
together through a container template. Outlook asks Graph for text bodies with
a `Prefer` header. Microsoft component tests use the same HTTP service stub;
they are not live Graph tests.

The Microsoft quotas follow Microsoft Graph's published throttling limits for
one OAuth app and account; the service keys each bucket by both. OneDrive and
SharePoint use the same bucket name, so connections that sign in through the
same app and account share it: 4.5 requests a second with a 90-request burst,
at most 1,440 in five minutes, under half of SharePoint Online's 3,000 per
user, which the user's other apps also draw on. Connections through two
different apps get two buckets, which together still stay under that limit.
Outlook allows 12 a second with a 120-request burst, at most 7,320 of the
10,000 per app and mailbox in ten minutes, and three of its four concurrent
requests. Teams sends one read every two seconds, under its limit of one a
second per channel, and its pickers two a second, under four per team. Rules
that share a name must agree across catalogs; the service refuses to start
otherwise.

The Notion port reads each selected page as one Markdown source built from its
blocks: headings, lists, to-dos, quotes, code, tables and nested blocks, up to
192 KiB and 60 block reads. Subpages and databases appear as links and sync only
when selected; archived pages are left out so the inventory withdraws them.
Authority is the Notion workspace ID. `notion-v1.json` binds page reads to
selected pages; block reads name a block the broker records but cannot yet trace
to a selected page.

The Confluence and Jira ports reach a site through `api.atlassian.com` with its
cloud ID, so a container names the site and a space ID or project key:
`<cloud>~<space>` or `<cloud>~<KEY>`. Authority is the Atlassian account ID,
which each run checks against `/me`. Confluence lists a space's current pages
four at a time and reads each one's stored XHTML, up to 96 KiB, as `text/html`;
a page the account cannot open fails alone, and a page read must name the
selected space. Jira searches a project's issues four at a time and writes each
as plain text: key, summary, type, status, description and up to 100 comments,
converted from Atlassian Document Format. An issue's revision follows its
`updated` time, which new comments also change. `confluence-v1.json` and
`jira-v1.json` bind listings and searches to the selected container; page reads
name a page the adapter checks against its space.

The Box and Dropbox ports read the files directly inside each selected folder,
like Drive's: plain text, Markdown and HTML up to 192 KiB, with other files
observed as unsupported. A file's revision follows the provider's content hash
(Box's SHA-1, Dropbox's `content_hash`), so renames and moves keep it. Box
downloads follow one redirect to `dl.boxcloud.com` without the credential.
Dropbox addresses folders by ID; `dropbox-v1.json` builds each listing body
from the selected folder with a body template, and the continuation takes only
the cursor Dropbox returned. Dropbox also reads incrementally: an inventory
keeps the SHA-256 of each folder's final listing cursor, and the next run
continues each folder's changes through `files.list_folder_changes_by_reference`,
which names the selected folder and that hash. The broker holds the cursor
itself and sends it only for the folder and connection it was issued to, so
256 folders' feeds take about 17 KB of the 64 KiB checkpoint however long
Dropbox's cursors are. Cursor version 3 keeps these hashes; a version-2
checkpoint, which kept the cursors, is read only after a new complete
inventory. Version-3 runners need a Nebula service that holds listing cursors
and pins a catalog with this operation; `files.list_folder_changes` stays for
version-2 runners. Dropbox reports a deletion, or a move out of a folder, only by
path, so incremental runs withdraw nothing; the next complete inventory, which
the service runs at least daily, withdraws what is gone. When a folder's final
cursor is longer than the catalog's 4,096 characters, the longest the broker
holds, every run reads a complete inventory. A download that still fails after
the broker's retries fails an incremental run, so the next run reads that
change again; an inventory records it as failed. A page larger than requested
is read two files at a time, and pages without files share a batch, up to 148
listing requests, so that a run's reads stay within a quarter of the account's
600-request burst. The authority is the Box user ID or the Dropbox account ID.

The GitHub port reads every issue and pull request in a selected `owner/name`
repository, oldest first, four a page, as Markdown with its labels, body and up
to 20 comments. An issue's revision follows its `updated_at` time, which new
comments also change. The authority is the user's numeric ID. Issues deleted
during a scan can shift later ones to pages already read, so the next scan
restores any it missed. The shared file helpers in `files.rs` also serve the
OneDrive and SharePoint ports.

The Databricks and Snowflake ports read the tables of each selected schema,
four tables a page. Databricks reads Unity Catalog: a
container names `catalog.schema`, and the authority is the user's numeric SCIM
ID. A Snowflake container names `DATABASE.SCHEMA`, and the authority is
`ACCOUNT/USER`, as `CURRENT_ACCOUNT()` and `CURRENT_USER()` report them.
Configuration names the host every request goes to, and optionally the
warehouse that exports tables: `{"workspace_host":
"dbc-….cloud.databricks.com", "warehouse_id": "…"}` or `{"account_host":
"<org>-<account>.snowflakecomputing.com", "warehouse": "COMPUTE_WH"}`. Each run
checks the host against the provider's domains and the token against the
authority. A selected name must need no quoting: a Databricks catalog or schema
of letters, digits, `_` and `-`, or a Snowflake database or schema stored as an
uppercase unquoted identifier without `$`. The pickers list catalogs or
databases, then their schemas, leaving out `information_schema`; Snowflake's
continue from the last name a listing returned and drop a repeat of it.

Every table is described as Markdown, up to 96 KiB, as `databricks-table-v1` or
`snowflake-table-v1`: its kind, owner and comment, then one row per column with
its type and comment, counting the columns that do not fit. A table that stores
data, whose name needs no quoting, is also exported, when the connection names
a warehouse: its CSV, `<schema>.<table>.csv`, is a separate item whose object
ID is the description's followed by `/csv`, and the engine builds it into a
table with SQL, summaries, entities and facts. The engine keeps a source a
document or a table until it is withdrawn and refuses a revision that would
change it (`kind_changed`), so the two items never share an object. Views,
materialized views, which cannot be read at a version, and foreign, external
and event tables are only described.

The export item asks `source-eligibility` about its CSV, then exports it
through `tables.export` under a revision that follows the table's data. On
Databricks that is the Delta version in Unity Catalog's Delta metadata, and the
export reads that version (`VERSION AS OF`), so a commit during the export
cannot change what the revision names. On Snowflake it is `LAST_ALTERED`, which
every insert, update and delete moves. Snowflake cannot read a table as of it,
so the port reads it again after the export: a table altered meanwhile fails
alone with `revision_changed`, and the next run exports it again. An export the
engine refuses, one over 64 MiB, a table without a version and a service or
broker that cannot export leave the export item skipped with presence; one the
provider refuses fails alone. The description stands either way. Snowflake
listings have no modification time, so that port cannot filter by
`modified_at`.

Some engine limits bound what an export can be. A connector file is at most 64
MiB, the most the broker holds, though eligibility answers 4 GiB for a table. A
collection holds at most 256 tables, so a collection's exported tables should
stay well under that; each table's two items also take two of the tenant's
connector bindings. A table of about 40 filled columns or more and 2,048 rows
or more gets no facts, though it still builds and answers SQL. Every new
revision rebuilds the table and reruns its facts, and nothing is served while
it builds, so a table loaded hourly is rebuilt at every run that sees a new
version.

`databricks-v1.json` and `snowflake-v1.json` are proposals that the broker
cannot load yet. They need:

- A host per connection. `"host": "{config.workspace_host}"` names a field of
  the connection's stored configuration, which the broker fills in, never a
  runner argument, and `host_patterns` lists the domains it must match.
- Placeholders inside strings. The path segment `{catalog}.{schema}.{table}`
  and the export and `LAST_ALTERED` statements embed arguments in a string,
  and their argument patterns exclude dots and quotes, so a value cannot leave
  its identifier. `{config.warehouse_id}` and `{config.warehouse}` fill a body
  value from the configuration.
- A `statement_csv` response: the broker runs the statement and stores its
  result as one CSV original. Databricks returns `EXTERNAL_LINKS` chunks, read
  without the credential from `redirect_hosts`, with a header in the first
  chunk only; Snowflake returns JSON partitions, whose header comes from
  `rowType`. A larger or truncated result is `response_limit`. Databricks
  writes null as `null`, which a string can also hold.
- OAuth profiles whose token endpoints are on the configured host:
  Databricks' `/oidc/v1/token` with the `unity-catalog`, `sql` and
  `offline_access` scopes, and Snowflake's `/oauth/token-request` with one
  `session:role:` scope. `oauth.rs` has neither.

Neither provider publishes request limits, so the quotas are conservative
guesses, apart from Databricks' 255 SCIM reads a minute. Not yet checked
against a live account: the Delta metadata keys, which Databricks documents
only in an example response; whether Snowflake's table listing includes
columns, which the port otherwise reads for a selected table; how Snowflake's
`fromName` treats the name it is given; whether `CURRENT_USER()` needs a
warehouse; and the storage hosts of Databricks' result links. Component tests
use the shared HTTP service stub; they are not live tests.

Every catalog also carries `setup.*` operations with `caller: "control"`. They
are what a connection's picker sends before any run exists, such as listing
Drive folders or Slack channels: names and IDs only, never content, and they
bind no selected container. The broker admits them against the connection's
current grant instead of a run lease, and they share the catalog's quotas with
the runner operations, except Teams pickers, which have their own rule.

## Control runtime

`nebula-connector-control` verifies Slack, Notion, Google Drive, Gmail Pub/Sub
and Microsoft Graph callbacks. Go supplies encrypted-at-rest verification material
for one subscription; responses bind the tenant, connection, attempt and revisions.
The runtime has no database, keyring or provider network access. It uses a separate
workload identity and accepts only broker traffic at the deployment boundary.

Setup discovery uses `POST /v1/providers/{provider}/discovery`, contract version 1.
A request without a provider response returns an approved `setup.*` operation;
a request with its response returns normalized resources and a parent/query-bound
cursor. The broker executes every HTTP request and retains credentials, quotas
and journaling. Provider bodies and normalized results each have a 2 MiB budget;
the input RPC allows another 32 KiB for context. Slack search continues for at
most five pages or until 200 matches. The SharePoint site picker reads the
tenant's root site with `setup.sites.root` and continues into
`setup.sites.search`, so the root site and its libraries stay reachable when
Graph's site search fails; the search page leaves out the root site it already
listed. Other pickers return one provider page.
An empty filtered page retains its cursor. This setup API is separate from the
runner's `discover`, which describes already-selected resources.

Set `CONNECTOR_CONTROL_CREDENTIALS_FILE` to a private JSON file containing
`{"tokens":["<32–512 character workload token>"]}`. Two tokens support rotation.
`CONNECTOR_CONTROL_LISTEN` defaults to `127.0.0.1:8092`; terminate TLS at workload
ingress. The endpoint is `POST /v1/providers/{provider}/webhook/verify`.

When configured with port `0`, the process prints `connector_control_listening <address>`
to stdout after binding. Use `/healthz` to check it is serving. A failed bind
prints `connector_control_bind_failed` to stderr and exits with status 1.

Each provider has eight admission permits and two verification threads. RPCs have
a two-second deadline, 1 MiB input and 512 KiB callback bounds. Up to 128 HTTP/1
connections each serve one RPC and expire after five seconds; shutdown drains for
three seconds. Timed-out verification retains its permit until the worker finishes.

Shared callback fixtures check signatures, installation identity, challenge gating
and cross-subscription rejection in Rust, plus typed Go decoding. HTTP component
tests cover authentication, independent provider capacity, slow headers and drain;
providers are fixtures, not live integrations. OAuth, subscription setup, JWKS
retrieval remain in progress; Go owns durable callback admission. Rich Graph payloads
are rejected; Notion's initial unsigned setup must provision its verification token
before signed events can be accepted.

Python conformance tests validate wire shapes and schema bounds. Rust tests exercise
actual adapters and transport against local HTTP stubs; they do not qualify live
providers or complete ingestion. Nebula consumers must run the shared fixtures
through their own typed decoders and persistence paths.

## Releases and consumers

Push a `v<workspace version>` tag from `main` to run both architecture checks and
builds. The release workflow publishes a source bundle, Linux runner/control binaries,
SHA-256 checksums and GitHub build attestations. Releases are immutable and marked
prerelease while the subsystem is a foundation preview. Existing versions are never
overwritten; publish a new version for a fix. Crates are consumed from the pinned
source release; this workflow does not publish to crates.io.

Consumers pin the public commit and artifact SHA-256, verify the release workflow's
attestation, and run their own compatibility tests before adopting an update.
Nebula keeps deployment credentials, provider-policy approval and activation in its
private service; an artifact, runner image or connector manifest cannot expand
managed provider access.

```sh
gh release download v0.2.0 --repo zeroset-inc/nebula-connectors \
  --pattern nebula-connectors-source.tar.gz
gh attestation verify nebula-connectors-source.tar.gz \
  --repo zeroset-inc/nebula-connectors \
  --signer-workflow zeroset-inc/nebula-connectors/.github/workflows/release.yml \
  --source-ref refs/tags/v0.2.0 --source-digest <reviewed-commit> \
  --deny-self-hosted-runners
```

## Contributing

Implement `Connector`, declare capabilities and configuration, and add fixtures and
adapter tests. Keep provider-specific behavior in the provider crate; shared wire
rules belong in the SDK. Run the checks above before opening a pull request.
Dependency permissions are enforced by `check.py`; changes need maintainer review.
Version the protocol, provider configuration and cursor formats independently.
Never commit provider credentials or customer data; tests use synthetic fixtures.

## Wire rules

- A connection grant supplies tenant and destination; batch/event payloads
  cannot select them.
- `upsert` carries explicit permission state. `unavailable` means unimplemented;
  `unknown` means fetching or interpreting a policy failed. An empty `known`
  grant set allows nobody when mirroring is active.
- File events reference finalized immutable uploads, with byte length and
  SHA-256. Cloud-native exports also identify their export revision.
- Provider source URLs are provenance, never engine download instructions.
- Searchable metadata has at most 64 keys and only string, number or boolean
  values. Keys require 1–64 UTF-8 bytes, strings at most 1,024 UTF-8 bytes, and
  the serialized object at most 32 KiB. Schema character limits are necessary
  bounds; the Go decoder also enforces these byte limits.
- Withdrawals require provider evidence. The service infers snapshot absence
  only after a complete scan of the matching scope revision.
- JSON rejects duplicate keys, invalid Unicode, NUL characters and the reserved object keys
  `$serde_json::private::Number` and `$serde_json::private::RawValue` at every depth.
  `fixtures/integrity-v1.json` exercises these runtime rules in both typed decoders.
- Checkpoints cover preceding accepted events. A schema-valid checkpoint does
  not by itself authorize advancement or deletion.

See [Go connector foundations](../services/connectors/README.md) for decoder
limits, dependency enforcement and test commands. Generated Rust types do not
replace runtime validation.

File readers require the service's authenticated run `source-eligibility`
endpoint. They check the admitted representation before requesting provider
content and narrow each broker response to the returned byte bound. The decision
reserves no engine capacity; actual source bytes still undergo final validation.
Service compatibility follows this contract, rather than the runner's release age.

`Client::transfer` asks the service to store one provider file as an original:
`POST …/runs/{run}/transfers` with the run fence, a fresh attempt ID, a catalog
operation whose response is `file`, its arguments, the file's `object_id`,
source `revision`, `filename` and `content_type`, and an optional
`max_response_bytes` that narrows the operation's limit. The reply names the
`upload_id` the service holds for the run with its `sha256` and `byte_length`;
a file upsert in the same run refers to exactly those. A revision the
connection already stored is answered with that original, without a read, so
an unchanged file is not transferred again. A provider refusal is reported as
for `requests`. The service answers within its usual request deadline: 202
with an `upload_id` means the engine has the upload and has not verified it
yet (`Transferred::Unverified`), and a transfer that names it as
`TransferFile::unverified_upload` under a fresh attempt ID continues there
instead of reading the provider again. The client takes a held original only
from a 200 and an unverified upload only from a 202; any other pairing of
status and fields is a `Response` error. 429 means every transfer slot of the
replica is busy, 422 that the engine does not take the file, and 424 that it
cannot be stored for this run. The Microsoft file adapters retry a failed
transfer three times, as provider reads do. Past those three requests they
keep asking a busy service, or one still verifying, for one request timeout
(75 seconds) counted from its first such answer, doubling the pause it asks
for and asking once more as that time ends. They never ask sooner than a
`Retry-After` says: when the delay asked for no longer fits, the transfer
fails. The three requests themselves are not bound by the 75 seconds, so a
service that asks for 100 seconds each time is asked at 0, 100 and 220.
