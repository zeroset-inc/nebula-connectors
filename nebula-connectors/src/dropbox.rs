use std::collections::HashSet;

use nebula_connector_sdk::{
    ChangeFeed, ClientError, Connector, ConnectorError, Context, Page, Specification,
    client::CredentialMode,
    connector::{Capabilities, Resource, ResourcePage},
    protocol::ConnectorEvent,
    scope::Recursion,
    validation::MAX_CURSOR_BYTES,
};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

use crate::{
    common::{Response, Result, observed_now, request, timestamp_ms},
    files::{Fetched, File, PAGE_SIZE, fetch_text, file_events},
};

const REPRESENTATION: &str = "dropbox-text-v1";
const CURSOR_VERSION: u32 = 3;
/// The longest Dropbox cursor the catalog passes back to Dropbox, and the
/// longest the broker holds for a change feed by reference.
const MAX_LISTING_CURSOR: usize = 4096;
/// Provider requests in one read: the catalog's 600-request burst per account
/// divided among its 4 concurrent requests, so concurrent reads never wait for
/// the quota to refill.
const MAX_READ_REQUESTS: usize = 600 / 4;

/// A stable Dropbox ID after its prefix, such as id:a4ayc_80_OEAAAAAAAAAXw or
/// dbid:AAH4f99T0taONIb-OurWxbNQ6ywGRopQngc.
fn dropbox_id(value: &str, prefix: &str) -> bool {
    value.strip_prefix(prefix).is_some_and(|rest| {
        (1..=128).contains(&rest.len())
            && rest
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || b"_-".contains(&byte))
    })
}

/// Managed Dropbox folders: the files directly inside each selected folder,
/// or every file below it when the scope includes its subfolders, addressed
/// by folder ID so renames and moves keep the selection. A file in a
/// subfolder belongs to the selected folder it was listed under. Plain text,
/// Markdown and HTML files are read as they are; other files are observed as
/// unsupported until file transfer exists. An incremental run reads each
/// folder's changes since the previous run, below it when its listing was
/// recursive.
pub struct Dropbox;

fn validate_context(context: &Context) -> Result<()> {
    if context.credential_mode != CredentialMode::Managed
        || context.config != json!({})
        || !dropbox_id(&context.authority, "dbid:")
        || !context
            .scope
            .containers()
            .iter()
            .all(|folder| dropbox_id(folder, "id:"))
    {
        return Err(ConnectorError::Configuration);
    }
    Ok(())
}

impl Connector for Dropbox {
    fn specification(&self) -> Specification {
        Specification {
            provider: "dropbox".into(),
            version: env!("CARGO_PKG_VERSION").into(),
            cursor_version: CURSOR_VERSION,
            config_schema: json!({"type":"object","properties":{},"additionalProperties":false}),
            capabilities: Capabilities {
                managed: true,
                permissions: false,
                original_files: false,
                supported_filters: ["container", "content_type", "modified_at"]
                    .map(str::to_owned)
                    .into(),
                recursion: Recursion::Optional,
            },
        }
    }

    fn check<'life0, 'life1, 'async_trait>(
        &'life0 self,
        context: &'life1 Context,
    ) -> Response<'async_trait, ()>
    where
        'life0: 'async_trait,
        'life1: 'async_trait,
        Self: 'async_trait,
    {
        Box::pin(async move {
            validate_context(context)?;
            let account = request(context, "users.get_current_account", json!({})).await?;
            if account["account_id"].as_str() != Some(context.authority.as_str()) {
                return Err(ConnectorError::Permission);
            }
            Ok(())
        })
    }

    fn discover<'life0, 'life1, 'life2, 'async_trait>(
        &'life0 self,
        context: &'life1 Context,
        cursor: Option<&'life2 Value>,
    ) -> Response<'async_trait, ResourcePage>
    where
        'life0: 'async_trait,
        'life1: 'async_trait,
        'life2: 'async_trait,
        Self: 'async_trait,
    {
        Box::pin(async move {
            validate_context(context)?;
            let position = cursor
                .and_then(|cursor| cursor["folder"].as_u64())
                .unwrap_or_default() as usize;
            let folders = context.scope.containers();
            let folder = folders.get(position).ok_or(ConnectorError::CursorExpired)?;
            let info = request(context, "files.get_metadata", json!({"folder":folder})).await?;
            if info[".tag"] != "folder" || info["id"].as_str() != Some(folder.as_str()) {
                return Err(ConnectorError::Response);
            }
            let name = info["name"]
                .as_str()
                .filter(|name| !name.is_empty() && name.len() <= 1024)
                .ok_or(ConnectorError::Response)?;
            Ok(ResourcePage {
                resources: vec![Resource {
                    id: folder.clone(),
                    name: name.into(),
                    kind: "folder".into(),
                    parent_id: None,
                }],
                next: (position + 1 < folders.len()).then(|| json!({"folder":position + 1})),
            })
        })
    }

    fn read<'life0, 'life1, 'life2, 'async_trait>(
        &'life0 self,
        context: &'life1 Context,
        cursor: &'life2 Value,
    ) -> Response<'async_trait, Page>
    where
        'life0: 'async_trait,
        'life1: 'async_trait,
        'life2: 'async_trait,
        Self: 'async_trait,
    {
        Box::pin(read_page(context, cursor))
    }

    fn changes(&self) -> Option<&dyn ChangeFeed> {
        Some(self)
    }
}

impl ChangeFeed for Dropbox {
    fn read_changes<'life0, 'life1, 'life2, 'async_trait>(
        &'life0 self,
        context: &'life1 Context,
        cursor: &'life2 Value,
    ) -> Response<'async_trait, Page>
    where
        'life0: 'async_trait,
        'life1: 'async_trait,
        'life2: 'async_trait,
        Self: 'async_trait,
    {
        Box::pin(read_page(context, cursor))
    }
}

/// Progress through the selected folders, in order. A finished run's cursor
/// returns to the first folder, where the next incremental run starts.
#[derive(Default, serde::Deserialize, serde::Serialize)]
#[serde(default, deny_unknown_fields)]
struct Cursor {
    container: usize,
    /// Dropbox's cursor within the current folder's inventory listing.
    page: String,
    /// For each read folder, the SHA-256 of its `list_folder` cursor, which
    /// continues with the folder's later changes. The broker holds the
    /// cursor itself, so every selected folder's feed fits the checkpoint
    /// however long Dropbox's cursors are. An inventory whose final cursor is
    /// too long for the broker to hold keeps none.
    feeds: Vec<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    held: Option<Held>,
}

/// Files from a page larger than a batch holds, read before the next page.
/// Dropbox treats a listing's `limit` as approximate.
#[derive(serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
struct Held {
    container: usize,
    files: Vec<Value>,
}

impl Cursor {
    fn parse(value: &Value, folders: &[String], complete_inventory: bool) -> Result<Self> {
        let cursor: Self =
            serde_json::from_value(value.clone()).map_err(|_| ConnectorError::CursorExpired)?;
        let consistent = if complete_inventory {
            cursor.feeds.len() == cursor.container || cursor.feeds.is_empty()
        } else {
            cursor.page.is_empty() && cursor.feeds.len() == folders.len()
        };
        if !consistent
            || cursor.container > folders.len()
            || cursor.container == folders.len() && !cursor.page.is_empty()
            || cursor.page.len() > MAX_LISTING_CURSOR
            || !cursor.feeds.iter().all(|feed| is_reference(feed))
            || cursor
                .held
                .as_ref()
                .is_some_and(|held| held.container >= folders.len() || held.files.is_empty())
        {
            return Err(ConnectorError::CursorExpired);
        }
        Ok(cursor)
    }

    /// Moves past a page. Dropbox publishes no cursor limit, but the catalog
    /// sends back, and the broker holds, at most `MAX_LISTING_CURSOR`: a
    /// finished folder's longer cursor leaves the inventory without feeds,
    /// and a longer cursor that would continue a listing or feed cannot be
    /// sent.
    fn advance(&mut self, complete_inventory: bool, next: &str, has_more: bool) -> Result<()> {
        let sendable = next.len() <= MAX_LISTING_CURSOR;
        if complete_inventory {
            if has_more && next == self.page {
                return Err(ConnectorError::IncompleteInventory);
            }
            if has_more && !sendable {
                return Err(ConnectorError::Response);
            }
            self.page = if has_more { next } else { "" }.to_owned();
            let feeds_kept = self.feeds.len() == self.container;
            if !has_more && feeds_kept {
                if sendable {
                    self.feeds.push(reference(next));
                } else {
                    self.feeds.clear();
                }
            }
        } else {
            if !sendable {
                return Err(ConnectorError::CursorExpired);
            }
            let next = reference(next);
            let feed = &mut self.feeds[self.container];
            if has_more && *feed == next {
                return Err(ConnectorError::Response);
            }
            *feed = next;
        }
        if !has_more {
            self.container += 1;
        }
        Ok(())
    }

    /// Checks that the runner can checkpoint the cursor. An incremental run
    /// without room cannot continue, and a new inventory replaces it.
    fn fit(&self, complete_inventory: bool) -> Result<()> {
        match (self.fits(), complete_inventory) {
            (true, _) => Ok(()),
            (false, true) => Err(ConnectorError::Response),
            (false, false) => Err(ConnectorError::CursorExpired),
        }
    }

    /// Whether the runner can checkpoint the cursor, which it stores under its
    /// version.
    fn fits(&self) -> bool {
        serde_json::to_vec(&json!({"version":CURSOR_VERSION,"value":self}))
            .is_ok_and(|checkpoint| checkpoint.len() <= MAX_CURSOR_BYTES)
    }
}

/// The SHA-256, in lowercase hexadecimal, by which the broker finds a
/// Dropbox cursor it holds.
fn reference(cursor: &str) -> String {
    format!("{:x}", Sha256::digest(cursor))
}

fn is_reference(value: &str) -> bool {
    value.len() == 64
        && value
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
}

/// Reads one page of an inventory or, for an incremental run, of changes; the
/// run's mode decides which provider operations it uses.
async fn read_page(context: &Context, value: &Value) -> Result<Page> {
    validate_context(context)?;
    let folders = context.scope.containers();
    let mut cursor = Cursor::parse(value, folders, context.complete_inventory)?;
    let Held {
        container,
        mut files,
    } = match cursor.held.take() {
        Some(held) => held,
        None => next_files(context, &mut cursor, folders).await?,
    };
    if files.len() > PAGE_SIZE {
        let rest = files.split_off(PAGE_SIZE);
        cursor.held = Some(Held {
            container,
            files: rest,
        });
    }
    let observed_at_ms = observed_now()?;
    let mut events = Vec::with_capacity(files.len() * 2);
    for entry in &files {
        events.extend(entry_events(context, &folders[container], entry, observed_at_ms).await?);
    }
    let complete = cursor.container == folders.len() && cursor.held.is_none();
    if complete {
        cursor.container = 0;
    }
    cursor.fit(context.complete_inventory)?;
    Ok(Page {
        cursor: serde_json::to_value(cursor).map_err(|_| ConnectorError::Response)?,
        events,
        complete,
    })
}

/// Continues a listing or change feed. Dropbox answers 409 for a cursor it
/// reset and for a folder that no longer exists; both need a new inventory.
async fn continue_listing(context: &Context, operation: &str, arguments: Value) -> Result<Value> {
    match request(context, operation, arguments).await {
        Err(ConnectorError::Transport(ClientError::Provider(failure)))
            if failure.provider_status == 409 =>
        {
            Err(ConnectorError::CursorExpired)
        }
        result => result,
    }
}

/// Reads pages until one has files, every folder is read or the read would
/// exceed its requests with the files' downloads, so that folders without
/// changes share one checkpoint.
async fn next_files(context: &Context, cursor: &mut Cursor, folders: &[String]) -> Result<Held> {
    for _ in 0..MAX_READ_REQUESTS - PAGE_SIZE {
        let container = cursor.container;
        let files = next_page(context, cursor, folders).await?;
        if !files.is_empty() || cursor.container == folders.len() {
            return Ok(Held { container, files });
        }
    }
    Ok(Held {
        container: cursor.container,
        files: vec![],
    })
}

/// Reads the current folder's next listing or change page, moves the cursor
/// past it and returns the page's files.
async fn next_page(
    context: &Context,
    cursor: &mut Cursor,
    folders: &[String],
) -> Result<Vec<Value>> {
    let Some(folder) = folders.get(cursor.container) else {
        return Ok(vec![]);
    };
    let listing = if !context.complete_inventory {
        continue_listing(
            context,
            "files.list_folder_changes_by_reference",
            json!({"folder":folder,"cursor_sha256":cursor.feeds[cursor.container]}),
        )
        .await?
    } else if cursor.page.is_empty() {
        let operation = if context.scope.includes_subfolders(folder) {
            "files.list_folder_recursive"
        } else {
            "files.list_folder"
        };
        request(context, operation, json!({"folder":folder})).await?
    } else {
        continue_listing(
            context,
            "files.list_folder_continue",
            json!({"cursor":cursor.page}),
        )
        .await?
    };
    let entries = listing["entries"]
        .as_array()
        .ok_or(ConnectorError::Response)?;
    let mut identities = HashSet::with_capacity(entries.len());
    let mut files = Vec::new();
    for entry in entries {
        match entry[".tag"].as_str() {
            // A deletion names only a path, and the file may have moved to a
            // folder whose changes were already read. The next complete
            // inventory withdraws what is gone.
            Some("deleted") if !context.complete_inventory => {}
            Some(tag @ ("file" | "folder")) => {
                if !identities.insert(entry_id(entry)?) {
                    return Err(ConnectorError::Response);
                }
                // A folder entry carries no content. A recursive listing
                // reports its files as entries of their own; otherwise they
                // are outside the selection.
                if tag == "file" {
                    files.push(compact(entry));
                }
            }
            _ => return Err(ConnectorError::Response),
        }
    }
    let has_more = listing["has_more"]
        .as_bool()
        .ok_or(ConnectorError::Response)?;
    let next = listing["cursor"]
        .as_str()
        .filter(|next| !next.is_empty())
        .ok_or(ConnectorError::Response)?;
    cursor.advance(context.complete_inventory, next, has_more)?;
    Ok(files)
}

fn entry_id(entry: &Value) -> Result<&str> {
    entry["id"]
        .as_str()
        .filter(|id| dropbox_id(id, "id:"))
        .ok_or(ConnectorError::Response)
}

/// The fields a file's events read, so that listed and held files stay small.
fn compact(entry: &Value) -> Value {
    [
        "id",
        "name",
        "content_hash",
        "server_modified",
        "size",
        "is_downloadable",
    ]
    .into_iter()
    .filter_map(|key| Some((key.to_owned(), entry.get(key)?.clone())))
    .collect()
}

async fn entry_events(
    context: &Context,
    folder: &str,
    entry: &Value,
    observed_at_ms: i64,
) -> Result<Vec<ConnectorEvent>> {
    let id = entry_id(entry)?;
    let name = entry["name"]
        .as_str()
        .filter(|name| !name.is_empty() && name.len() <= 1024)
        .ok_or(ConnectorError::Response)?;
    let content_tag = entry["content_hash"]
        .as_str()
        .filter(|hash| hash.len() == 64 && hash.bytes().all(|byte| byte.is_ascii_hexdigit()))
        .ok_or(ConnectorError::Response)?;
    let modified = entry["server_modified"]
        .as_str()
        .ok_or(ConnectorError::Response)?;
    let file = File {
        provider: "dropbox",
        representation: REPRESENTATION,
        originals: None,
        container: folder,
        folder: "",
        id,
        name,
        mime_type: None,
        content_tag,
        size: entry["size"].as_u64(),
        created_at_ms: None,
        modified_at_ms: timestamp_ms(modified)?,
        url: None,
    };
    let downloadable = entry["is_downloadable"] != false;
    file_events(context, &file, observed_at_ms, |read| async move {
        if !downloadable {
            return Ok(Fetched::Skipped("unsupported"));
        }
        let arg = json!({"path":id}).to_string();
        fetch_text(
            context,
            "files.download",
            json!({"arg":arg}),
            read.max_bytes(),
        )
        .await
    })
    .await
}
