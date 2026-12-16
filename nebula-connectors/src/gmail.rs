use std::collections::HashSet;

use base64::{
    Engine, alphabet,
    engine::{DecodePaddingMode, GeneralPurpose, GeneralPurposeConfig},
};
use nebula_connector_sdk::{
    ChangeFeed, ClientError, Connector, ConnectorError, Context, Page, Specification,
    client::ProviderFailureCode,
    connector::{Capabilities, Resource, ResourcePage, stable_id},
    protocol::{ConnectorEvent, ItemMetadata},
    scope::{Recursion, Selection},
};
use serde_json::{Value, json};

use crate::{
    common::{
        Cursor, MAX_METADATA_STRING_BYTES, Response, Result, broker_read, observed_now, request,
        within,
    },
    google::{validate_account, validate_context},
};

/// Messages per inventory page, and changed messages per incremental page.
/// Each message costs two events and up to `MAX_TEXT_BYTES`
/// of content, so four keep a page within the runner's 1 MiB batch.
const PAGE_SIZE: usize = 4;
/// History records requested per page, from most to fewest. One history
/// record can name every message in a thread, so a page too large for the
/// broker is read again with fewer.
const HISTORY_PAGE_SIZES: [usize; 3] = [PAGE_SIZE, 2, 1];
const MAX_TEXT_BYTES: usize = 96 << 10;
/// JSON escaping can grow text; larger encodings are skipped, not batched.
const MAX_ENCODED_TEXT: usize = 200 << 10;
/// Attachments and nesting deeper than this are not searched for body text.
const MAX_PART_DEPTH: usize = 8;
const REPRESENTATION: &str = "gmail-message-v1";
const CONTENT_TYPE: &str = "message/rfc822";

/// Gmail encodes part bodies as base64url, with or without padding.
const BODY: GeneralPurpose = GeneralPurpose::new(
    &alphabet::URL_SAFE,
    GeneralPurposeConfig::new().with_decode_padding_mode(DecodePaddingMode::Indifferent),
);

/// Managed Gmail label inventories: every message carrying a selected label.
/// A message's text is its plain body, or its HTML body when it has no plain
/// one, behind its subject, sender, recipients and date. Attachments are not
/// read until file transfer exists. Incremental runs read each selected
/// label's history after the mailbox history ID recorded when the previous
/// run began.
pub struct Gmail;

impl Connector for Gmail {
    fn specification(&self) -> Specification {
        Specification {
            provider: "gmail".into(),
            version: env!("CARGO_PKG_VERSION").into(),
            cursor_version: 2,
            config_schema: json!({"type":"object","properties":{},"additionalProperties":false}),
            capabilities: Capabilities {
                managed: true,
                permissions: false,
                original_files: false,
                supported_filters: ["container", "created_at", "modified_at"]
                    .map(str::to_owned)
                    .into(),
                recursion: Recursion::Never,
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
            validate_account(context)?;
            let profile = request(context, "users.getProfile", json!({})).await?;
            profile["emailAddress"]
                .as_str()
                .filter(|address| !address.is_empty())
                .ok_or(ConnectorError::Response)?;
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
            validate_account(context)?;
            #[derive(Default, serde::Deserialize)]
            #[serde(deny_unknown_fields)]
            struct Discovery {
                #[serde(default)]
                label: usize,
            }
            let position: Discovery = serde_json::from_value(cursor.cloned().unwrap_or(json!({})))
                .map_err(|_| ConnectorError::CursorExpired)?;
            let labels = context.scope.containers();
            let label = labels
                .get(position.label)
                .ok_or(ConnectorError::CursorExpired)?;
            let info = request(context, "users.labels.get", json!({"label":label})).await?;
            if info["id"].as_str() != Some(label.as_str()) {
                return Err(ConnectorError::Response);
            }
            let name = info["name"]
                .as_str()
                .filter(|name| !name.is_empty() && name.len() <= 1024)
                .ok_or(ConnectorError::Response)?;
            Ok(ResourcePage {
                resources: vec![Resource {
                    id: label.clone(),
                    name: name.into(),
                    kind: "label".into(),
                    parent_id: None,
                }],
                next: (position.label + 1 < labels.len())
                    .then(|| json!({"label":position.label + 1})),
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
        Box::pin(read(context, cursor))
    }

    fn changes(&self) -> Option<&dyn ChangeFeed> {
        Some(self)
    }
}

impl ChangeFeed for Gmail {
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
        Box::pin(read_changes(context, cursor))
    }
}

/// Gmail message IDs are hexadecimal.
fn message_id(value: &str) -> bool {
    (1..=64).contains(&value.len()) && value.bytes().all(|byte| byte.is_ascii_alphanumeric())
}

/// Gmail history IDs are unsigned 64-bit integers.
fn history_id(value: &str) -> bool {
    (1..=20).contains(&value.len()) && value.bytes().all(|byte| byte.is_ascii_digit())
}

/// A run's place: the label and provider page it reads, and the mailbox
/// history IDs that bound incremental runs.
#[derive(Default, serde::Deserialize, serde::Serialize)]
#[serde(default, deny_unknown_fields)]
struct Position {
    labels: Cursor,
    /// Changes already emitted from the current history page.
    change: usize,
    /// The records requested for the current history page while some of its
    /// changes remain, so that reading it again returns the same records.
    records: usize,
    /// The history ID an incremental run reads after; empty once it ends.
    since: String,
    /// The mailbox's history ID when this run began, which the next
    /// incremental run reads after.
    history: String,
}

impl Position {
    fn parse(value: &Value, labels: usize, complete_inventory: bool) -> Result<Self> {
        let position: Self =
            serde_json::from_value(value.clone()).map_err(|_| ConnectorError::CursorExpired)?;
        position.labels.within(labels)?;
        let recorded = !position.history.is_empty();
        let fresh = position.labels.container == 0 && position.labels.page.is_empty();
        let valid = [&position.since, &position.history]
            .iter()
            .all(|id| id.is_empty() || history_id(id))
            && if position.change == 0 {
                position.records == 0
            } else {
                HISTORY_PAGE_SIZES.contains(&position.records)
            }
            && match (complete_inventory, position.since.is_empty()) {
                (true, true) => position.change == 0 && (recorded || fresh),
                (true, false) => false,
                (false, true) => {
                    recorded && position.change == 0 && position.labels.container == labels
                }
                (false, false) => recorded && position.labels.container < labels,
            };
        if !valid {
            return Err(ConnectorError::CursorExpired);
        }
        Ok(position)
    }
}

async fn read(context: &Context, value: &Value) -> Result<Page> {
    validate_context(context)?;
    let labels = context.scope.containers();
    let mut position = Position::parse(value, labels.len(), true)?;
    if position.history.is_empty() {
        position.history = mailbox_history(context).await?;
    }
    inventory_page(context, labels, position).await
}

async fn read_changes(context: &Context, value: &Value) -> Result<Page> {
    validate_account(context)?;
    let labels = context.scope.containers();
    let mut position = Position::parse(value, labels.len(), false)?;
    if position.since.is_empty() {
        position = Position {
            since: position.history,
            history: mailbox_history(context).await?,
            ..Position::default()
        };
    }
    history_page(context, labels, position).await
}

/// The mailbox's current history ID, recorded before a run reads anything so
/// that the next incremental run sees every later change.
async fn mailbox_history(context: &Context) -> Result<String> {
    let profile = request(context, "users.getProfile", json!({})).await?;
    profile["historyId"]
        .as_str()
        .filter(|id| history_id(id))
        .map(str::to_owned)
        .ok_or(ConnectorError::Response)
}

async fn inventory_page(
    context: &Context,
    labels: &[String],
    mut position: Position,
) -> Result<Page> {
    let Some(label) = labels.get(position.labels.container) else {
        return page(position, vec![], true);
    };
    let mut arguments = json!({"label":label,"maxResults":PAGE_SIZE.to_string()});
    if !position.labels.page.is_empty() {
        arguments["pageToken"] = position.labels.page.clone().into();
    }
    let listing = request(context, "users.messages.list", arguments).await?;
    let messages = match listing.get("messages") {
        None => vec![],
        Some(Value::Array(messages)) => messages.clone(),
        _ => return Err(ConnectorError::Response),
    };
    if messages.len() > PAGE_SIZE {
        return Err(ConnectorError::Response);
    }
    let observed_at_ms = observed_now()?;
    let mut events = Vec::with_capacity(messages.len() * 2);
    let mut identities = HashSet::with_capacity(messages.len());
    for message in &messages {
        let id = message["id"]
            .as_str()
            .filter(|id| message_id(id))
            .ok_or(ConnectorError::Response)?;
        if !identities.insert(id.to_owned()) {
            return Err(ConnectorError::Response);
        }
        let message = read_message(context, id).await?;
        events.extend(message_events(context, label, id, message, observed_at_ms)?);
    }
    position.labels.advance(listing.get("nextPageToken"))?;
    let complete = position.labels.container == labels.len();
    page(position, events, complete)
}

/// Reads one page of a selected label's history and emits up to `PAGE_SIZE`
/// of the messages it changed, reading the page again for any it holds beyond
/// those.
async fn history_page(
    context: &Context,
    labels: &[String],
    mut position: Position,
) -> Result<Page> {
    let label = labels
        .get(position.labels.container)
        .ok_or(ConnectorError::Response)?;
    let listing = read_history(context, label, &mut position).await?;
    let changes = changes(&listing, label, position.records)?;
    let start = position.change.min(changes.len());
    let end = changes.len().min(start + PAGE_SIZE);
    let observed_at_ms = observed_now()?;
    let mut events = Vec::with_capacity((end - start) * 2);
    for (id, change) in &changes[start..end] {
        events.extend(change_events(context, labels, label, id, *change, observed_at_ms).await?);
    }
    position.change = end;
    if end == changes.len() {
        position.change = 0;
        position.records = 0;
        position.labels.advance(listing.get("nextPageToken"))?;
    }
    let complete = position.labels.container == labels.len();
    if complete {
        position.since.clear();
    }
    page(position, events, complete)
}

/// Reads the current page of a label's history, with fewer records while the
/// response is too large for the broker. Gmail answers 404 for history it no
/// longer keeps; that, or a single record too large to read, leaves only a
/// complete inventory. A failure the broker would retry, including a quota
/// 403, fails the run before its page is accepted.
async fn read_history(context: &Context, label: &str, position: &mut Position) -> Result<Value> {
    let largest = if position.records == 0 {
        HISTORY_PAGE_SIZES[0]
    } else {
        position.records
    };
    for records in HISTORY_PAGE_SIZES
        .into_iter()
        .filter(|&records| records <= largest)
    {
        let mut arguments = json!({"label":label,"startHistoryId":position.since,
            "maxResults":records.to_string()});
        if !position.labels.page.is_empty() {
            arguments["pageToken"] = position.labels.page.clone().into();
        }
        match broker_read(context, "users.history.list", arguments).await {
            Ok(response) => {
                position.records = records;
                return Ok(response.body);
            }
            Err(ClientError::Provider(failure)) if failure.retryable => {
                return Err(ClientError::Provider(failure).into());
            }
            Err(ClientError::Provider(failure))
                if matches!(failure.code, ProviderFailureCode::ResponseLimit) => {}
            Err(ClientError::Provider(failure)) if failure.provider_status == 404 => {
                return Err(ConnectorError::CursorExpired);
            }
            Err(ClientError::Provider(failure)) if matches!(failure.provider_status, 401 | 403) => {
                return Err(ConnectorError::Permission);
            }
            Err(error) => return Err(error.into()),
        }
    }
    Err(ConnectorError::CursorExpired)
}

fn page(position: Position, events: Vec<ConnectorEvent>, complete: bool) -> Result<Page> {
    Ok(Page {
        cursor: serde_json::to_value(position).map_err(|_| ConnectorError::Response)?,
        events,
        complete,
    })
}

/// What a history record means for a message in a label's inventory.
#[derive(Clone, Copy, PartialEq)]
enum Change {
    /// Added, or its label, Trash or Spam membership changed, so its place
    /// depends on its current labels.
    Touched,
    Deleted,
}

/// The messages a history page may move into or out of the label's
/// inventory, once each in the order first changed. Deletion is final.
fn changes(listing: &Value, label: &str, requested: usize) -> Result<Vec<(String, Change)>> {
    let records = match listing.get("history") {
        None => return Ok(vec![]),
        Some(Value::Array(records)) if records.len() <= requested => records,
        _ => return Err(ConnectorError::Response),
    };
    let mut changes: Vec<(String, Change)> = vec![];
    for record in records {
        for (field, change, relabeled) in [
            ("messagesAdded", Change::Touched, false),
            ("labelsAdded", Change::Touched, true),
            ("labelsRemoved", Change::Touched, true),
            ("messagesDeleted", Change::Deleted, false),
        ] {
            let entries = match record.get(field) {
                None => continue,
                Some(Value::Array(entries)) => entries,
                _ => return Err(ConnectorError::Response),
            };
            for entry in entries {
                let id = entry["message"]["id"]
                    .as_str()
                    .filter(|id| message_id(id))
                    .ok_or(ConnectorError::Response)?;
                let moved = !relabeled
                    || entry["labelIds"]
                        .as_array()
                        .ok_or(ConnectorError::Response)?
                        .iter()
                        .filter_map(Value::as_str)
                        .any(|changed| [label, "TRASH", "SPAM"].contains(&changed));
                if !moved {
                    continue;
                }
                match changes.iter_mut().find(|(seen, _)| seen == id) {
                    Some(seen) if change == Change::Deleted => seen.1 = change,
                    Some(_) => {}
                    None => changes.push((id.to_owned(), change)),
                }
            }
        }
    }
    Ok(changes)
}

/// Where a changed message stands against the selected labels.
enum Membership {
    Label,
    OtherLabel,
    Gone(&'static str),
}

/// Label listings leave out Trash and Spam, so they are outside every label
/// inventory.
fn membership(message: &Value, labels: &[String], label: &str) -> Result<Membership> {
    let carried = match message.get("labelIds") {
        None => vec![],
        Some(Value::Array(ids)) => ids
            .iter()
            .map(|id| id.as_str().ok_or(ConnectorError::Response))
            .collect::<Result<Vec<_>>>()?,
        _ => return Err(ConnectorError::Response),
    };
    let carries = |id: &str| carried.contains(&id);
    Ok(if carries("TRASH") {
        Membership::Gone("provider_trash")
    } else if carries("SPAM") {
        Membership::Gone("scope_filter_exit")
    } else if carries(label) {
        Membership::Label
    } else if labels.iter().any(|selected| carries(selected)) {
        Membership::OtherLabel
    } else {
        Membership::Gone("scope_filter_exit")
    })
}

/// A changed message gets the inventory's events while it carries the label,
/// none while another selected label holds it, and a withdrawal once it is
/// deleted or leaves every inventory. A message that cannot be read is
/// observed as the inventory observes it.
async fn change_events(
    context: &Context,
    labels: &[String],
    label: &str,
    id: &str,
    change: Change,
    observed_at_ms: i64,
) -> Result<Vec<ConnectorEvent>> {
    let message = match change {
        Change::Deleted => return withdrawal(context, id, "source_deleted", observed_at_ms),
        Change::Touched => read_message(context, id).await?,
    };
    let membership = match &message {
        Ok(message) => membership(message, labels, label)?,
        Err(Fetched::Failed(UNAVAILABLE)) => Membership::Gone("source_deleted"),
        Err(_) => Membership::Label,
    };
    match membership {
        Membership::Label => message_events(context, label, id, message, observed_at_ms),
        Membership::OtherLabel => Ok(vec![]),
        Membership::Gone(evidence) => withdrawal(context, id, evidence, observed_at_ms),
    }
}

fn withdrawal(
    context: &Context,
    id: &str,
    evidence: &str,
    observed_at_ms: i64,
) -> Result<Vec<ConnectorEvent>> {
    let change_id = stable_id(
        "gmail-change-v1",
        &[observation_id(context, id).as_bytes(), b"withdraw"],
    );
    let event = json!({"type":"withdraw","change_id":change_id,"source":source(context, id),
        "observed_at_ms":observed_at_ms,"evidence":evidence});
    Ok(vec![
        serde_json::from_value(event).map_err(|_| ConnectorError::Response)?,
    ])
}

fn source(context: &Context, id: &str) -> Value {
    json!({"authority":context.authority,"object_id":id,"revision":revision(id),
        "url":format!("https://mail.google.com/mail/#all/{id}")})
}

/// Gmail messages do not change, so a message's revision is its ID.
fn revision(id: &str) -> String {
    stable_id(REPRESENTATION, &[id.as_bytes()])
}

/// This run's observation of a message in the batch being built.
fn observation_id(context: &Context, id: &str) -> String {
    stable_id(
        "gmail-observation-v1",
        &[
            context.run.scan_id.as_bytes(),
            context.run.id.as_bytes(),
            &context.run.fence.to_be_bytes(),
            &context.run.next_sequence.to_be_bytes(),
            context.authority.as_bytes(),
            id.as_bytes(),
            revision(id).as_bytes(),
        ],
    )
}

/// A message's body text, found in its first plain and first HTML parts that
/// are not attachments.
#[derive(Default)]
struct Bodies {
    plain: Option<String>,
    html: Option<String>,
}

fn collect_bodies(part: &Value, depth: usize, bodies: &mut Bodies) -> Result<()> {
    if depth > MAX_PART_DEPTH
        || part["filename"]
            .as_str()
            .is_some_and(|name| !name.is_empty())
    {
        return Ok(());
    }
    let slot = match part["mimeType"].as_str() {
        Some("text/plain") => Some(&mut bodies.plain),
        Some("text/html") => Some(&mut bodies.html),
        _ => None,
    };
    if let (Some(slot), Some(data)) = (slot, part["body"]["data"].as_str())
        && slot.is_none()
    {
        let bytes = BODY.decode(data).map_err(|_| ConnectorError::Response)?;
        *slot = String::from_utf8(bytes).ok();
    }
    if let Some(parts) = part["parts"].as_array() {
        for child in parts {
            collect_bodies(child, depth + 1, bodies)?;
        }
    }
    Ok(())
}

fn header<'a>(payload: &'a Value, name: &str) -> &'a str {
    payload["headers"]
        .as_array()
        .and_then(|headers| {
            headers.iter().find(|header| {
                header["name"]
                    .as_str()
                    .is_some_and(|found| found.eq_ignore_ascii_case(name))
            })
        })
        .and_then(|header| header["value"].as_str())
        .unwrap_or_default()
}

/// What reading a selected message produced: its text, or why it has none.
enum Fetched {
    Text {
        text: String,
        media_type: &'static str,
    },
    Skipped(&'static str),
    Failed(&'static str),
}

/// The failure reason of a message that no longer exists.
const UNAVAILABLE: &str = "unavailable";

/// Reads a message in full, or the outcome that explains why it cannot be
/// read. Gmail refuses a message with 403 for quota limits, which the broker
/// marks retryable unless they last the day, and when the account loses
/// access, which the listings report as a permission failure. An incremental
/// run fails rather than move past a retryable failure or any 403, because
/// the next incremental run would not see the change again. A complete
/// inventory records a retryable failure as `fetch_failed` and another 403 as
/// `access_denied`.
async fn read_message(context: &Context, id: &str) -> Result<std::result::Result<Value, Fetched>> {
    match broker_read(
        context,
        "users.messages.get",
        json!({"message":id,"format":"full"}),
    )
    .await
    {
        Ok(response) if response.body["id"].as_str() == Some(id) => Ok(Ok(response.body)),
        Ok(_) => Err(ConnectorError::Response),
        Err(ClientError::Provider(failure))
            if !context.complete_inventory
                && (failure.retryable || failure.provider_status == 403) =>
        {
            Err(ClientError::Provider(failure).into())
        }
        Err(ClientError::Provider(failure)) if failure.retryable => {
            Ok(Err(Fetched::Failed("fetch_failed")))
        }
        Err(ClientError::Provider(failure)) => {
            Ok(Err(match (failure.code, failure.provider_status) {
                (ProviderFailureCode::ResponseLimit, _) => Fetched::Skipped("unsupported"),
                (_, 401) => return Err(ConnectorError::Permission),
                (_, 403) => Fetched::Failed("access_denied"),
                (_, 404) => Fetched::Failed(UNAVAILABLE),
                _ => Fetched::Failed("fetch_failed"),
            }))
        }
        Err(error) => Err(error.into()),
    }
}

fn message_events(
    context: &Context,
    label: &str,
    id: &str,
    message: std::result::Result<Value, Fetched>,
    observed_at_ms: i64,
) -> Result<Vec<ConnectorEvent>> {
    let source = source(context, id);
    let mut metadata =
        json!({"container_id":label,"path":format!("{label}/{id}"),"content_type":CONTENT_TYPE});
    let mut subject = String::new();
    let fetched = match message {
        Err(fetched) => fetched,
        Ok(message) => {
            let sent: i64 = message["internalDate"]
                .as_str()
                .and_then(|date| date.parse().ok())
                .filter(|date| (0..=9_007_199_254_740_991).contains(date))
                .ok_or(ConnectorError::Response)?;
            metadata["created_at_ms"] = sent.into();
            metadata["modified_at_ms"] = sent.into();
            if let Some(size) = message["sizeEstimate"].as_u64() {
                metadata["byte_length"] = size.into();
            }
            let payload = &message["payload"];
            subject = within(header(payload, "Subject"), MAX_METADATA_STRING_BYTES).to_owned();
            let mut bodies = Bodies::default();
            collect_bodies(payload, 0, &mut bodies)?;
            let (body, media_type) = match (bodies.plain, bodies.html) {
                (Some(plain), _) => (plain, "text/plain"),
                (None, Some(html)) => (html, "text/html"),
                (None, None) => (String::new(), "text/plain"),
            };
            let text = if media_type == "text/plain" {
                format!(
                    "Subject: {subject}\nFrom: {}\nTo: {}\nDate: {}\n\n{body}",
                    header(payload, "From"),
                    header(payload, "To"),
                    header(payload, "Date")
                )
            } else {
                body.clone()
            };
            if body.trim().is_empty() {
                Fetched::Skipped("empty")
            } else if body.len() > MAX_TEXT_BYTES
                || serde_json::to_string(&text)
                    .map_err(|_| ConnectorError::Response)?
                    .len()
                    > MAX_ENCODED_TEXT
            {
                Fetched::Skipped("unsupported")
            } else {
                Fetched::Text { text, media_type }
            }
        }
    };
    let metadata: ItemMetadata =
        serde_json::from_value(metadata).map_err(|_| ConnectorError::Response)?;
    let selection = context.scope.select(&metadata);
    let observation_id = observation_id(context, id);
    let (outcome, reason) = match (&fetched, selection) {
        (_, Selection::Excluded) => ("skipped", selection.reason()),
        (_, Selection::MissingMetadata) => ("failed", selection.reason()),
        (Fetched::Text { .. }, _) => ("fetched", "in_scope"),
        (Fetched::Skipped(reason), _) => ("skipped", *reason),
        (Fetched::Failed(reason), _) => ("failed", *reason),
    };
    let mut events = vec![
        json!({"type":"item_observed","observation_id":observation_id,
        "scan_id":context.run.scan_id,"source":source,"observed_at_ms":observed_at_ms,
        "metadata":metadata,"selection":selection.selection(),"outcome":outcome,"reason":reason}),
    ];
    if selection == Selection::Selected {
        let kind = if outcome == "fetched" {
            "upsert"
        } else {
            "presence"
        };
        let mut change = json!({"type":kind,"change_id":stable_id("gmail-change-v1", &[observation_id.as_bytes(),kind.as_bytes()]),
            "observation_id":observation_id,"source":source,"observed_at_ms":observed_at_ms});
        if let Fetched::Text { text, media_type } = fetched {
            change["permissions"] = json!({"state":"unavailable"});
            change["metadata"] =
                json!({"provider":"gmail","message_id":id,"label_id":label,"subject":subject});
            change["content"] = json!({"kind":"text","text":text,"media_type":media_type,
                "representation_version":REPRESENTATION});
        }
        events.push(change);
    }
    events
        .into_iter()
        .map(|event| serde_json::from_value(event).map_err(|_| ConnectorError::Response))
        .collect()
}
