use std::collections::HashSet;

use nebula_connector_sdk::{
    ClientError, Connector, ConnectorError, Context, Page, Specification,
    client::{ProtocolLimits, ProviderFailure, ProviderFailureCode},
    connector::{Capabilities, Resource, ResourcePage, stable_id},
    protocol::{ConnectorEvent, ItemMetadata},
    scope::{Recursion, Selection},
    validation::{MAX_BATCH_BYTES, MAX_CURSOR_BYTES},
};
use serde_json::{Value, json};

use crate::{
    common::{Cursor, Response, Result, broker_read_unless, observed_now, request},
    graph::{check_account, graph_id, graph_time, next_page, page_arguments, validate_context},
};

/// Messages asked for in one listing. Each costs two events, and the runner
/// keeps two of a batch's events for itself.
const PAGE_SIZE: usize = 48;
const _: () = assert!(PAGE_SIZE * 2 <= ProtocolLimits::V1.max_batch_events - 2);
/// Encoded events one page may hold: the runner's batch less its largest
/// checkpoint and its envelope.
const PAGE_EVENT_BYTES: usize = MAX_BATCH_BYTES - MAX_CURSOR_BYTES - 1024;
/// What a listing is sized to return: half the catalog's response limit,
/// which leaves room for a page whose messages are larger than the last one's.
const LISTING_TARGET_BYTES: usize = 1 << 20;
const MAX_TEXT_BYTES: usize = 96 << 10;
const MAX_ENCODED_TEXT: usize = 200 << 10;
const REPRESENTATION: &str = "outlook-message-v1";
const CONTENT_TYPE: &str = "message/rfc822";
const FIELDS: &str =
    "id,subject,from,toRecipients,receivedDateTime,lastModifiedDateTime,changeKey,body,webLink";
const FIELDS_WITHOUT_BODY: &str =
    "id,subject,from,toRecipients,receivedDateTime,lastModifiedDateTime,changeKey,webLink";

/// Managed Outlook mail folder inventories: every message in a selected
/// folder, as its plain text body behind its subject, sender, recipients and
/// date. Bodies arrive in the folder listing, so a message costs no request
/// of its own. Attachments are not read until file transfer exists.
pub struct Outlook;

impl Connector for Outlook {
    fn specification(&self) -> Specification {
        Specification {
            provider: "outlook".into(),
            version: env!("CARGO_PKG_VERSION").into(),
            cursor_version: 1,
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
        Box::pin(check_account(context))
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
            let info = request(
                context,
                "mailFolders.get",
                json!({"folder":folder,"select":"id,displayName"}),
            )
            .await?;
            let name = info["displayName"]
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
        Box::pin(read(context, cursor))
    }
}

/// Where a scan stands: the folder, Graph's page within it, how many messages
/// to ask that page for when fewer than a full page fit, and the last message
/// of that page an accepted batch already holds.
#[derive(Default, serde::Deserialize, serde::Serialize)]
#[serde(default, deny_unknown_fields)]
struct Position {
    container: usize,
    page: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    top: Option<usize>,
    #[serde(skip_serializing_if = "String::is_empty")]
    after: String,
}

impl Position {
    fn parse(value: &Value, folders: usize) -> Result<Self> {
        let position: Self =
            serde_json::from_value(value.clone()).map_err(|_| ConnectorError::CursorExpired)?;
        let within_page = position.top.is_some() || !position.after.is_empty();
        if position.container > folders
            || position.page.len() > 4096
            || position.container == folders && (!position.page.is_empty() || within_page)
            || position
                .top
                .is_some_and(|top| !(1..PAGE_SIZE).contains(&top))
            || !position.after.is_empty() && !graph_id(&position.after)
        {
            return Err(ConnectorError::CursorExpired);
        }
        Ok(position)
    }

    fn top(&self) -> usize {
        self.top.unwrap_or(PAGE_SIZE)
    }

    /// Moves to Graph's next page, or to the next folder after the last one,
    /// asking for `top` messages while the folder lasts.
    fn advance(&mut self, next: Option<&Value>, top: usize) -> Result<()> {
        let mut cursor = Cursor {
            container: self.container,
            page: std::mem::take(&mut self.page),
        };
        cursor.advance(next)?;
        *self = Self {
            top: Some(top).filter(|top| *top < PAGE_SIZE && cursor.container == self.container),
            container: cursor.container,
            page: cursor.page,
            after: String::new(),
        };
        Ok(())
    }
}

/// Why a message came back without its body.
#[derive(Clone, Copy)]
enum Unreadable {
    OverResponseLimit,
    Failed,
}

struct Listing {
    body: Value,
    bytes: usize,
    /// The most the folder's next page may ask for.
    largest_next: usize,
    unreadable: Option<Unreadable>,
}

async fn read(context: &Context, value: &Value) -> Result<Page> {
    validate_context(context)?;
    let folders = context.scope.containers();
    let mut position = Position::parse(value, folders.len())?;
    let Some(folder) = folders.get(position.container) else {
        return page(position, vec![], true);
    };
    let listing = list(context, folder, &mut position).await?;
    let messages = listing.body["value"]
        .as_array()
        .ok_or(ConnectorError::Response)?;
    if messages.len() > position.top() {
        return Err(ConnectorError::Response);
    }
    let mut identities = HashSet::with_capacity(messages.len());
    for message in messages {
        let id = message["id"]
            .as_str()
            .filter(|id| graph_id(id))
            .ok_or(ConnectorError::Response)?;
        if !identities.insert(id) {
            return Err(ConnectorError::Response);
        }
    }
    let resumed = unread_from(messages, &position.after);
    let observed_at_ms = observed_now()?;
    let mut events = Vec::new();
    let mut bytes = 0;
    let mut read = resumed;
    for message in &messages[resumed..] {
        let next = message_events(context, folder, message, listing.unreadable, observed_at_ms)?;
        let size = serde_json::to_vec(&next)
            .map_err(|_| ConnectorError::Response)?
            .len();
        if bytes + size > PAGE_EVENT_BYTES {
            break;
        }
        bytes += size;
        events.extend(next);
        read += 1;
    }
    if read == messages.len() {
        let fitting = fitting(messages.len(), listing.bytes, read - resumed, bytes);
        position.advance(
            next_page(&listing.body)?.as_ref(),
            fitting.min(listing.largest_next),
        )?;
    } else if read > resumed {
        position.after = messages[read - 1]["id"]
            .as_str()
            .unwrap_or_default()
            .to_owned();
    } else {
        return Err(ConnectorError::Response);
    }
    let complete = position.container == folders.len();
    page(position, events, complete)
}

/// The first message of a listed page that no accepted batch holds yet. A page
/// that changed and no longer holds the last message read is taken from its
/// start: repeating a message is harmless, and passing one over would withdraw
/// it at the scan's seal.
fn unread_from(messages: &[Value], after: &str) -> usize {
    messages
        .iter()
        .position(|message| message["id"] == after)
        .map_or(0, |last| last + 1)
}

/// Lists the page a position names, with message bodies. A page the broker
/// cannot return, because it is over the response limit or Graph fails on it,
/// is asked for again at half the size. A single message that still cannot be
/// returned is listed without its body, to be observed as skipped or failed.
///
/// A size above one is asked once: the next size down is its second attempt.
/// Only a single message gets the attempts every read gets, since a failure
/// that passes would otherwise cost the message its text for this scan.
///
/// After a page had to shrink the next one grows no further, so the search
/// for one unreadable message halves each time instead of starting over.
async fn list(context: &Context, folder: &str, position: &mut Position) -> Result<Listing> {
    let mut largest_next = PAGE_SIZE;
    loop {
        let top = position.top();
        let arguments = listing_arguments(folder, FIELDS, position)?;
        let halved_instead = |error: &ClientError| {
            top > 1
                && matches!(error, ClientError::Provider(failure) if smaller_page_may_succeed(failure))
        };
        let failure =
            match broker_read_unless(context, "messages.list", arguments, None, halved_instead)
                .await
            {
                Ok(response) => {
                    return Ok(Listing {
                        bytes: usize::try_from(response.byte_length).unwrap_or(usize::MAX),
                        body: response.body,
                        largest_next,
                        unreadable: None,
                    });
                }
                Err(ClientError::Provider(failure)) if smaller_page_may_succeed(&failure) => {
                    failure
                }
                Err(ClientError::Provider(failure))
                    if !failure.retryable && matches!(failure.provider_status, 401 | 403 | 404) =>
                {
                    return Err(ConnectorError::Permission);
                }
                Err(error) => return Err(error.into()),
            };
        if top > 1 {
            largest_next = top / 2;
            position.top = Some(largest_next);
            continue;
        }
        let arguments = listing_arguments(folder, FIELDS_WITHOUT_BODY, position)?;
        return Ok(Listing {
            body: request(context, "messages.list", arguments).await?,
            bytes: 0,
            largest_next: 1,
            unreadable: Some(match failure.code {
                ProviderFailureCode::ResponseLimit => Unreadable::OverResponseLimit,
                _ => Unreadable::Failed,
            }),
        });
    }
}

/// How many messages to ask the next page for: as many as fill one batch at
/// the encoded size of the ones just sent, and no more than a listing is
/// sized to return at the size they were listed in.
fn fitting(listed: usize, listed_bytes: usize, sent: usize, sent_bytes: usize) -> usize {
    let within = |budget: usize, messages: usize, bytes: usize| match (messages, bytes) {
        (0, _) | (_, 0) => PAGE_SIZE,
        _ => budget.saturating_mul(messages) / bytes,
    };
    within(PAGE_EVENT_BYTES, sent, sent_bytes)
        .min(within(LISTING_TARGET_BYTES, listed, listed_bytes))
        .clamp(1, PAGE_SIZE)
}

fn listing_arguments(folder: &str, select: &str, position: &Position) -> Result<Value> {
    let mut arguments = json!({"folder":folder,"select":select,"top":position.top().to_string()});
    page_arguments(&position.page, &mut arguments)?;
    Ok(arguments)
}

/// Whether fewer messages could avoid a listing's failure: a response over
/// the limit, one that did not arrive whole, or a Graph server error that
/// names no time to wait.
fn smaller_page_may_succeed(failure: &ProviderFailure) -> bool {
    match failure.code {
        ProviderFailureCode::ResponseLimit
        | ProviderFailureCode::ResponseIncomplete
        | ProviderFailureCode::TransportFailed => true,
        ProviderFailureCode::ProviderRejected => {
            failure.provider_status >= 500 && failure.retry_after_seconds == 0
        }
        _ => false,
    }
}

fn page(position: Position, events: Vec<ConnectorEvent>, complete: bool) -> Result<Page> {
    Ok(Page {
        cursor: serde_json::to_value(position).map_err(|_| ConnectorError::Response)?,
        events,
        complete,
    })
}

fn address(value: &Value) -> String {
    let address = &value["emailAddress"];
    match (address["name"].as_str(), address["address"].as_str()) {
        (Some(name), Some(email)) if !name.is_empty() => format!("{name} <{email}>"),
        (_, Some(email)) => email.to_owned(),
        _ => String::new(),
    }
}

enum Fetched {
    Text(String),
    Skipped(&'static str),
    Failed(&'static str),
}

fn message_events(
    context: &Context,
    folder: &str,
    message: &Value,
    unreadable: Option<Unreadable>,
    observed_at_ms: i64,
) -> Result<Vec<ConnectorEvent>> {
    let id = message["id"].as_str().ok_or(ConnectorError::Response)?;
    let metadata = json!({"container_id":folder,"path":format!("{folder}/{id}"),"content_type":CONTENT_TYPE,
        "created_at_ms":graph_time(&message["receivedDateTime"])?,
        "modified_at_ms":graph_time(&message["lastModifiedDateTime"])?});
    let change_key: String = message["changeKey"]
        .as_str()
        .unwrap_or_default()
        .chars()
        .take(512)
        .collect();
    let link = message["webLink"]
        .as_str()
        .filter(|link| link.starts_with("https://") && link.len() <= 8192);
    let subject: String = message["subject"]
        .as_str()
        .unwrap_or_default()
        .chars()
        .take(1024)
        .collect();
    let fetched = match unreadable {
        Some(Unreadable::OverResponseLimit) => Fetched::Skipped("unsupported"),
        Some(Unreadable::Failed) => Fetched::Failed("fetch_failed"),
        None => {
            let body = message["body"]["content"].as_str().unwrap_or_default();
            let recipients = message["toRecipients"]
                .as_array()
                .map(|to| to.iter().map(address).collect::<Vec<_>>().join(", "))
                .unwrap_or_default();
            let text = format!(
                "Subject: {subject}\nFrom: {}\nTo: {recipients}\nDate: {}\n\n{body}",
                address(&message["from"]),
                message["receivedDateTime"].as_str().unwrap_or_default()
            );
            if body.trim().is_empty() {
                Fetched::Skipped("empty")
            } else if !message["body"]["contentType"]
                .as_str()
                .is_some_and(|kind| kind.eq_ignore_ascii_case("text"))
                || body.len() > MAX_TEXT_BYTES
                || serde_json::to_string(&text)
                    .map_err(|_| ConnectorError::Response)?
                    .len()
                    > MAX_ENCODED_TEXT
            {
                Fetched::Skipped("unsupported")
            } else {
                Fetched::Text(text)
            }
        }
    };
    let revision = stable_id(REPRESENTATION, &[id.as_bytes(), change_key.as_bytes()]);
    let mut source = json!({"authority":context.authority,"object_id":id,"revision":revision});
    if let Some(link) = link {
        source["url"] = link.into();
    }
    let metadata: ItemMetadata =
        serde_json::from_value(metadata).map_err(|_| ConnectorError::Response)?;
    let selection = context.scope.select(&metadata);
    let observation_id = stable_id(
        "outlook-observation-v1",
        &[
            context.run.scan_id.as_bytes(),
            context.run.id.as_bytes(),
            &context.run.fence.to_be_bytes(),
            &context.run.next_sequence.to_be_bytes(),
            context.authority.as_bytes(),
            id.as_bytes(),
            revision.as_bytes(),
        ],
    );
    let (outcome, reason) = match (&fetched, selection) {
        (_, Selection::Excluded) => ("skipped", selection.reason()),
        (_, Selection::MissingMetadata) => ("failed", selection.reason()),
        (Fetched::Text(_), _) => ("fetched", "in_scope"),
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
        let mut change = json!({"type":kind,"change_id":stable_id("outlook-change-v1", &[observation_id.as_bytes(),kind.as_bytes()]),
            "observation_id":observation_id,"source":source,"observed_at_ms":observed_at_ms});
        if let Fetched::Text(text) = fetched {
            change["permissions"] = json!({"state":"unavailable"});
            change["metadata"] =
                json!({"provider":"outlook","message_id":id,"folder_id":folder,"subject":subject});
            change["content"] = json!({"kind":"text","text":text,"media_type":"text/plain",
                "representation_version":REPRESENTATION});
        }
        events.push(change);
    }
    events
        .into_iter()
        .map(|event| serde_json::from_value(event).map_err(|_| ConnectorError::Response))
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_page_is_read_on_from_the_last_message_read_or_from_its_start_without_it() {
        let page = [json!({"id":"A"}), json!({"id":"B"}), json!({"id":"C"})];
        assert_eq!(unread_from(&page, ""), 0);
        assert_eq!(unread_from(&page, "B"), 2);
        assert_eq!(unread_from(&page, "C"), 3);
        assert_eq!(unread_from(&page, "Z"), 0);
    }

    #[test]
    fn the_next_page_is_sized_from_the_events_sent_and_the_bytes_listed() {
        assert_eq!(fitting(48, 120_000, 48, 210_000), 48);
        // 48 messages of 20 KB list in 984 KB, but their events take 22.4 KB
        // each, so one batch held 43 of them.
        assert_eq!(fitting(48, 984_000, 43, 963_200), 43);
        // Bodies over the text cap are listed and not sent.
        assert_eq!(fitting(12, 1_284_000, 12, 18_000), 9);
        assert_eq!(fitting(1, 1_900_000, 1, 1_000), 1);
        assert_eq!(fitting(0, 300, 0, 0), 48);
    }

    #[test]
    fn a_listing_is_sized_to_half_the_catalog_response_limit() {
        let catalog: Value =
            serde_json::from_str(include_str!("../policies/outlook-v1.json")).unwrap();
        let listing = catalog["operations"]
            .as_array()
            .unwrap()
            .iter()
            .find(|operation| operation["id"] == "messages.list")
            .unwrap();
        assert_eq!(
            listing["max_response_bytes"].as_u64(),
            Some(2 * LISTING_TARGET_BYTES as u64)
        );
    }
}
