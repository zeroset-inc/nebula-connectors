mod common;

use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};

use common::{Server, of_object};
use nebula_connector_sdk::{ConnectorError, runner};
use nebula_connectors::outlook::Outlook;
use serde_json::{Value, json};

const ACCOUNT: &str = "48d31887-5fad-4d73-a9f5-3c356e68a038";
const MAX_TEXT_BYTES: usize = 96 << 10;

fn message(id: &str, body: &str) -> Value {
    json!({"id":id,"subject":"Q3 plan","from":{"emailAddress":{"name":"Ada","address":"ada@contoso.com"}},
        "toRecipients":[{"emailAddress":{"address":"team@contoso.com"}}],"receivedDateTime":"2026-10-27T18:46:26Z",
        "lastModifiedDateTime":"2026-10-27T18:46:26Z","changeKey":format!("ck-{id}"),"body":{"contentType":"text","content":body},
        "webLink":format!("https://outlook.office365.com/owa/?ItemID={id}")})
}

fn messages(count: usize, body: &str) -> Vec<Value> {
    (0..count)
        .map(|index| message(&format!("AAMk{index}="), body))
        .collect()
}

/// A body whose JSON encoding is twice its length, the most a message's text
/// may take in a batch.
fn largest_body() -> String {
    "\"".repeat(MAX_TEXT_BYTES)
}

/// Graph behind the broker for one mail folder. It lists the folder in order
/// by `$skip` and `$top` as the catalog's `messages.list` permits, and fails
/// a page with bodies that is over the catalog's response limit, or that
/// holds a message Graph cannot render, as the broker would: a Graph server
/// error and a throttled request may be retried, an oversized response not.
struct Mailbox {
    messages: Vec<Value>,
    unrenderable: Vec<&'static str>,
    /// The status Graph refuses every listing with, as a quota limit.
    throttled: Option<u64>,
    refusals: Arc<AtomicUsize>,
    rule: Value,
}

impl Mailbox {
    fn new(messages: Vec<Value>) -> Self {
        let catalog: Value =
            serde_json::from_str(include_str!("../policies/outlook-v1.json")).unwrap();
        let rule = catalog["operations"]
            .as_array()
            .unwrap()
            .iter()
            .find(|operation| operation["id"] == "messages.list")
            .unwrap()
            .clone();
        Self {
            messages,
            unrenderable: vec![],
            throttled: None,
            refusals: Arc::default(),
            rule,
        }
    }

    fn refuse(&self, failure: Value) -> Value {
        self.refusals.fetch_add(1, Ordering::Relaxed);
        failure
    }

    fn answer(&self, request: &Value) -> Value {
        let arguments = &request["arguments"];
        if request["operation"] == "me.get" {
            return json!({"id":ACCOUNT});
        }
        let refused = json!({"provider_status":400,"code":"request_invalid"});
        let selections = self.rule["arguments"]["properties"]["select"]["enum"]
            .as_array()
            .unwrap();
        let top = arguments["top"]
            .as_str()
            .and_then(|top| top.parse::<usize>().ok());
        let (Some(top @ 1..=48), true, true) = (
            top,
            request["operation"] == "messages.list",
            selections.contains(&arguments["select"]) && arguments["folder"] == "inbox",
        ) else {
            return refused;
        };
        if let Some(status) = self.throttled {
            return self.refuse(json!({"provider_status":status,"code":"provider_rejected",
                "retryable":true,"retry_after_seconds":300}));
        }
        let skip = arguments["skip"]
            .as_str()
            .map_or(0, |skip| skip.parse::<usize>().unwrap());
        let with_bodies = arguments["select"].as_str().unwrap().contains("body");
        let page: Vec<Value> = self
            .messages
            .iter()
            .skip(skip)
            .take(top)
            .cloned()
            .map(|mut message| {
                if !with_bodies {
                    message.as_object_mut().unwrap().remove("body");
                }
                message
            })
            .collect();
        if with_bodies
            && page
                .iter()
                .any(|message| self.unrenderable.contains(&message["id"].as_str().unwrap()))
        {
            return self.refuse(
                json!({"provider_status":500,"code":"provider_rejected","retryable":true}),
            );
        }
        let mut listing = json!({"value":page});
        if skip + top < self.messages.len() {
            listing["@odata.nextLink"] = format!(
                "https://graph.microsoft.com/v1.0/me/mailFolders/inbox/messages?%24top={top}&%24skip={}",
                skip + top
            )
            .into();
        }
        if serde_json::to_vec(&listing).unwrap().len() as u64
            > self.rule["max_response_bytes"].as_u64().unwrap()
        {
            return self.refuse(json!({"provider_status":200,"code":"response_limit"}));
        }
        listing
    }
}

async fn inbox(mailbox: Mailbox) -> Server {
    let server =
        Server::start_as("outlook", ACCOUNT, vec![], json!({"containers":["inbox"]})).await;
    server
        .answer_with(move |request| mailbox.answer(request))
        .await;
    server
}

fn upserts(events: &[Value], id: &str) -> usize {
    of_object(events, id)
        .iter()
        .filter(|event| event["type"] == "upsert")
        .count()
}

#[tokio::test]
async fn outlook_reads_message_bodies_from_the_folder_listing() {
    let server = inbox(Mailbox::new(vec![
        message("AAMk1=", "Revenue up 4%"),
        message("AAMk2=", " \n"),
    ]))
    .await;

    assert_eq!(server.run(&Outlook).await.unwrap().state, "sealed");
    assert_eq!(
        server.operations().await,
        [
            ("me.get".to_owned(), json!({"select":"id"})),
            (
                "messages.list".to_owned(),
                json!({"folder":"inbox","top":"48",
                    "select":"id,subject,from,toRecipients,receivedDateTime,lastModifiedDateTime,changeKey,body,webLink"})
            ),
        ]
    );
    let events = server.events().await;
    let read = of_object(&events, "AAMk1=");
    assert_eq!(
        read[1]["content"]["text"],
        "Subject: Q3 plan\nFrom: Ada <ada@contoso.com>\nTo: team@contoso.com\nDate: 2026-10-27T18:46:26Z\n\nRevenue up 4%"
    );
    assert_eq!(
        read[1]["source"]["url"],
        "https://outlook.office365.com/owa/?ItemID=AAMk1="
    );
    let empty = of_object(&events, "AAMk2=");
    assert_eq!(
        (
            empty[0]["outcome"].as_str(),
            empty[0]["reason"].as_str(),
            empty[1]["type"].as_str()
        ),
        (Some("skipped"), Some("empty"), Some("presence"))
    );
    assert!(
        events
            .iter()
            .any(|event| event["type"] == "snapshot_complete")
    );
}

#[tokio::test]
async fn a_folder_costs_one_request_for_every_48_messages() {
    let folder = messages(200, &"Revenue up 4%. ".repeat(160));
    let server = inbox(Mailbox::new(folder.clone())).await;

    assert_eq!(server.run(&Outlook).await.unwrap().state, "sealed");
    let operations = server.operations().await;
    assert_eq!(operations.len(), 1 + 200_usize.div_ceil(48));
    assert_eq!(operations[2].1["skip"], "48");
    let events = server.events().await;
    for message in &folder {
        assert_eq!(upserts(&events, message["id"].as_str().unwrap()), 1);
    }
}

#[tokio::test]
async fn messages_at_the_size_caps_leave_one_listing_in_batches_that_fit() {
    let folder = messages(6, &largest_body());
    let server = inbox(Mailbox::new(folder.clone())).await;

    assert_eq!(server.run(&Outlook).await.unwrap().state, "sealed");
    let events = server.events().await;
    for message in &folder {
        let id = message["id"].as_str().unwrap();
        assert_eq!(upserts(&events, id), 1, "{id}");
    }
    let checkpoints: Vec<&Value> = events
        .iter()
        .filter(|event| event["type"] == "checkpoint")
        .collect();
    assert_eq!(checkpoints.len(), 2);
    assert_eq!(
        checkpoints[0]["cursor"]["value"],
        json!({"container":0,"page":"","after":"AAMk3="})
    );
    let operations = server.operations().await;
    assert_eq!(operations.len(), 3);
    assert_eq!(operations[1], operations[2]);
}

#[tokio::test]
async fn a_page_over_the_response_limit_is_read_in_smaller_pages() {
    // Bodies just over the text cap are observed without their text, which
    // keeps 3 MiB of listing quick to check.
    let folder = messages(30, &"x".repeat(MAX_TEXT_BYTES + 4096));
    let server = inbox(Mailbox::new(folder.clone())).await;

    assert_eq!(server.run(&Outlook).await.unwrap().state, "sealed");
    let events = server.events().await;
    for message in &folder {
        let id = message["id"].as_str().unwrap();
        let observed = of_object(&events, id);
        assert_eq!(observed.len(), 2, "{id}");
        assert_eq!(observed[0]["reason"], "unsupported", "{id}");
    }
    let operations = server.operations().await;
    let tops: Vec<&str> = operations
        .iter()
        .skip(1)
        .map(|(_, arguments)| arguments["top"].as_str().unwrap())
        .collect();
    assert_eq!(tops[..3], ["48", "24", "12"]);
    assert_eq!(tops.len(), 5, "{tops:?}");
    let skips: Vec<Option<&str>> = operations
        .iter()
        .skip(1)
        .map(|(_, arguments)| arguments["skip"].as_str())
        .collect();
    let fourth: usize = tops[3].parse().unwrap();
    assert!(fourth < 12, "{tops:?}");
    assert_eq!(skips[..4], [None, None, None, Some("12")]);
    assert_eq!(skips[4], Some((12 + fourth).to_string().as_str()));
}

#[tokio::test]
async fn a_message_over_the_response_limit_is_skipped_and_the_rest_are_read() {
    let mut folder = messages(120, "Revenue up 4%");
    folder[70]["body"]["content"] = "x".repeat(3 << 20).into();
    let mailbox = Mailbox::new(folder.clone());
    let refusals = mailbox.refusals.clone();
    let server = inbox(mailbox).await;

    assert_eq!(server.run(&Outlook).await.unwrap().state, "sealed");
    let events = server.events().await;
    for (index, message) in folder.iter().enumerate() {
        let id = message["id"].as_str().unwrap();
        assert_eq!(upserts(&events, id), usize::from(index != 70), "{id}");
    }
    let oversized = of_object(&events, "AAMk70=");
    assert_eq!(
        (
            oversized[0]["outcome"].as_str(),
            oversized[0]["reason"].as_str(),
            oversized[0]["metadata"]["modified_at_ms"].as_i64(),
            oversized[1]["type"].as_str()
        ),
        (
            Some("skipped"),
            Some("unsupported"),
            Some(1_793_126_786_000),
            Some("presence")
        )
    );
    let requests = server.operations().await.len();
    assert!(requests < folder.len() / 4, "{requests} requests");
    assert_eq!(refusals.load(Ordering::Relaxed), 6);
}

#[tokio::test]
async fn a_message_graph_cannot_render_is_observed_as_failed_and_the_rest_are_read() {
    let folder = messages(60, "Revenue up 4%");
    let mut mailbox = Mailbox::new(folder.clone());
    mailbox.unrenderable = vec!["AAMk30="];
    let refusals = mailbox.refusals.clone();
    let server = inbox(mailbox).await;

    assert_eq!(server.run(&Outlook).await.unwrap().state, "sealed");
    let events = server.events().await;
    for (index, message) in folder.iter().enumerate() {
        let id = message["id"].as_str().unwrap();
        assert_eq!(upserts(&events, id), usize::from(index != 30), "{id}");
    }
    let failed = of_object(&events, "AAMk30=");
    assert_eq!(
        (failed[0]["outcome"].as_str(), failed[0]["reason"].as_str()),
        (Some("failed"), Some("fetch_failed"))
    );
    // Five sizes above one are asked once each; the message alone is asked
    // three times, a second apart and then two, before it is given up.
    assert_eq!(refusals.load(Ordering::Relaxed), 8);
}

#[tokio::test]
async fn a_throttled_listing_is_not_asked_for_at_a_smaller_size() {
    let mut mailbox = Mailbox::new(messages(60, "Revenue up 4%"));
    mailbox.throttled = Some(429);
    let server = inbox(mailbox).await;

    assert!(server.run(&Outlook).await.is_err());
    let operations = server.operations().await;
    assert_eq!(operations.len(), 2);
    assert_eq!(operations[1].1["top"], "48");
    assert!(server.events().await.is_empty());
}

#[tokio::test]
async fn a_quota_limit_answered_403_on_a_listing_is_not_a_permission_failure() {
    let mut mailbox = Mailbox::new(messages(60, "Revenue up 4%"));
    mailbox.throttled = Some(403);
    let server = inbox(mailbox).await;

    assert!(matches!(
        server.run(&Outlook).await,
        Err(runner::Error::Connector(ConnectorError::Transport(_)))
    ));
    assert_eq!(server.operations().await.len(), 2);
}

#[tokio::test]
async fn a_checkpoint_from_0_4_2_resumes_at_its_page() {
    let folder = messages(10, "Revenue up 4%");
    let server = inbox(Mailbox::new(folder.clone())).await;
    server
        .resume_from(json!({"version":1,"value":{"container":0,"page":"skip=4"}}))
        .await;

    assert_eq!(server.run(&Outlook).await.unwrap().state, "sealed");
    assert_eq!(server.operations().await[1].1["skip"], "4");
    let events = server.events().await;
    for (index, message) in folder.iter().enumerate() {
        let id = message["id"].as_str().unwrap();
        assert_eq!(upserts(&events, id), usize::from(index >= 4), "{id}");
    }
}

#[tokio::test]
async fn mid_sized_messages_fill_one_batch_a_page_after_the_first() {
    let folder = messages(92, &"Revenue up 4%. ".repeat(1334));
    let server = inbox(Mailbox::new(folder.clone())).await;

    assert_eq!(server.run(&Outlook).await.unwrap().state, "sealed");
    let events = server.events().await;
    for message in &folder {
        let id = message["id"].as_str().unwrap();
        assert_eq!(upserts(&events, id), 1, "{id}");
    }
    // The first page of 48 does not fit one batch and is listed twice. Every
    // later page asks for what one batch held, and is listed once.
    let operations = server.operations().await;
    let pages: Vec<(&str, Option<&str>)> = operations
        .iter()
        .skip(1)
        .map(|(_, arguments)| {
            (
                arguments["top"].as_str().unwrap(),
                arguments["skip"].as_str(),
            )
        })
        .collect();
    assert_eq!(pages[..2], [("48", None), ("48", None)]);
    let later: Vec<&str> = pages[2..].iter().map(|(_, skip)| skip.unwrap()).collect();
    let mut once = later.clone();
    once.dedup();
    assert_eq!(later, once, "{pages:?}");
    assert!(pages[2].0.parse::<usize>().unwrap() < 48, "{pages:?}");
}

#[tokio::test]
async fn an_html_body_is_skipped_instead_of_read_as_plain_text() {
    let mut html = message("AAMk1=", "<html><body>Revenue up 4%</body></html>");
    html["body"]["contentType"] = "html".into();
    let server = inbox(Mailbox::new(vec![html])).await;

    assert_eq!(server.run(&Outlook).await.unwrap().state, "sealed");
    let events = server.events().await;
    let observed = of_object(&events, "AAMk1=");
    assert_eq!(
        (
            observed[0]["outcome"].as_str(),
            observed[0]["reason"].as_str(),
            observed[1]["type"].as_str()
        ),
        (Some("skipped"), Some("unsupported"), Some("presence"))
    );
}

#[tokio::test]
async fn a_message_deleted_between_the_batches_of_one_page_costs_no_other_message() {
    let folder = messages(5, &largest_body());
    let mut mailbox = Mailbox::new(folder.clone());
    let server =
        Server::start_as("outlook", ACCOUNT, vec![], json!({"containers":["inbox"]})).await;
    let mut listings = 0;
    server
        .answer_with(move |request| {
            let reply = mailbox.answer(request);
            if request["operation"] == "messages.list" {
                listings += 1;
                if listings == 1 {
                    mailbox.messages.remove(0);
                }
            }
            reply
        })
        .await;

    assert_eq!(server.run(&Outlook).await.unwrap().state, "sealed");
    // The first batch ends at AAMk3=, fourth in the first listing and third in
    // the second.
    assert_eq!(upserts(&server.events().await, "AAMk4="), 1);
}
