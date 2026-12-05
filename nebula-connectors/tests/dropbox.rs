mod common;

use common::{Server, of_object};
use nebula_connector_sdk::{ConnectorError, runner, validation::MAX_CURSOR_BYTES};
use nebula_connectors::dropbox::Dropbox;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

const ACCOUNT: &str = "dbid:AAH4f99T0taONIb-OurWxbNQ6ywGRopQngc";

fn file(id: &str, name: &str, downloadable: bool) -> Value {
    json!({".tag":"file","id":id,"name":name,"size":5,"is_downloadable":downloadable,
        "content_hash":"e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
        "server_modified":"2026-10-27T18:46:00Z","client_modified":"2026-10-27T18:40:00Z","rev":"a1c10ce0dd78"})
}

fn deleted(name: &str) -> Value {
    json!({".tag":"deleted","name":name,"path_lower":format!("/notes/{}", name.to_lowercase()),
        "path_display":format!("/Notes/{name}")})
}

fn account() -> Value {
    json!({"account_id":ACCOUNT,"email":"ada@example.com"})
}

/// The SHA-256 by which the runner names a cursor the broker holds.
fn reference(cursor: &str) -> String {
    format!("{:x}", Sha256::digest(cursor))
}

fn references<'a>(cursors: impl IntoIterator<Item = &'a String>) -> Value {
    cursors
        .into_iter()
        .map(|cursor| reference(cursor))
        .collect()
}

/// A change feed request for the cursor the broker holds.
fn changes(folder: &str, cursor: &str) -> (String, Value) {
    (
        "files.list_folder_changes_by_reference".to_owned(),
        json!({"folder":folder,"cursor_sha256":reference(cursor)}),
    )
}

fn download(id: &str) -> (String, Value) {
    (
        "files.download".to_owned(),
        json!({"arg":format!("{{\"path\":\"{id}\"}}")}),
    )
}

fn withdraws(events: &[Value]) -> bool {
    events.iter().any(|event| event["type"] == "withdraw")
}

fn retryable(status: u16) -> Value {
    json!({"provider_status":status,"code":"provider_rejected","retryable":true,"retry_after_seconds":1})
}

#[tokio::test]
async fn dropbox_inventory_reads_text_files_by_id_and_keeps_each_final_listing_cursor() {
    let server = Server::start_as(
        "dropbox",
        ACCOUNT,
        vec![
            account(),
            json!({"entries":[file("id:A1", "plan.txt", true)],"cursor":"c1","has_more":true}),
            json!("hello"),
            json!({"entries":[{".tag":"folder","id":"id:SUB","name":"Old"},file("id:B2", "locked.txt", false)],
                "cursor":"c2","has_more":false}),
        ],
        json!({"containers":["id:F1"]}),
    )
    .await;

    let run = server.run(&Dropbox).await.unwrap();
    assert_eq!(run.state, "sealed");
    assert_eq!(
        server.operations().await,
        [
            ("users.get_current_account".to_owned(), json!({})),
            ("files.list_folder".to_owned(), json!({"folder":"id:F1"})),
            download("id:A1"),
            (
                "files.list_folder_continue".to_owned(),
                json!({"cursor":"c1"})
            ),
        ]
    );
    assert_eq!(
        run.cursor,
        json!({"version":3,"value":{"container":0,"page":"","feeds":[reference("c2")]}})
    );
    let events = server.events().await;
    let plan = of_object(&events, "id:A1");
    assert_eq!(plan[0]["metadata"]["modified_at_ms"], 1_793_126_760_000_i64);
    assert_eq!(plan[1]["content"]["text"], "hello");
    assert_eq!(plan[1]["content"]["media_type"], "text/plain");
    let locked = of_object(&events, "id:B2");
    assert_eq!(
        (&locked[0]["outcome"], &locked[0]["reason"]),
        (&json!("skipped"), &json!("unsupported"))
    );
    assert!(of_object(&events, "id:SUB").is_empty());
}

#[tokio::test]
async fn dropbox_inventory_lists_a_folder_with_its_subfolders_and_another_without() {
    let server = Server::start_as(
        "dropbox",
        ACCOUNT,
        vec![
            account(),
            json!({"entries":[{".tag":"folder","id":"id:F1","name":"Plans"},
                {".tag":"folder","id":"id:SUB","name":"2026"},file("id:D1", "deep.txt", true)],
                "cursor":"r1","has_more":true}),
            json!("deep"),
            json!({"entries":[file("id:T1", "top.txt", true)],"cursor":"r2","has_more":false}),
            json!("top"),
            json!({"entries":[{".tag":"folder","id":"id:SKIP","name":"Old"},file("id:O1", "only.txt", true)],
                "cursor":"o1","has_more":false}),
            json!("only"),
        ],
        json!({"version":2,"include":[{"id":"id:F1","recursive":true},{"id":"id:F2","recursive":false}]}),
    )
    .await;

    let run = server.run(&Dropbox).await.unwrap();
    assert_eq!(run.state, "sealed");
    assert_eq!(
        server.operations().await,
        [
            ("users.get_current_account".to_owned(), json!({})),
            (
                "files.list_folder_recursive".to_owned(),
                json!({"folder":"id:F1"})
            ),
            download("id:D1"),
            (
                "files.list_folder_continue".to_owned(),
                json!({"cursor":"r1"})
            ),
            download("id:T1"),
            ("files.list_folder".to_owned(), json!({"folder":"id:F2"})),
            download("id:O1"),
        ]
    );
    assert_eq!(
        run.cursor["value"]["feeds"],
        references([&"r2".to_owned(), &"o1".to_owned()])
    );
    let events = server.events().await;
    for (id, container) in [("id:D1", "id:F1"), ("id:T1", "id:F1"), ("id:O1", "id:F2")] {
        let observed = of_object(&events, id);
        assert_eq!(observed[0]["metadata"]["container_id"], container, "{id}");
        assert_eq!(observed[0]["selection"], "selected", "{id}");
    }
    assert!(of_object(&events, "id:SUB").is_empty());
}

#[tokio::test]
async fn dropbox_recursive_changes_upsert_files_in_subfolders_and_leave_deletions_to_the_inventory()
{
    let server = Server::start_as(
        "dropbox",
        ACCOUNT,
        vec![
            account(),
            json!({"entries":[{".tag":"folder","id":"id:NEW","name":"Later"},file("id:N1", "nested.md", true),
                deleted("gone.txt")],"cursor":"r3","has_more":false}),
            json!("# Nested"),
        ],
        json!({"version":2,"include":[{"id":"id:F1","recursive":true}]}),
    )
    .await;

    let run = server
        .run_incremental(&Dropbox, json!({"feeds":[reference("r2")]}))
        .await
        .unwrap();
    assert_eq!(run.state, "sealed");
    assert_eq!(
        server.operations().await,
        [
            ("users.get_current_account".to_owned(), json!({})),
            changes("id:F1", "r2"),
            download("id:N1"),
        ]
    );
    assert_eq!(run.cursor["value"]["feeds"], json!([reference("r3")]));
    let events = server.events().await;
    let nested = of_object(&events, "id:N1");
    assert_eq!(nested[0]["metadata"]["container_id"], "id:F1");
    assert_eq!(nested[1]["content"]["text"], "# Nested");
    assert!(!withdraws(&events));
}

#[tokio::test]
async fn dropbox_changes_upsert_files_across_pages_and_leave_deletions_to_the_inventory() {
    let server = Server::start_as(
        "dropbox",
        ACCOUNT,
        vec![
            account(),
            json!({"entries":[file("id:A1", "plan.txt", true),deleted("Old.txt")],"cursor":"b2","has_more":true}),
            json!("hello again"),
            json!({"entries":[file("id:N9", "new.md", true)],"cursor":"b3","has_more":false}),
            json!("# New"),
        ],
        json!({"containers":["id:F1"]}),
    )
    .await;

    let run = server
        .run_incremental(&Dropbox, json!({"feeds":[reference("b1")]}))
        .await
        .unwrap();
    assert_eq!(run.state, "sealed");
    assert_eq!(
        server.operations().await,
        [
            ("users.get_current_account".to_owned(), json!({})),
            changes("id:F1", "b1"),
            download("id:A1"),
            changes("id:F1", "b2"),
            download("id:N9"),
        ]
    );
    assert_eq!(
        run.cursor["value"],
        json!({"container":0,"page":"","feeds":[reference("b3")]})
    );
    let events = server.events().await;
    assert_eq!(
        of_object(&events, "id:A1")[1]["content"]["text"],
        "hello again"
    );
    assert_eq!(
        of_object(&events, "id:N9")[1]["content"]["media_type"],
        "text/markdown"
    );
    assert!(!withdraws(&events));
}

#[tokio::test]
async fn dropbox_keeps_a_file_moved_into_a_folder_read_before_the_one_it_left() {
    let server = Server::start_as(
        "dropbox",
        ACCOUNT,
        vec![
            account(),
            json!({"entries":[file("id:E5", "notes.txt", true)],"cursor":"b2","has_more":false}),
            json!("notes"),
            json!({"entries":[deleted("notes.txt")],"cursor":"a2","has_more":false}),
        ],
        json!({"containers":["id:FB","id:FA"]}),
    )
    .await;

    let run = server
        .run_incremental(&Dropbox, json!({"feeds":[reference("b1"),reference("a1")]}))
        .await
        .unwrap();
    assert_eq!(run.state, "sealed");
    assert_eq!(
        server.operations().await[1..],
        [
            changes("id:FB", "b1"),
            download("id:E5"),
            changes("id:FA", "a1")
        ]
    );
    assert_eq!(
        run.cursor["value"]["feeds"],
        json!([reference("b2"), reference("a2")])
    );
    let events = server.events().await;
    assert_eq!(
        of_object(&events, "id:E5")[1]["metadata"]["container_id"],
        "id:FB"
    );
    assert!(!withdraws(&events));
}

#[tokio::test]
async fn dropbox_reads_a_change_page_larger_than_requested_two_files_a_batch() {
    let burst: Vec<Value> = (1..=5)
        .map(|index| file(&format!("id:P{index}"), &format!("part{index}.txt"), true))
        .chain([
            deleted("gone.txt"),
            json!({".tag":"folder","id":"id:SUB","name":"Sub"}),
        ])
        .collect();
    let mut replies = vec![
        account(),
        json!({"entries":burst,"cursor":"b2","has_more":false}),
    ];
    replies.extend((1..=5).map(|index| json!(format!("part {index}"))));
    let server =
        Server::start_as("dropbox", ACCOUNT, replies, json!({"containers":["id:F1"]})).await;

    let run = server
        .run_incremental(&Dropbox, json!({"feeds":[reference("b1")]}))
        .await
        .unwrap();
    assert_eq!(run.state, "sealed");
    assert_eq!(
        run.cursor["value"],
        json!({"container":0,"page":"","feeds":[reference("b2")]})
    );
    let operations = server.operations().await;
    assert_eq!(
        operations
            .iter()
            .filter(|(operation, _)| operation == "files.list_folder_changes_by_reference")
            .count(),
        1
    );
    assert_eq!(operations[6], download("id:P5"));
    let events = server.events().await;
    let files_per_batch: Vec<usize> = events
        .split(|event| event["type"] == "checkpoint")
        .filter(|batch| !batch.is_empty())
        .map(|batch| {
            batch
                .iter()
                .filter(|event| event["type"] == "item_observed")
                .count()
        })
        .collect();
    assert_eq!(files_per_batch, [2, 2, 1]);
    for index in 1..=5 {
        assert_eq!(
            of_object(&events, &format!("id:P{index}"))[1]["content"]["text"],
            format!("part {index}")
        );
    }
}

#[tokio::test]
async fn dropbox_reads_unchanged_folders_together_and_stops_at_a_change() {
    let folders: Vec<String> = (0..256).map(|index| format!("id:F{index}")).collect();
    let mut replies = vec![account()];
    for index in 0..folders.len() {
        let entries = if index == 200 {
            vec![file("id:C1", "changed.txt", true)]
        } else {
            vec![]
        };
        replies.push(json!({"entries":entries,"cursor":format!("n{index}"),"has_more":false}));
        if index == 200 {
            replies.push(json!("changed"));
        }
    }
    let server = Server::start_as("dropbox", ACCOUNT, replies, json!({"containers":folders})).await;
    let start: Vec<String> = (0..folders.len())
        .map(|index| format!("s{index}"))
        .collect();

    let run = server
        .run_incremental(&Dropbox, json!({"feeds":references(&start)}))
        .await
        .unwrap();
    assert_eq!(run.state, "sealed");
    let advanced: Vec<String> = (0..folders.len())
        .map(|index| format!("n{index}"))
        .collect();
    assert_eq!(run.cursor["value"]["feeds"], references(&advanced));
    assert_eq!(server.operations().await.len(), 1 + folders.len() + 1);
    let events = server.events().await;
    let checkpoints = events.iter().filter(|event| event["type"] == "checkpoint");
    assert_eq!(checkpoints.count(), 3);
    let change = of_object(&events, "id:C1");
    assert_eq!(change[1]["content"]["text"], "changed");
    assert_eq!(change[1]["metadata"]["container_id"], "id:F200");
}

#[tokio::test]
async fn dropbox_change_feed_that_returns_its_own_cursor_with_more_to_read_fails() {
    let server = Server::start_as(
        "dropbox",
        ACCOUNT,
        vec![
            account(),
            json!({"entries":[],"cursor":"b1","has_more":true}),
        ],
        json!({"containers":["id:F1"]}),
    )
    .await;
    assert!(matches!(
        server
            .run_incremental(&Dropbox, json!({"feeds":[reference("b1")]}))
            .await,
        Err(runner::Error::Connector(ConnectorError::Response))
    ));
    assert!(server.events().await.is_empty());
}

#[tokio::test]
async fn dropbox_reports_an_expired_cursor_when_dropbox_resets_a_listing_or_change_feed() {
    let reset = json!({"provider_status":409,"code":"provider_rejected"});
    let feed = Server::start_as(
        "dropbox",
        ACCOUNT,
        vec![account(), reset.clone()],
        json!({"containers":["id:F1"]}),
    )
    .await;
    let incremental = feed
        .run_incremental(&Dropbox, json!({"feeds":[reference("b1")]}))
        .await;
    assert!(matches!(
        incremental,
        Err(runner::Error::Connector(ConnectorError::CursorExpired))
    ));
    assert_eq!(feed.operations().await[1], changes("id:F1", "b1"));

    let listing = Server::start_as(
        "dropbox",
        ACCOUNT,
        vec![
            account(),
            json!({"entries":[],"cursor":"c1","has_more":true}),
            reset,
        ],
        json!({"containers":["id:F1"]}),
    )
    .await;
    assert!(matches!(
        listing.run(&Dropbox).await,
        Err(runner::Error::Connector(ConnectorError::CursorExpired))
    ));
}

/// A cursor of exactly the longest length the catalog sends back.
fn longest_cursor(label: String) -> String {
    format!("{label}{}", "c".repeat(4096 - label.len()))
}

#[tokio::test]
async fn dropbox_keeps_256_folders_feeds_with_the_longest_cursors_and_reads_them_by_reference() {
    let folders: Vec<String> = (0..256).map(|index| format!("id:F{index}")).collect();
    let listed: Vec<String> = (0..folders.len())
        .map(|index| longest_cursor(format!("listed{index}-")))
        .collect();
    let mut replies = vec![account()];
    replies.extend(
        listed
            .iter()
            .map(|cursor| json!({"entries":[],"cursor":cursor,"has_more":false})),
    );
    let scope = json!({"containers":folders});
    let inventory = Server::start_as("dropbox", ACCOUNT, replies, scope.clone()).await;

    let run = inventory.run(&Dropbox).await.unwrap();
    assert_eq!(run.state, "sealed");
    assert_eq!(run.cursor["value"]["feeds"], references(&listed));
    assert!(serde_json::to_vec(&run.cursor).unwrap().len() <= MAX_CURSOR_BYTES);

    let changed: Vec<String> = (0..folders.len())
        .map(|index| longest_cursor(format!("changed{index}-")))
        .collect();
    let mut replies = vec![account()];
    replies.extend(
        changed
            .iter()
            .map(|cursor| json!({"entries":[],"cursor":cursor,"has_more":false})),
    );
    let incremental = Server::start_as("dropbox", ACCOUNT, replies, scope).await;
    let run = incremental
        .run_incremental(&Dropbox, run.cursor["value"].clone())
        .await
        .unwrap();
    assert_eq!(run.state, "sealed");
    let requested: Vec<(String, Value)> = folders
        .iter()
        .zip(&listed)
        .map(|(folder, cursor)| changes(folder, cursor))
        .collect();
    assert_eq!(incremental.operations().await[1..], requested);
    assert_eq!(run.cursor["value"]["feeds"], references(&changed));
}

#[tokio::test]
async fn dropbox_incremental_run_whose_held_files_outgrow_the_cursor_expires_without_a_batch() {
    let long_name = format!("{}.txt", "n".repeat(1000));
    let page: Vec<Value> = (0..60)
        .map(|index| file(&format!("id:P{index}"), &long_name, true))
        .collect();
    let server = Server::start_as(
        "dropbox",
        ACCOUNT,
        vec![
            account(),
            json!({"entries":page,"cursor":"b2","has_more":false}),
            json!("part 0"),
            json!("part 1"),
        ],
        json!({"containers":["id:F1"]}),
    )
    .await;

    let run = server
        .run_incremental(&Dropbox, json!({"feeds":[reference("b1")]}))
        .await;
    assert!(matches!(
        run,
        Err(runner::Error::Connector(ConnectorError::CursorExpired))
    ));
    assert!(server.events().await.is_empty());
}

#[tokio::test]
async fn dropbox_reads_no_changes_from_a_version_2_checkpoint_or_from_feeds_that_are_not_references()
 {
    let server = Server::start_as(
        "dropbox",
        ACCOUNT,
        vec![account()],
        json!({"containers":["id:F1"]}),
    )
    .await;
    let version_2 = json!({"version":2,"value":{"container":0,"page":"","feeds":["b1"]}});
    assert!(matches!(
        server.run_incremental_from(&Dropbox, version_2).await,
        Err(runner::Error::CursorVersion)
    ));
    assert!(server.operations().await.is_empty());

    assert!(matches!(
        server
            .run_incremental(&Dropbox, json!({"feeds":["b1"]}))
            .await,
        Err(runner::Error::Connector(ConnectorError::CursorExpired))
    ));
    assert_eq!(
        server.operations().await,
        [("users.get_current_account".to_owned(), json!({}))]
    );
}

#[tokio::test]
async fn dropbox_incremental_run_fails_without_moving_past_a_file_it_cannot_download() {
    let server = Server::start_as(
        "dropbox",
        ACCOUNT,
        vec![
            account(),
            json!({"entries":[file("id:A1", "plan.txt", true)],"cursor":"b2","has_more":false}),
            retryable(503),
            retryable(503),
            retryable(503),
        ],
        json!({"containers":["id:F1"]}),
    )
    .await;

    let failed = server
        .run_incremental(&Dropbox, json!({"feeds":[reference("b1")]}))
        .await;
    assert!(matches!(
        failed,
        Err(runner::Error::Connector(ConnectorError::Transport(_)))
    ));
    assert!(server.events().await.is_empty());
}

#[tokio::test]
async fn dropbox_inventory_records_a_download_the_broker_kept_retrying_and_seals() {
    let server = Server::start_as(
        "dropbox",
        ACCOUNT,
        vec![
            account(),
            json!({"entries":[file("id:A1", "plan.txt", true)],"cursor":"c1","has_more":false}),
            retryable(403),
            retryable(403),
            retryable(403),
        ],
        json!({"containers":["id:F1"]}),
    )
    .await;
    assert_eq!(server.run(&Dropbox).await.unwrap().state, "sealed");
    let events = server.events().await;
    let plan = of_object(&events, "id:A1");
    assert_eq!(
        (&plan[0]["outcome"], &plan[0]["reason"]),
        (&json!("failed"), &json!("fetch_failed"))
    );
    assert_eq!(plan[1]["type"], "presence");
}

#[tokio::test]
async fn dropbox_inventory_whose_final_cursor_is_too_long_to_send_seals_without_feeds() {
    let long = "c".repeat(5000);
    let server = Server::start_as(
        "dropbox",
        ACCOUNT,
        vec![
            account(),
            json!({"entries":[file("id:A1", "deck.pptx", true)],"cursor":long,"has_more":false}),
        ],
        json!({"containers":["id:F1"]}),
    )
    .await;
    let run = server.run(&Dropbox).await.unwrap();
    assert_eq!(run.state, "sealed");
    assert_eq!(
        run.cursor["value"],
        json!({"container":0,"page":"","feeds":[]})
    );

    let continuing = Server::start_as(
        "dropbox",
        ACCOUNT,
        vec![
            account(),
            json!({"entries":[],"cursor":long,"has_more":true}),
        ],
        json!({"containers":["id:F1"]}),
    )
    .await;
    assert!(matches!(
        continuing.run(&Dropbox).await,
        Err(runner::Error::Connector(ConnectorError::Response))
    ));

    let feed = Server::start_as(
        "dropbox",
        ACCOUNT,
        vec![
            account(),
            json!({"entries":[],"cursor":long,"has_more":false}),
        ],
        json!({"containers":["id:F1"]}),
    )
    .await;
    assert!(matches!(
        feed.run_incremental(&Dropbox, json!({"feeds":[reference("b1")]}))
            .await,
        Err(runner::Error::Connector(ConnectorError::CursorExpired))
    ));
    assert_eq!(feed.operations().await[1], changes("id:F1", "b1"));
}
