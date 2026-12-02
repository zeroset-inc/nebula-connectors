mod common;

use common::{Server, of_object};
use nebula_connector_sdk::{ConnectorError, runner};
use nebula_connectors::dropbox::Dropbox;
use serde_json::{Value, json};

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

fn changes(folder: &str, cursor: &str) -> (String, Value) {
    (
        "files.list_folder_changes".to_owned(),
        json!({"folder":folder,"cursor":cursor}),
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
        json!({"version":2,"value":{"container":0,"page":"","feeds":["c2"]}})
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
        .run_incremental(&Dropbox, json!({"feeds":["b1"]}))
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
        json!({"container":0,"page":"","feeds":["b3"]})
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
    assert!(
        events
            .iter()
            .all(|event| event["type"] != "snapshot_complete")
    );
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
        .run_incremental(&Dropbox, json!({"feeds":["b1","a1"]}))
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
    assert_eq!(run.cursor["value"]["feeds"], json!(["b2", "a2"]));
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
        .run_incremental(&Dropbox, json!({"feeds":["b1"]}))
        .await
        .unwrap();
    assert_eq!(run.state, "sealed");
    assert_eq!(
        run.cursor["value"],
        json!({"container":0,"page":"","feeds":["b2"]})
    );
    let operations = server.operations().await;
    assert_eq!(
        operations
            .iter()
            .filter(|(operation, _)| operation == "files.list_folder_changes")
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
        .run_incremental(&Dropbox, json!({"feeds":start}))
        .await
        .unwrap();
    assert_eq!(run.state, "sealed");
    let advanced: Vec<String> = (0..folders.len())
        .map(|index| format!("n{index}"))
        .collect();
    assert_eq!(run.cursor["value"]["feeds"], json!(advanced));
    assert_eq!(server.operations().await.len(), 1 + folders.len() + 1);
    let events = server.events().await;
    let checkpoints = events.iter().filter(|event| event["type"] == "checkpoint");
    assert_eq!(checkpoints.count(), 3);
    let change = of_object(&events, "id:C1");
    assert_eq!(change[1]["content"]["text"], "changed");
    assert_eq!(change[1]["metadata"]["container_id"], "id:F200");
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
        .run_incremental(&Dropbox, json!({"feeds":["b1"]}))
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

#[tokio::test]
async fn dropbox_inventory_whose_feeds_outgrow_the_cursor_seeds_no_incremental_run() {
    let folders: Vec<String> = (0..18).map(|index| format!("id:F{index}")).collect();
    let mut replies = vec![account()];
    for index in 0..folders.len() {
        let cursor = format!("{}{index}", "b".repeat(4000));
        let entries = [file(&format!("id:D{index}"), "deck.pptx", true)];
        replies.push(json!({"entries":entries,"cursor":cursor,"has_more":false}));
    }
    let scope = json!({"containers":folders});
    let server = Server::start_as("dropbox", ACCOUNT, replies, scope.clone()).await;

    let run = server.run(&Dropbox).await.unwrap();
    assert_eq!(run.state, "sealed");
    assert_eq!(
        run.cursor["value"],
        json!({"container":0,"page":"","feeds":[]})
    );
    let events = server.events().await;
    let checkpoints = events.iter().filter(|event| event["type"] == "checkpoint");
    assert_eq!(checkpoints.count(), folders.len());

    let next = Server::start_as("dropbox", ACCOUNT, vec![account()], scope).await;
    assert!(matches!(
        next.run_incremental(&Dropbox, run.cursor["value"].clone())
            .await,
        Err(runner::Error::Connector(ConnectorError::CursorExpired))
    ));
    assert_eq!(next.operations().await.len(), 1);
}

#[tokio::test]
async fn dropbox_incremental_run_fails_without_moving_past_a_file_it_cannot_download() {
    let page = json!({"entries":[file("id:A1", "plan.txt", true)],"cursor":"b2","has_more":false});
    let server = Server::start_as(
        "dropbox",
        ACCOUNT,
        vec![
            account(),
            page.clone(),
            retryable(503),
            retryable(503),
            retryable(503),
            account(),
            page,
            json!("hello"),
        ],
        json!({"containers":["id:F1"]}),
    )
    .await;

    let failed = server
        .run_incremental(&Dropbox, json!({"feeds":["b1"]}))
        .await;
    assert!(matches!(
        failed,
        Err(runner::Error::Connector(ConnectorError::Transport(_)))
    ));
    assert!(server.events().await.is_empty());
    let checkpoint = server.cursor().await;
    assert_eq!(checkpoint["value"], json!({"feeds":["b1"]}));

    let retried = server
        .run_incremental(&Dropbox, checkpoint["value"].clone())
        .await
        .unwrap();
    assert_eq!(retried.state, "sealed");
    assert_eq!(retried.cursor["value"]["feeds"], json!(["b2"]));
    let feed_reads = server.operations().await;
    let from_start = feed_reads
        .iter()
        .filter(|operation| **operation == changes("id:F1", "b1"));
    assert_eq!(from_start.count(), 2);
    let events = server.events().await;
    assert_eq!(of_object(&events, "id:A1")[1]["content"]["text"], "hello");
}

#[tokio::test]
async fn dropbox_inventory_records_a_download_the_broker_kept_retrying_and_seals() {
    let start = |status| {
        Server::start_as(
            "dropbox",
            ACCOUNT,
            vec![
                account(),
                json!({"entries":[file("id:A1", "plan.txt", true)],"cursor":"c1","has_more":false}),
                retryable(status),
                retryable(status),
                retryable(status),
            ],
            json!({"containers":["id:F1"]}),
        )
    };
    let (unavailable, forbidden) = tokio::join!(start(503), start(403));
    let (unavailable_run, forbidden_run) =
        tokio::join!(unavailable.run(&Dropbox), forbidden.run(&Dropbox));
    for (server, run) in [(unavailable, unavailable_run), (forbidden, forbidden_run)] {
        assert_eq!(run.unwrap().state, "sealed");
        let events = server.events().await;
        let plan = of_object(&events, "id:A1");
        assert_eq!(
            (&plan[0]["outcome"], &plan[0]["reason"]),
            (&json!("failed"), &json!("fetch_failed"))
        );
        assert_eq!(plan[1]["type"], "presence");
    }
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

    let next = Server::start_as(
        "dropbox",
        ACCOUNT,
        vec![account()],
        json!({"containers":["id:F1"]}),
    )
    .await;
    assert!(matches!(
        next.run_incremental(&Dropbox, run.cursor["value"].clone())
            .await,
        Err(runner::Error::Connector(ConnectorError::CursorExpired))
    ));
    assert_eq!(next.operations().await.len(), 1);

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
        feed.run_incremental(&Dropbox, json!({"feeds":["b1"]}))
            .await,
        Err(runner::Error::Connector(ConnectorError::CursorExpired))
    ));
}
