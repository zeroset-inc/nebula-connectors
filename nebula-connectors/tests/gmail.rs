mod common;

use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use common::{Server, of_object};
use nebula_connector_sdk::{ConnectorError, runner};
use nebula_connectors::gmail::Gmail;
use serde_json::{Value, json};

fn profile(history: &str) -> Value {
    json!({"emailAddress":"ada@example.com","messagesTotal":3,"historyId":history})
}

fn part(mime_type: &str, text: &str) -> Value {
    json!({"mimeType":mime_type,"filename":"","body":{"size":text.len(),"data":URL_SAFE_NO_PAD.encode(text)}})
}

fn message(id: &str, payload: Value) -> Value {
    json!({"id":id,"threadId":"t1","labelIds":["INBOX"],"internalDate":"1793126786034",
        "sizeEstimate":2048,"payload":payload})
}

fn headers() -> Value {
    json!([{"name":"Subject","value":"Q3 plan"},{"name":"From","value":"Ada <ada@example.com>"},
        {"name":"To","value":"team@example.com"},{"name":"Date","value":"Tue, 27 Oct 2026 18:46:26 +0000"}])
}

fn hello(id: &str, labels: &[&str]) -> Value {
    let mut hello = message(
        id,
        json!({"mimeType":"text/plain","headers":headers(),"filename":"","body":{"size":5,"data":URL_SAFE_NO_PAD.encode("Hello")}}),
    );
    hello["labelIds"] = json!(labels);
    hello
}

fn history(records: Value) -> Value {
    json!({"history":records,"historyId":"9100"})
}

fn changed(id: &str) -> Value {
    json!({"message":{"id":id,"threadId":"t1"}})
}

fn relabeled(id: &str, labels: &[&str]) -> Value {
    json!({"message":{"id":id,"threadId":"t1"},"labelIds":labels})
}

/// The cursor a run leaves once it has read every label.
fn finished(labels: usize, history: &str) -> Value {
    json!({"labels":{"container":labels,"page":""},"change":0,"records":0,"since":"",
        "history":history})
}

fn checkpoints(events: &[Value]) -> Vec<Value> {
    events
        .iter()
        .filter(|event| event["type"] == "checkpoint")
        .map(|event| event["cursor"]["value"].clone())
        .collect()
}

fn history_reads(operations: &[(String, Value)]) -> Vec<Value> {
    operations
        .iter()
        .filter(|(operation, _)| operation == "users.history.list")
        .map(|(_, arguments)| arguments.clone())
        .collect()
}

fn without_time(events: Vec<&Value>) -> Vec<Value> {
    events
        .into_iter()
        .map(|event| {
            let mut event = event.clone();
            event["observed_at_ms"] = Value::Null;
            event
        })
        .collect()
}

#[tokio::test]
async fn label_inventory_reads_plain_bodies_falls_back_to_html_and_skips_attachments() {
    let mixed = json!({"mimeType":"multipart/mixed","headers":headers(),"parts":[
        {"mimeType":"text/plain","filename":"notes.txt","body":{"size":15,"data":URL_SAFE_NO_PAD.encode("attachment text")}},
        {"mimeType":"multipart/alternative","parts":[part("text/plain","Revenue up 4%"),part("text/html","<p>Revenue up 4%</p>")]}]});
    let html_only = json!({"mimeType":"text/html","headers":headers(),"filename":"","body":{"size":12,"data":URL_SAFE_NO_PAD.encode("<b>Hello</b>")}});
    let empty =
        json!({"mimeType":"text/plain","headers":headers(),"filename":"","body":{"size":0}});
    let server = Server::start(
        "gmail",
        vec![
            profile("9000"),
            profile("9000"),
            json!({"messages":[{"id":"m1","threadId":"t1"},{"id":"m2","threadId":"t2"},{"id":"m3","threadId":"t3"}],"resultSizeEstimate":3}),
            message("m1", mixed),
            message("m2", html_only),
            message("m3", empty),
        ],
        json!({"containers":["INBOX"]}),
    )
    .await;

    assert_eq!(server.run(&Gmail).await.unwrap().state, "sealed");
    let operations = server.operations().await;
    assert_eq!(
        operations
            .iter()
            .map(|(op, _)| op.as_str())
            .collect::<Vec<_>>(),
        [
            "users.getProfile",
            "users.getProfile",
            "users.messages.list",
            "users.messages.get",
            "users.messages.get",
            "users.messages.get"
        ]
    );
    assert_eq!(operations[2].1, json!({"label":"INBOX","maxResults":"4"}));
    assert_eq!(operations[3].1, json!({"message":"m1","format":"full"}));
    let events = server.events().await;
    let plain = of_object(&events, "m1");
    assert_eq!(plain[0]["outcome"], "fetched");
    assert_eq!(plain[0]["metadata"]["created_at_ms"], 1_793_126_786_034_i64);
    assert_eq!(
        plain[1]["content"],
        json!({"kind":"text","media_type":"text/plain","representation_version":"gmail-message-v1",
            "text":"Subject: Q3 plan\nFrom: Ada <ada@example.com>\nTo: team@example.com\nDate: Tue, 27 Oct 2026 18:46:26 +0000\n\nRevenue up 4%"})
    );
    assert_eq!(plain[1]["metadata"]["subject"], "Q3 plan");
    let html = of_object(&events, "m2");
    assert_eq!(html[1]["content"]["media_type"], "text/html");
    assert_eq!(html[1]["content"]["text"], "<b>Hello</b>");
    let empty = of_object(&events, "m3");
    assert_eq!(
        (empty[0]["outcome"].as_str(), empty[0]["reason"].as_str()),
        (Some("skipped"), Some("empty"))
    );
    assert_eq!(empty[1]["type"], "presence");
}

#[tokio::test]
async fn a_message_that_cannot_be_read_fails_alone_and_pages_continue_in_the_label() {
    let server = Server::start(
        "gmail",
        vec![
            profile("9000"),
            profile("9000"),
            json!({"messages":[{"id":"m1","threadId":"t1"}],"nextPageToken":"p2"}),
            json!({"provider_status":404,"code":"provider_rejected"}),
            json!({"messages":[{"id":"m2","threadId":"t2"}]}),
            message("m2", json!({"mimeType":"text/plain","headers":headers(),"filename":"","body":{"size":5,"data":URL_SAFE_NO_PAD.encode("Hello")}})),
            json!({"resultSizeEstimate":0}),
        ],
        json!({"containers":["INBOX","Label_1"]}),
    )
    .await;

    assert_eq!(server.run(&Gmail).await.unwrap().state, "sealed");
    let operations = server.operations().await;
    assert_eq!(
        operations[4].1,
        json!({"label":"INBOX","maxResults":"4","pageToken":"p2"})
    );
    assert_eq!(operations[6].1, json!({"label":"Label_1","maxResults":"4"}));
    let events = server.events().await;
    let missing = of_object(&events, "m1");
    assert_eq!(
        (
            missing[0]["outcome"].as_str(),
            missing[0]["reason"].as_str()
        ),
        (Some("failed"), Some("unavailable"))
    );
    assert_eq!(of_object(&events, "m2")[1]["type"], "upsert");
    assert!(events.iter().any(|e| e["type"] == "snapshot_complete"));
}

#[tokio::test]
async fn a_complete_inventory_ends_where_the_next_incremental_run_reads_history() {
    let scope = json!({"containers":["INBOX","Label_1"]});
    let inventory = Server::start(
        "gmail",
        vec![
            profile("8000"),
            profile("9000"),
            json!({"messages":[{"id":"m1","threadId":"t1"}],"nextPageToken":"p2"}),
            hello("m1", &["INBOX"]),
            json!({"resultSizeEstimate":0}),
            json!({"resultSizeEstimate":0}),
        ],
        scope.clone(),
    )
    .await;

    let sealed = inventory.run(&Gmail).await.unwrap();
    assert_eq!(sealed.state, "sealed");
    let operations: Vec<_> = inventory
        .operations()
        .await
        .into_iter()
        .map(|(operation, _)| operation)
        .collect();
    assert_eq!(
        operations[..3],
        [
            "users.getProfile",
            "users.getProfile",
            "users.messages.list"
        ]
    );
    let histories: Vec<_> = checkpoints(&inventory.events().await)
        .iter()
        .map(|cursor| cursor["history"].clone())
        .collect();
    assert_eq!(histories, ["9000", "9000", "9000"]);
    assert_eq!(sealed.cursor["value"], finished(2, "9000"));

    let next = Server::start(
        "gmail",
        vec![
            profile("9100"),
            profile("9100"),
            history(json!([])),
            history(json!([])),
        ],
        scope,
    )
    .await;
    let completed = next
        .run_incremental(&Gmail, sealed.cursor["value"].clone())
        .await
        .unwrap();
    assert_eq!(completed.state, "sealed");
    assert_eq!(
        history_reads(&next.operations().await),
        [
            json!({"label":"INBOX","startHistoryId":"9000","maxResults":"4"}),
            json!({"label":"Label_1","startHistoryId":"9000","maxResults":"4"}),
        ]
    );
    assert_eq!(completed.cursor["value"], finished(2, "9100"));
}

#[tokio::test]
async fn incremental_runs_upsert_as_the_inventory_does_and_withdraw_deleted_or_trashed_mail() {
    let scope = json!({"containers":["INBOX"]});
    let inventory = Server::start(
        "gmail",
        vec![
            profile("9000"),
            profile("9000"),
            json!({"messages":[{"id":"m1","threadId":"t1"}]}),
            hello("m1", &["INBOX"]),
        ],
        scope.clone(),
    )
    .await;
    inventory.run(&Gmail).await.unwrap();
    let server = Server::start(
        "gmail",
        vec![
            profile("9100"),
            profile("9100"),
            history(json!([
                {"id":"9001","messagesAdded":[changed("m1")]},
                {"id":"9002","messagesDeleted":[changed("m2")]},
                {"id":"9003","labelsAdded":[relabeled("m3", &["TRASH"])]},
                {"id":"9004","labelsRemoved":[relabeled("m4", &["UNREAD"])]},
            ])),
            hello("m1", &["INBOX"]),
            hello("m3", &["INBOX", "TRASH"]),
        ],
        scope,
    )
    .await;

    let run = server
        .run_incremental(&Gmail, finished(1, "9000"))
        .await
        .unwrap();
    assert_eq!(run.state, "sealed");
    assert_eq!(run.cursor["value"], finished(1, "9100"));
    let reads: Vec<_> = server
        .operations()
        .await
        .into_iter()
        .filter(|(operation, _)| operation == "users.messages.get")
        .map(|(_, arguments)| arguments["message"].clone())
        .collect();
    assert_eq!(reads, ["m1", "m3"]);
    let events = server.events().await;
    let expected = inventory.events().await;
    assert_eq!(
        without_time(of_object(&events, "m1")),
        without_time(of_object(&expected, "m1"))
    );
    let deleted = of_object(&events, "m2");
    assert_eq!(
        (deleted.len(), &deleted[0]["type"], &deleted[0]["evidence"]),
        (1, &json!("withdraw"), &json!("source_deleted"))
    );
    let trashed = of_object(&events, "m3");
    assert_eq!(
        (trashed.len(), &trashed[0]["type"], &trashed[0]["evidence"]),
        (1, &json!("withdraw"), &json!("provider_trash"))
    );
    assert!(of_object(&events, "m4").is_empty());
    assert!(!events.iter().any(|e| e["type"] == "snapshot_complete"));
}

#[tokio::test]
async fn removing_the_label_withdraws_a_message_unless_another_selected_label_holds_it() {
    let server = Server::start(
        "gmail",
        vec![
            profile("9100"),
            profile("9100"),
            history(json!([{"id":"9001","labelsRemoved":[
                relabeled("m5", &["INBOX"]),
                relabeled("m6", &["INBOX"]),
            ]}])),
            hello("m5", &["Label_1"]),
            hello("m6", &["IMPORTANT"]),
            history(json!([])),
        ],
        json!({"containers":["INBOX","Label_1"]}),
    )
    .await;

    server
        .run_incremental(&Gmail, finished(2, "9000"))
        .await
        .unwrap();
    let events = server.events().await;
    assert!(of_object(&events, "m5").is_empty());
    let removed = of_object(&events, "m6");
    assert_eq!(
        (removed.len(), &removed[0]["type"], &removed[0]["evidence"]),
        (1, &json!("withdraw"), &json!("scope_filter_exit"))
    );
}

#[tokio::test]
async fn history_pages_continue_and_a_page_with_more_changes_is_read_again_for_the_rest() {
    let labeled = ["a1", "a2", "a3", "a4", "a5"].map(|id| relabeled(id, &["INBOX"]));
    let mut first = history(json!([{"id":"9001","labelsAdded":labeled}]));
    first["nextPageToken"] = json!("h2");
    let server = Server::start(
        "gmail",
        vec![
            profile("9100"),
            profile("9100"),
            first.clone(),
            hello("a1", &["INBOX"]),
            hello("a2", &["INBOX"]),
            hello("a3", &["INBOX"]),
            hello("a4", &["INBOX"]),
            first,
            hello("a5", &["INBOX"]),
            history(json!([{"id":"9006","messagesDeleted":[changed("a6")]}])),
        ],
        json!({"containers":["INBOX"]}),
    )
    .await;

    server
        .run_incremental(&Gmail, finished(1, "9000"))
        .await
        .unwrap();
    let start = json!({"label":"INBOX","startHistoryId":"9000","maxResults":"4"});
    let mut next = start.clone();
    next["pageToken"] = json!("h2");
    assert_eq!(
        history_reads(&server.operations().await),
        [start.clone(), start, next]
    );
    let events = server.events().await;
    assert_eq!(
        checkpoints(&events),
        [
            json!({"labels":{"container":0,"page":""},"change":4,"records":4,"since":"9000",
                "history":"9100"}),
            json!({"labels":{"container":0,"page":"h2"},"change":0,"records":0,"since":"9000",
                "history":"9100"}),
            finished(1, "9100"),
        ]
    );
    for id in ["a1", "a2", "a3", "a4", "a5"] {
        assert_eq!(of_object(&events, id)[1]["type"], "upsert", "{id}");
    }
    assert_eq!(of_object(&events, "a6")[0]["type"], "withdraw");
}

#[tokio::test]
async fn a_history_page_too_large_for_the_broker_is_read_again_with_fewer_records() {
    let labeled = ["a1", "a2", "a3", "a4", "a5"].map(|id| relabeled(id, &["INBOX"]));
    let mut halved = history(json!([{"id":"9001","labelsAdded":labeled}]));
    halved["nextPageToken"] = json!("h2");
    let server = Server::start(
        "gmail",
        vec![
            profile("9100"),
            profile("9100"),
            json!({"provider_status":200,"code":"response_limit"}),
            halved.clone(),
            hello("a1", &["INBOX"]),
            hello("a2", &["INBOX"]),
            hello("a3", &["INBOX"]),
            hello("a4", &["INBOX"]),
            halved,
            hello("a5", &["INBOX"]),
            history(json!([])),
        ],
        json!({"containers":["INBOX"]}),
    )
    .await;

    server
        .run_incremental(&Gmail, finished(1, "9000"))
        .await
        .unwrap();
    let reads = history_reads(&server.operations().await);
    let sizes: Vec<_> = reads
        .iter()
        .map(|read| read["maxResults"].clone())
        .collect();
    assert_eq!(sizes, ["4", "2", "2", "4"]);
    assert_eq!(reads[3]["pageToken"], "h2");
    let events = server.events().await;
    assert_eq!(
        checkpoints(&events)[0],
        json!({"labels":{"container":0,"page":""},"change":4,"records":2,"since":"9000",
            "history":"9100"})
    );
    for id in ["a1", "a2", "a3", "a4", "a5"] {
        assert_eq!(of_object(&events, id)[1]["type"], "upsert", "{id}");
    }
}

#[tokio::test]
async fn a_history_record_too_large_to_read_asks_the_service_for_a_complete_inventory() {
    let too_large = json!({"provider_status":200,"code":"response_limit"});
    let server = Server::start(
        "gmail",
        vec![
            profile("9100"),
            profile("9100"),
            too_large.clone(),
            too_large.clone(),
            too_large,
        ],
        json!({"containers":["INBOX"]}),
    )
    .await;

    assert!(matches!(
        server.run_incremental(&Gmail, finished(1, "9000")).await,
        Err(runner::Error::Connector(ConnectorError::CursorExpired))
    ));
    let sizes: Vec<_> = history_reads(&server.operations().await)
        .iter()
        .map(|read| read["maxResults"].clone())
        .collect();
    assert_eq!(sizes, ["4", "2", "1"]);
    assert!(server.events().await.is_empty());
}

#[tokio::test]
async fn a_message_read_that_may_succeed_later_holds_an_incremental_run_but_not_an_inventory() {
    let scope = json!({"containers":["INBOX"]});
    let throttled = json!({"provider_status":403,"code":"provider_rejected","retryable":true});
    let gone = json!({"provider_status":404,"code":"provider_rejected"});
    let added = history(
        json!([{"id":"9001","messagesAdded":[changed("m1"), changed("m2"), changed("m3")]}]),
    );
    let server = Server::start(
        "gmail",
        vec![
            profile("9100"),
            profile("9100"),
            added.clone(),
            hello("m1", &["INBOX"]),
            throttled.clone(),
            throttled.clone(),
            throttled.clone(),
            profile("9100"),
            profile("9100"),
            added,
            hello("m1", &["INBOX"]),
            hello("m2", &["INBOX"]),
            gone,
        ],
        scope.clone(),
    )
    .await;

    assert!(matches!(
        server.run_incremental(&Gmail, finished(1, "9000")).await,
        Err(runner::Error::Connector(ConnectorError::Transport(_)))
    ));
    assert!(server.events().await.is_empty());
    server
        .run_incremental(&Gmail, finished(1, "9000"))
        .await
        .unwrap();
    let events = server.events().await;
    assert_eq!(of_object(&events, "m2")[1]["type"], "upsert");
    let deleted = of_object(&events, "m3");
    assert_eq!(
        (deleted.len(), &deleted[0]["type"], &deleted[0]["evidence"]),
        (1, &json!("withdraw"), &json!("source_deleted"))
    );

    let inventory = Server::start(
        "gmail",
        vec![
            profile("9000"),
            profile("9000"),
            json!({"messages":[{"id":"m2","threadId":"t1"},{"id":"m3","threadId":"t1"}]}),
            throttled.clone(),
            throttled.clone(),
            throttled,
            json!({"provider_status":403,"code":"provider_rejected"}),
        ],
        scope,
    )
    .await;
    assert_eq!(inventory.run(&Gmail).await.unwrap().state, "sealed");
    let events = inventory.events().await;
    let outcomes: Vec<_> = ["m2", "m3"]
        .map(|id| of_object(&events, id)[0]["reason"].clone())
        .into();
    assert_eq!(outcomes, ["fetch_failed", "access_denied"]);
}

#[tokio::test]
async fn a_403_on_a_message_read_holds_an_incremental_run_and_fails_the_message_in_an_inventory() {
    let scope = json!({"containers":["INBOX"]});
    let refused = json!({"provider_status":403,"code":"provider_rejected"});
    let added = history(json!([{"id":"9001","messagesAdded":[changed("m1")]}]));
    let server = Server::start(
        "gmail",
        vec![
            profile("9100"),
            profile("9100"),
            added.clone(),
            refused.clone(),
            profile("9200"),
            profile("9200"),
            added,
            hello("m1", &["INBOX"]),
        ],
        scope.clone(),
    )
    .await;

    assert!(matches!(
        server.run_incremental(&Gmail, finished(1, "9000")).await,
        Err(runner::Error::Connector(ConnectorError::Transport(_)))
    ));
    assert!(server.events().await.is_empty());
    let held = server.cursor().await;
    assert_eq!(held["value"], finished(1, "9000"));
    let run = server
        .run_incremental(&Gmail, held["value"].clone())
        .await
        .unwrap();
    assert_eq!(run.cursor["value"], finished(1, "9200"));
    let events = server.events().await;
    assert_eq!(of_object(&events, "m1")[1]["type"], "upsert");

    let inventory = Server::start(
        "gmail",
        vec![
            profile("9000"),
            profile("9000"),
            json!({"messages":[{"id":"m1","threadId":"t1"}]}),
            refused,
        ],
        scope,
    )
    .await;
    assert_eq!(inventory.run(&Gmail).await.unwrap().state, "sealed");
    let events = inventory.events().await;
    let denied = of_object(&events, "m1");
    assert_eq!(
        (denied[0]["outcome"].as_str(), denied[0]["reason"].as_str()),
        (Some("failed"), Some("access_denied"))
    );
}

#[tokio::test]
async fn only_a_403_the_broker_would_not_retry_on_a_listing_means_lost_access() {
    let scope = json!({"containers":["INBOX"]});
    let throttled = json!({"provider_status":403,"code":"provider_rejected","retryable":true});
    let denied = json!({"provider_status":403,"code":"provider_rejected"});
    for (reply, attempts, lost_access) in [(throttled, 3, false), (denied, 1, true)] {
        for (incremental, listing) in [(true, "users.history.list"), (false, "users.messages.list")]
        {
            let mut replies = vec![profile("9100"), profile("9100")];
            replies.extend(std::iter::repeat_n(reply.clone(), attempts));
            let server = Server::start("gmail", replies, scope.clone()).await;
            let result = if incremental {
                server.run_incremental(&Gmail, finished(1, "9000")).await
            } else {
                server.run(&Gmail).await
            };
            let Err(runner::Error::Connector(failure)) = result else {
                panic!("{listing}: the run did not fail in the adapter");
            };
            assert_eq!(
                matches!(failure, ConnectorError::Permission),
                lost_access,
                "{listing}: {failure}"
            );
            assert_eq!(server.operations().await.last().unwrap().0, listing);
            assert!(server.events().await.is_empty());
        }
    }
}

#[tokio::test]
async fn expired_history_asks_the_service_for_a_complete_inventory() {
    let scope = json!({"containers":["INBOX"]});
    let expired = Server::start(
        "gmail",
        vec![
            profile("9100"),
            profile("9100"),
            json!({"provider_status":404,"code":"provider_rejected"}),
        ],
        scope.clone(),
    )
    .await;
    assert!(matches!(
        expired.run_incremental(&Gmail, finished(1, "9000")).await,
        Err(runner::Error::Connector(ConnectorError::CursorExpired))
    ));
    assert!(expired.events().await.is_empty());

    let unrecorded = Server::start("gmail", vec![profile("9100")], scope).await;
    assert!(matches!(
        unrecorded.run_incremental(&Gmail, json!({})).await,
        Err(runner::Error::Connector(ConnectorError::CursorExpired))
    ));
    assert_eq!(unrecorded.operations().await.len(), 1);
}
