mod common;

use common::{Server, of_object};
use nebula_connector_sdk::{Connector, connector::effective_specification};
use nebula_connectors::databricks::Databricks;
use serde_json::{Value, json};

const USER: &str = "8742136459210837";
const HOST: &str = "dbc-1a2b3c4d-5e6f.cloud.databricks.com";

fn me() -> Value {
    json!({"id":USER,"userName":"ada@example.com"})
}

fn object(id: &str) -> String {
    format!("00000000-0000-0000-0000-{id:0>12}")
}

/// The object a table's CSV export is synced as, apart from its description.
fn csv(id: &str) -> String {
    format!("{}/csv", object(id))
}

/// An item's observation outcome and reason, and its change's type.
fn outcome(events: &[Value], object: &str) -> (String, String, String) {
    let item = of_object(events, object);
    assert_eq!(item.len(), 2, "{object}");
    let text = |value: &Value| value.as_str().unwrap().to_owned();
    (
        text(&item[0]["outcome"]),
        text(&item[0]["reason"]),
        text(&item[1]["type"]),
    )
}

fn expect(outcome: &str, reason: &str, change: &str) -> (String, String, String) {
    (outcome.into(), reason.into(), change.into())
}

/// A Unity Catalog `TableInfo` as the table listing returns it.
fn table(id: &str, name: &str, table_type: &str) -> Value {
    json!({"name":name,"catalog_name":"main","schema_name":"sales",
        "full_name":format!("main.sales.{name}"),"table_type":table_type,"data_source_format":"DELTA",
        "table_id":object(id),"owner":"ada@example.com",
        "created_at":1_790_000_000_000u64,"updated_at":1_792_555_200_000u64,
        "columns":[
            {"name":"order_id","type_text":"bigint","type_name":"LONG","position":0,"nullable":false,"comment":"Unique order"},
            {"name":"total","type_text":"decimal(10,2)","type_name":"DECIMAL","position":1,"nullable":true}]})
}

/// The table read with its Delta metadata, which names its version.
fn delta(id: &str, version: &str) -> Value {
    json!({"table_id":object(id),
        "delta_runtime_properties_kvpairs":{"delta_runtime_properties":{
            "delta.lastCommitTimestamp":"1792555200000","delta.lastUpdateVersion":version}}})
}

async fn start(replies: Vec<Value>, config: Value) -> Server {
    let server = Server::start_as(
        "databricks",
        USER,
        replies,
        json!({"containers":["main.sales"]}),
    )
    .await;
    server.configure(config).await;
    server
}

fn configured() -> Value {
    json!({"workspace_host":HOST,"warehouse_id":"abc123def4567890"})
}

fn listing(page: Option<&str>) -> (String, Value) {
    let mut arguments = json!({"catalog_name":"main","schema_name":"sales","max_results":"4"});
    if let Some(page) = page {
        arguments["page_token"] = page.into();
    }
    ("tables.list".to_owned(), arguments)
}

fn read(table: &str) -> (String, Value) {
    (
        "tables.get".to_owned(),
        json!({"catalog":"main","schema":"sales","table":table,"include_delta_metadata":"true"}),
    )
}

#[tokio::test]
async fn databricks_describes_every_table_and_exports_only_what_the_engine_accepts() {
    let mut orders = table("1", "orders", "MANAGED");
    orders["comment"] = "One row per order.".into();
    let server = start(
        vec![
            me(),
            json!({"tables":[orders, table("2", "daily", "VIEW"), table("3", "ventes_été", "MANAGED"),
                table("4", "summary", "MATERIALIZED_VIEW")],
                "next_page_token":"p2"}),
            // A name of 100 characters and 300 bytes, within the 255-character limit.
            json!({"tables":[table("5", &"表".repeat(100), "MANAGED")]}),
        ],
        configured(),
    )
    .await;
    server
        .eligibility_for(
            "main.sales.orders.csv",
            json!({"eligible":false,"max_bytes":1,"reason":"table_import_required"}),
        )
        .await;

    assert_eq!(server.run(&Databricks).await.unwrap().state, "sealed");
    assert_eq!(
        server.operations().await,
        [
            ("me.get".to_owned(), json!({})),
            listing(None),
            listing(Some("p2"))
        ]
    );
    // A view stores no data, a materialized view cannot be read at a version,
    // and a name that needs quoting cannot be bound by the broker, so the
    // engine is asked only about the orders table.
    let asked: Vec<Value> = server
        .eligibility_requests()
        .await
        .iter()
        .map(|request| request["filename"].clone())
        .collect();
    assert_eq!(asked, ["main.sales.orders.csv"]);
    assert!(server.transfer_requests().await.is_empty());

    let events = server.events().await;
    let orders = of_object(&events, &object("1"));
    assert_eq!(orders[0]["outcome"], "fetched");
    assert_eq!(orders[0]["metadata"]["path"], "main.sales.orders");
    assert_eq!(
        orders[0]["metadata"]["content_type"],
        "application/vnd.databricks.table"
    );
    assert_eq!(
        orders[1]["source"]["url"],
        format!("https://{HOST}/explore/data/main/sales/orders")
    );
    assert_eq!(orders[1]["type"], "upsert");
    assert_eq!(orders[1]["content"]["media_type"], "text/markdown");
    assert_eq!(
        orders[1]["content"]["representation_version"],
        "databricks-table-v1"
    );
    assert_eq!(
        orders[1]["content"]["text"],
        "# main.sales.orders\n\nManaged table · DELTA · owner: ada@example.com\n\nOne row per order.\n\n\
         ## Columns\n\n| Column | Type | Description |\n| --- | --- | --- |\n\
         | order_id | bigint not null | Unique order |\n| total | decimal(10,2) |  |\n"
    );
    assert_eq!(orders[1]["metadata"]["comment"], "One row per order.");
    assert_eq!(orders[1]["metadata"]["columns"], 2);
    let daily = of_object(&events, &object("2"));
    assert_eq!(
        daily[0]["metadata"]["content_type"],
        "application/vnd.databricks.view"
    );
    assert!(
        daily[1]["content"]["text"]
            .as_str()
            .unwrap()
            .starts_with("# main.sales.daily\n\nView · DELTA")
    );
    assert_eq!(
        of_object(&events, &object("4"))[1]["content"]["kind"],
        "text"
    );
    let quoted = of_object(&events, &object("3"));
    assert_eq!(quoted[1]["content"]["kind"], "text");
    assert!(quoted[1]["source"].get("url").is_none());
    assert_eq!(of_object(&events, &object("5"))[1]["type"], "upsert");
    // The engine refused the orders export, so its own item is skipped, and
    // nothing but the orders table has an export item.
    assert_eq!(
        outcome(&events, &csv("1")),
        expect("skipped", "table_import_required", "presence")
    );
    assert_eq!(
        of_object(&events, &csv("1"))[0]["metadata"],
        json!({"container_id":"main.sales","path":"main.sales.orders.csv","content_type":"text/csv",
            "created_at_ms":1_790_000_000_000u64,"modified_at_ms":1_792_555_200_000u64})
    );
    for other in ["2", "3", "4", "5"] {
        assert!(of_object(&events, &csv(other)).is_empty(), "{other}");
    }
}

#[tokio::test]
async fn databricks_exports_tables_the_engine_imports_and_describes_the_rest() {
    let server = start(
        vec![
            me(),
            json!({"tables":[
                table("1", "orders", "MANAGED"),
                table("2", "events", "MANAGED"),
                table("3", "huge", "EXTERNAL"),
                table("4", "secret", "MANAGED")],"next_page_token":"p2"}),
            delta("1", "41"),
            delta("2", "9"),
            delta("3", "3"),
            delta("4", "5"),
            json!({"tables":[table("5", "parquet", "EXTERNAL")]}),
            // A table that is not Delta has no version to follow.
            json!({"table_id":object("5")}),
        ],
        configured(),
    )
    .await;
    server
        .transfer_for("main.sales.orders.csv", json!({"byte_length":5000}))
        .await;
    // A service whose broker cannot export yet.
    server
        .transfer_for("main.sales.events.csv", json!({"status":422}))
        .await;
    server
        .transfer_for(
            "main.sales.huge.csv",
            json!({"provider_status":0,"code":"response_limit"}),
        )
        .await;
    server
        .transfer_for(
            "main.sales.secret.csv",
            json!({"provider_status":403,"code":"provider_rejected"}),
        )
        .await;

    assert_eq!(server.run(&Databricks).await.unwrap().state, "sealed");
    let operations = server.operations().await;
    assert_eq!(
        operations[2..6],
        [read("orders"), read("events"), read("huge"), read("secret")]
    );
    assert_eq!(operations[7], read("parquet"));
    let transfers = server.transfer_requests().await;
    assert_eq!(transfers.len(), 4);
    assert_eq!(transfers[0]["operation"], "tables.export");
    assert_eq!(
        transfers[0]["arguments"],
        json!({"catalog":"main","schema":"sales","table":"orders","version":"41"})
    );
    assert_eq!(transfers[0]["content_type"], "text/csv");
    assert_eq!(transfers[0]["object_id"], csv("1"));

    let events = server.events().await;
    let orders = of_object(&events, &csv("1"));
    assert_eq!(orders[0]["outcome"], "fetched");
    assert_eq!(orders[0]["sha256"], "a".repeat(64));
    assert_eq!(orders[1]["source"]["revision"], transfers[0]["revision"]);
    assert_eq!(
        orders[1]["content"],
        json!({"kind":"file","upload_id":format!("upload-{}", csv("1")),"sha256":"a".repeat(64),
            "byte_length":5000,"filename":"main.sales.orders.csv","media_type":"text/csv",
            "representation":"original"})
    );
    // Every table keeps its description, whatever its export did, so no
    // object ever changes kind.
    for id in ["1", "2", "3", "4", "5"] {
        let description = of_object(&events, &object(id));
        assert_eq!(description[0]["outcome"], "fetched", "{id}");
        assert_eq!(description[1]["content"]["kind"], "text", "{id}");
    }
    assert_eq!(
        outcome(&events, &csv("2")),
        expect("skipped", "unsupported", "presence")
    );
    assert_eq!(
        outcome(&events, &csv("3")),
        expect("skipped", "too_large", "presence")
    );
    assert_eq!(
        outcome(&events, &csv("5")),
        expect("skipped", "unsupported", "presence")
    );
    let secret = of_object(&events, &csv("4"));
    assert_eq!(
        (
            &secret[0]["outcome"],
            &secret[0]["reason"],
            &secret[1]["type"]
        ),
        (
            &json!("failed"),
            &json!("access_denied"),
            &json!("presence")
        )
    );
}

#[tokio::test]
async fn an_export_is_read_again_only_when_its_delta_version_moves() {
    let mut revisions = vec![];
    for (updated_at, version) in [
        (1_792_555_200_000u64, "41"),
        (1_792_641_600_000, "41"),
        (1_792_641_600_000, "42"),
    ] {
        let mut orders = table("1", "orders", "MANAGED");
        orders["updated_at"] = updated_at.into();
        let server = start(
            vec![me(), json!({"tables":[orders]}), delta("1", version)],
            configured(),
        )
        .await;
        server.run(&Databricks).await.unwrap();
        revisions.push(server.transfer_requests().await[0]["revision"].clone());
    }
    assert_eq!(revisions[0], revisions[1]);
    assert_ne!(revisions[1], revisions[2]);
}

#[tokio::test]
async fn databricks_without_a_warehouse_describes_every_table() {
    // A comment of 1,200 bytes, over the batch's limit for a metadata string.
    let mut orders = table("1", "orders", "MANAGED");
    orders["comment"] = "表".repeat(400).into();
    let server = start(
        vec![me(), json!({"tables":[orders]})],
        json!({"workspace_host":HOST}),
    )
    .await;
    assert_eq!(server.run(&Databricks).await.unwrap().state, "sealed");
    assert!(server.eligibility_requests().await.is_empty());
    let events = server.events().await;
    let orders = of_object(&events, &object("1"));
    assert_eq!(orders[1]["content"]["kind"], "text");
    assert_eq!(
        orders[1]["metadata"]["comment"].as_str().unwrap().len(),
        1023
    );
    assert!(of_object(&events, &csv("1")).is_empty());
}

#[tokio::test]
async fn databricks_refuses_another_user_and_hosts_outside_databricks() {
    let server = start(
        vec![json!({"id":"1","userName":"someone@example.com"})],
        configured(),
    )
    .await;
    assert!(server.run(&Databricks).await.is_err());
    assert_eq!(server.operations().await.len(), 1);

    for host in ["example.com", "dbc-1.cloud.databricks.com.example.com"] {
        let server = start(vec![me()], json!({"workspace_host":host})).await;
        assert!(server.run(&Databricks).await.is_err(), "{host}");
        assert!(server.operations().await.is_empty(), "{host}");
    }
}

#[test]
fn databricks_declares_original_files_and_its_configuration() {
    let spec = effective_specification(&Databricks);
    assert!(spec.capabilities.original_files);
    assert!(!spec.capabilities.incremental);
    assert_eq!(spec.config_schema["required"], json!(["workspace_host"]));
    assert_eq!(Databricks.specification().cursor_version, 1);
}
