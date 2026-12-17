mod common;

use common::{Server, of_object};
use nebula_connector_sdk::connector::effective_specification;
use nebula_connectors::snowflake::Snowflake;
use serde_json::{Value, json};

const AUTHORITY: &str = "XY12345/ADA";
const HOST: &str = "myorg-myaccount.snowflakecomputing.com";

fn me() -> Value {
    json!({"code":"090001","data":[["XY12345","ADA"]]})
}

/// A Snowflake REST `Table` as the table listing returns it.
fn table(name: &str, table_type: &str) -> Value {
    json!({"name":name,"database_name":"SALES","schema_name":"PUBLIC","kind":"PERMANENT",
        "table_type":table_type,"owner":"SYSADMIN","rows":1200,"bytes":1000,
        "created_on":"2026-10-01T09:00:00.000-07:00",
        "columns":[
            {"name":"ORDER_ID","datatype":"NUMBER(38,0)","nullable":false,"comment":"Unique order"},
            {"name":"TOTAL","datatype":"NUMBER(10,2)","nullable":true}]})
}

fn object(name: &str) -> String {
    format!("SALES.PUBLIC.{name}")
}

/// The object a table's CSV export is synced as, apart from its description.
fn csv(name: &str) -> String {
    format!("{}/csv", object(name))
}

/// An item's observation outcome and reason, and its change's type.
fn outcome(events: &[Value], object: &str) -> (Value, Value, Value) {
    let item = of_object(events, object);
    assert_eq!(item.len(), 2, "{object}");
    (
        item[0]["outcome"].clone(),
        item[0]["reason"].clone(),
        item[1]["type"].clone(),
    )
}

async fn start(replies: Vec<Value>, config: Value) -> Server {
    let server = Server::start_as(
        "snowflake",
        AUTHORITY,
        replies,
        json!({"containers":["SALES.PUBLIC"]}),
    )
    .await;
    server.configure(config).await;
    server
}

fn configured() -> Value {
    json!({"account_host":HOST,"warehouse":"COMPUTE_WH"})
}

fn refuse(server: &Server, names: &[&str]) -> impl Future<Output = ()> {
    let names: Vec<String> = names
        .iter()
        .map(|name| format!("{}.csv", object(name)))
        .collect();
    async move {
        for name in names {
            server
                .eligibility_for(
                    &name,
                    json!({"eligible":false,"max_bytes":1,"reason":"table_import_required"}),
                )
                .await;
        }
    }
}

#[tokio::test]
async fn snowflake_reads_four_tables_a_page_and_describes_every_one() {
    let mut orders = table("ORDERS", "NORMAL");
    orders["comment"] = "Orders.".into();
    let mut events = table("EVENTS", "NORMAL");
    events.as_object_mut().unwrap().remove("columns");
    let server = start(
        vec![
            me(),
            json!([orders, events, table("LOGS", "EXTERNAL"), table("Raw Data", "NORMAL"),
                table("REFUNDS", "NORMAL")]),
            json!({"name":"EVENTS","columns":[{"name":"AT","datatype":"TIMESTAMP_NTZ(9)","nullable":true}]}),
            // The first listing held five new tables; the fifth is read here,
            // after a repeat of the fourth, the name this listing starts from.
            json!([table("Raw Data", "NORMAL"), table("REFUNDS", "NORMAL"), table("ZETA", "NORMAL")]),
        ],
        configured(),
    )
    .await;
    refuse(&server, &["ORDERS", "EVENTS", "REFUNDS", "ZETA"]).await;

    assert_eq!(server.run(&Snowflake).await.unwrap().state, "sealed");
    let list = |from: Option<&str>| {
        let mut arguments = json!({"database":"SALES","schema":"PUBLIC","showLimit":"5"});
        if let Some(from) = from {
            arguments["fromName"] = from.into();
        }
        ("tables.list".to_owned(), arguments)
    };
    assert_eq!(
        server.operations().await,
        [
            ("me.get".to_owned(), json!({})),
            list(None),
            (
                "tables.get".to_owned(),
                json!({"database":"SALES","schema":"PUBLIC","table":"\"EVENTS\""})
            ),
            list(Some("Raw Data")),
        ]
    );
    assert!(server.transfer_requests().await.is_empty());
    let events = server.events().await;
    for name in ["ORDERS", "EVENTS", "LOGS", "Raw Data", "REFUNDS", "ZETA"] {
        assert_eq!(of_object(&events, &object(name)).len(), 2, "{name}");
    }
    // The first page reads four tables: four descriptions, the export items of
    // the two that have them, then its checkpoint.
    assert_eq!(
        server.batches().await[0]["events"]
            .as_array()
            .unwrap()
            .len(),
        4 * 2 + 2 * 2 + 1
    );
    let orders = of_object(&events, &object("ORDERS"));
    assert_eq!(
        orders[0]["metadata"],
        json!({"container_id":"SALES.PUBLIC","path":"SALES.PUBLIC.ORDERS",
            "content_type":"application/vnd.snowflake.table","created_at_ms":1_790_870_400_000u64})
    );
    assert_eq!(
        orders[1]["content"]["text"],
        "# SALES.PUBLIC.ORDERS\n\nTable · owner: SYSADMIN · 1200 rows\n\nOrders.\n\n\
         ## Columns\n\n| Column | Type | Description |\n| --- | --- | --- |\n\
         | ORDER_ID | NUMBER(38,0) not null | Unique order |\n| TOTAL | NUMBER(10,2) |  |\n"
    );
    assert!(
        of_object(&events, &object("EVENTS"))[1]["content"]["text"]
            .as_str()
            .unwrap()
            .contains("| AT | TIMESTAMP_NTZ(9) |  |")
    );
    // An external table and a name that needs quoting are never exported.
    let asked: Vec<Value> = server
        .eligibility_requests()
        .await
        .iter()
        .map(|request| request["filename"].clone())
        .collect();
    assert_eq!(
        asked,
        [
            "SALES.PUBLIC.ORDERS.csv",
            "SALES.PUBLIC.EVENTS.csv",
            "SALES.PUBLIC.REFUNDS.csv",
            "SALES.PUBLIC.ZETA.csv"
        ]
    );
    assert!(
        of_object(&events, &object("LOGS"))[1]["content"]["text"]
            .as_str()
            .unwrap()
            .starts_with("# SALES.PUBLIC.LOGS\n\nExternal table")
    );
}

#[tokio::test]
async fn snowflake_exports_a_table_only_if_no_alteration_lands_during_the_export() {
    let mut big = table("BIG", "NORMAL");
    big["bytes"] = (100u64 << 20).into();
    let altered = |time: &str| json!({"code":"090001","data":[[time]]});
    let server = start(
        vec![
            me(),
            json!([table("ORDERS", "NORMAL"), big, table("MOVING", "NORMAL")]),
            altered("1792555200.123000000"),
            altered("1792555200.123000000"),
            altered("1792555200.000000000"),
            // An insert lands while the export runs.
            altered("1792555260.000000000"),
        ],
        configured(),
    )
    .await;

    assert_eq!(server.run(&Snowflake).await.unwrap().state, "sealed");
    let read = |table: &str| {
        (
            "tables.last_altered".to_owned(),
            json!({"database":"SALES","schema":"PUBLIC","table":table}),
        )
    };
    // A table that stores more than an export may hold is described unread.
    assert_eq!(
        server.operations().await[2..],
        [
            read("ORDERS"),
            read("ORDERS"),
            read("MOVING"),
            read("MOVING")
        ]
    );
    let transfers = server.transfer_requests().await;
    assert_eq!(transfers.len(), 2);
    assert_eq!(transfers[0]["operation"], "tables.export");
    assert_eq!(
        transfers[0]["arguments"],
        json!({"database":"SALES","schema":"PUBLIC","table":"ORDERS"})
    );
    let events = server.events().await;
    let orders = of_object(&events, &csv("ORDERS"));
    assert_eq!(orders[1]["content"]["kind"], "file");
    assert_eq!(orders[1]["content"]["filename"], "SALES.PUBLIC.ORDERS.csv");
    assert_eq!(orders[1]["source"]["revision"], transfers[0]["revision"]);
    for name in ["ORDERS", "BIG", "MOVING"] {
        assert_eq!(
            of_object(&events, &object(name))[1]["content"]["kind"],
            "text",
            "{name}"
        );
    }
    assert_eq!(
        outcome(&events, &csv("BIG")),
        (json!("skipped"), json!("too_large"), json!("presence"))
    );
    assert_eq!(
        outcome(&events, &csv("MOVING")),
        (
            json!("failed"),
            json!("revision_changed"),
            json!("presence")
        )
    );
}

#[tokio::test]
async fn snowflake_without_a_warehouse_describes_every_table() {
    let server = start(
        vec![me(), json!([table("ORDERS", "NORMAL")])],
        json!({"account_host":HOST}),
    )
    .await;
    assert_eq!(server.run(&Snowflake).await.unwrap().state, "sealed");
    assert!(server.eligibility_requests().await.is_empty());
}

#[tokio::test]
async fn snowflake_refuses_another_user_and_hosts_outside_snowflake() {
    let server = start(vec![json!({"data":[["XY12345","SOMEONE"]]})], configured()).await;
    assert!(server.run(&Snowflake).await.is_err());
    assert_eq!(server.operations().await.len(), 1);

    let server = start(vec![me()], json!({"account_host":"example.com"})).await;
    assert!(server.run(&Snowflake).await.is_err());
    assert!(server.operations().await.is_empty());
}

#[test]
fn snowflake_filters_by_creation_but_not_modification() {
    let spec = effective_specification(&Snowflake);
    assert!(spec.capabilities.original_files);
    assert_eq!(
        spec.capabilities.supported_filters,
        ["container", "content_type", "created_at"]
    );
    assert_eq!(spec.config_schema["required"], json!(["account_host"]));
}
