//! Managed Snowflake schema inventories: every table in a selected schema.
//! A container names the schema, "DATABASE.SCHEMA"; the authority is the
//! account locator and user name, "ACCOUNT/USER".
//!
//! The connection's configuration names the account host, which the broker
//! sends every request to, and optionally the virtual warehouse that exports
//! tables. Listing needs no warehouse; without one every table is described.

use std::collections::HashSet;

use nebula_connector_sdk::{
    ClientError, Connector, ConnectorError, Context, Page, Specification,
    client::CredentialMode,
    connector::{Capabilities, Resource, ResourcePage},
    protocol::ConnectorEvent,
    scope::Recursion,
};
use serde_json::{Value, json};

use crate::{
    common::{Cursor, Response, Result, broker_read, observed_now, offset_timestamp_ms, request},
    files::{Fetched, transfer_original},
    warehouse::{self, Column, Exported, PAGE_SIZE, Table, Warehouse, plain_name},
};

const WAREHOUSE: Warehouse = Warehouse {
    provider: "snowflake",
    description: "snowflake-table-v1",
    export: "snowflake-table-csv-v1",
};
const TABLE: &str = "application/vnd.snowflake.table";
/// Account hosts, such as myorg-myaccount.snowflakecomputing.com or
/// xy12345.us-east-2.aws.snowflakecomputing.com. The catalog's
/// `host_patterns` allow exactly these.
const HOST_SUFFIXES: [&str; 1] = [".snowflakecomputing.com"];
/// Tables asked for per listing. `fromName` may or may not repeat the table
/// it names, so one more than a page is asked for, a repeat is dropped, and at
/// most a page is read.
const SHOW_LIMIT: usize = PAGE_SIZE + 1;

/// Managed Snowflake inventories of the tables in selected schemas.
pub struct Snowflake;

/// A database, schema or warehouse name as Snowflake stores an unquoted
/// identifier: uppercase, so it resolves unquoted in a REST path, and free of
/// `$`, so the broker can bind it through a template.
fn identifier(value: &str) -> bool {
    (1..=255).contains(&value.len())
        && !value.starts_with(|first: char| first.is_ascii_digit())
        && value
            .bytes()
            .all(|byte| byte.is_ascii_uppercase() || byte.is_ascii_digit() || byte == b'_')
}

fn split(container: &str) -> Result<(&str, &str)> {
    warehouse::split(container, identifier)
}

/// An account host the broker may send this connection's requests to.
pub(crate) fn account_host(host: &str) -> bool {
    warehouse::host_under(host, &HOST_SUFFIXES)
}

/// "ACCOUNT/USER": the account locator, then the user name.
fn authority(value: &str) -> bool {
    value.split_once('/').is_some_and(|(account, user)| {
        (1..=64).contains(&account.len())
            && account
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || byte == b'_')
            && (1..=255).contains(&user.len())
            && !user.chars().any(char::is_control)
    })
}

fn config_schema() -> Value {
    json!({"type":"object","properties":{
        "account_host":{"type":"string","minLength":1,"maxLength":253},
        "warehouse":{"type":"string","pattern":"^[A-Z_][A-Z0-9_]{0,254}$"}},
        "required":["account_host"],"additionalProperties":false})
}

fn validate_context(context: &Context) -> Result<()> {
    let host = context.config["account_host"].as_str().unwrap_or_default();
    let warehouse = &context.config["warehouse"];
    if context.credential_mode != CredentialMode::Managed
        || !context.complete_inventory
        || !account_host(host)
        || !(warehouse.is_null() || warehouse.as_str().is_some_and(identifier))
        || !authority(&context.authority)
        || context
            .scope
            .containers()
            .iter()
            .any(|container| split(container).is_err())
    {
        return Err(ConnectorError::Configuration);
    }
    Ok(())
}

impl Connector for Snowflake {
    fn specification(&self) -> Specification {
        Specification {
            provider: WAREHOUSE.provider.into(),
            version: env!("CARGO_PKG_VERSION").into(),
            cursor_version: 1,
            config_schema: config_schema(),
            capabilities: Capabilities {
                managed: true,
                permissions: false,
                original_files: true,
                // Listings report when a table was created, not when it last
                // changed, so there is no modified time to filter by.
                supported_filters: ["container", "content_type", "created_at"]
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
            validate_context(context)?;
            let me = request(context, "me.get", json!({})).await?;
            let row = &me["data"][0];
            let (Some(account), Some(user)) = (row[0].as_str(), row[1].as_str()) else {
                return Err(ConnectorError::Response);
            };
            if format!("{account}/{user}") != context.authority {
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
                .and_then(|cursor| cursor["schema"].as_u64())
                .unwrap_or_default() as usize;
            let schemas = context.scope.containers();
            let container = schemas.get(position).ok_or(ConnectorError::CursorExpired)?;
            let (database, schema) = split(container)?;
            let info = request(
                context,
                "schemas.get",
                json!({"database":database,"schema":schema}),
            )
            .await?;
            if info["name"].as_str() != Some(schema)
                || info["database_name"].as_str() != Some(database)
            {
                return Err(ConnectorError::Response);
            }
            Ok(ResourcePage {
                resources: vec![Resource {
                    id: container.clone(),
                    name: container.clone(),
                    kind: "schema".into(),
                    parent_id: Some(database.into()),
                }],
                next: (position + 1 < schemas.len()).then(|| json!({"schema":position + 1})),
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

async fn read(context: &Context, value: &Value) -> Result<Page> {
    validate_context(context)?;
    let schemas = context.scope.containers();
    let mut cursor = Cursor::parse(value, schemas.len())?;
    let Some(container) = schemas.get(cursor.container) else {
        return page(cursor, vec![], true);
    };
    let (database, schema) = split(container)?;
    let mut arguments =
        json!({"database":database,"schema":schema,"showLimit":SHOW_LIMIT.to_string()});
    if !cursor.page.is_empty() {
        arguments["fromName"] = cursor.page.clone().into();
    }
    let listing = request(context, "tables.list", arguments).await?;
    let listed = listing
        .as_array()
        .filter(|tables| tables.len() <= SHOW_LIMIT)
        .ok_or(ConnectorError::Response)?;
    // A listing from a name may begin with that name's table, already read.
    let unread = match listed.first() {
        Some(first) if !cursor.page.is_empty() && first["name"] == cursor.page.as_str() => {
            &listed[1..]
        }
        _ => &listed[..],
    };
    // At most a page is read; a fifth table is listed again from the fourth.
    let tables = &unread[..unread.len().min(PAGE_SIZE)];
    let exports = context.config["warehouse"].is_string();
    let observed_at_ms = observed_now()?;
    let mut events = Vec::with_capacity(tables.len() * 4);
    let mut identities = HashSet::with_capacity(tables.len());
    for info in tables {
        let mut table = table(container, database, schema, info)?;
        if !identities.insert(table.object_id.clone()) {
            return Err(ConnectorError::Response);
        }
        if info["columns"].is_null() && warehouse::selected(context, &table)? {
            table.columns = columns(context, database, schema, &table.name).await?;
        }
        let arguments = json!({"database":database,"schema":schema,"table":table.name});
        let export = exports.then_some(move |export: warehouse::Export| async move {
            let Some(altered) = last_altered(context, &arguments).await? else {
                return Ok(None);
            };
            let revision = export.revision(&altered);
            let mut fetched = transfer_original(
                context,
                "tables.export",
                arguments.clone(),
                export.file(&revision),
                export.max_bytes,
            )
            .await?;
            // Snowflake cannot read a table as of an alteration, so the export
            // stands only if no alteration landed while it ran. Otherwise the
            // table fails this run and is exported again under its new time.
            if matches!(fetched, Fetched::Original(_)) {
                fetched = match last_altered(context, &arguments).await? {
                    Some(again) if again == altered => fetched,
                    Some(_) => Fetched::Failed("revision_changed"),
                    None => Fetched::Failed("fetch_failed"),
                };
            }
            Ok(Some(Exported { revision, fetched }))
        });
        events.extend(
            warehouse::table_events(context, &WAREHOUSE, &table, observed_at_ms, export).await?,
        );
    }
    // A full listing, or one with a table left unread, continues from the
    // last table read.
    let more = listed.len() == SHOW_LIMIT || unread.len() > tables.len();
    let next = match tables.last() {
        Some(last) if more => Some(last["name"].clone()).filter(Value::is_string),
        _ => None,
    };
    if more && next.is_none() {
        return Err(ConnectorError::Response);
    }
    cursor.advance(next.as_ref())?;
    let complete = cursor.container == schemas.len();
    page(cursor, events, complete)
}

fn page(cursor: Cursor, events: Vec<ConnectorEvent>, complete: bool) -> Result<Page> {
    Ok(Page {
        cursor: serde_json::to_value(cursor).map_err(|_| ConnectorError::Response)?,
        events,
        complete,
    })
}

/// A Snowflake REST `Table`, checked against the schema it was listed in.
/// Snowflake has no table ID, so a table is known by its full name, and a
/// renamed table is a new item.
fn table<'a>(container: &'a str, database: &str, schema: &str, info: &Value) -> Result<Table<'a>> {
    let text = |field: &str| info[field].as_str().filter(|value| !value.is_empty());
    let name = text("name")
        .filter(|name| name.len() <= 255 && !name.chars().any(char::is_control))
        .ok_or(ConnectorError::Response)?;
    // The listing names the schema in its path; each table is checked here.
    if text("database_name").is_some_and(|value| value != database)
        || text("schema_name").is_some_and(|value| value != schema)
    {
        return Err(ConnectorError::Response);
    }
    let table_type = text("table_type").unwrap_or("NORMAL");
    let (kind, stores_data) = match table_type {
        "NORMAL" => ("Table", true),
        "DYNAMIC" => ("Dynamic table", true),
        "HYBRID" => ("Hybrid table", true),
        "ICEBERG" => ("Iceberg table", true),
        "IMMUTABLE" => ("Immutable table", true),
        // An external table reads files in a stage, and an event table holds
        // telemetry; neither is exported.
        "EXTERNAL" => ("External table", false),
        "EVENT" => ("Event table", false),
        _ => ("Table", false),
    };
    let kind = match text("kind") {
        Some("TRANSIENT") => format!("Transient {}", kind.to_lowercase()),
        Some("TEMPORARY") => format!("Temporary {}", kind.to_lowercase()),
        _ => kind.into(),
    };
    Ok(Table {
        container,
        name: name.into(),
        object_id: format!("{database}.{schema}.{name}"),
        kind,
        content_type: TABLE,
        format: None,
        owner: text("owner").map(str::to_owned),
        comment: text("comment").map(str::to_owned),
        columns: info["columns"]
            .as_array()
            .map(Vec::as_slice)
            .unwrap_or_default()
            .iter()
            .map(column)
            .collect(),
        row_count: info["rows"].as_u64(),
        stored_bytes: info["bytes"].as_u64(),
        created_at_ms: text("created_on").and_then(|time| offset_timestamp_ms(time).ok()),
        modified_at_ms: None,
        exportable: stores_data && plain_name(name),
        url: None,
    })
}

fn column(column: &Value) -> Column {
    Column {
        name: column["name"].as_str().unwrap_or_default().into(),
        data_type: column["datatype"].as_str().unwrap_or("unknown").into(),
        nullable: column["nullable"].as_bool(),
        comment: column["comment"].as_str().map(str::to_owned),
    }
}

/// A selected table's columns, when its listing left them out. A table this
/// read cannot reach is described without them.
async fn columns(
    context: &Context,
    database: &str,
    schema: &str,
    name: &str,
) -> Result<Vec<Column>> {
    if name.contains('"') {
        return Ok(vec![]);
    }
    // Quoted, so a name stored in mixed case resolves as stored.
    let arguments = json!({"database":database,"schema":schema,"table":format!("\"{name}\"")});
    match broker_read(context, "tables.get", arguments).await {
        Ok(response) => Ok(response.body["columns"]
            .as_array()
            .map(Vec::as_slice)
            .unwrap_or_default()
            .iter()
            .map(column)
            .collect()),
        Err(ClientError::Provider(failure)) if failure.provider_status == 401 => {
            Err(ConnectorError::Permission)
        }
        Err(ClientError::Provider(_)) => Ok(vec![]),
        Err(error) => Err(error.into()),
    }
}

/// When the table was last altered, which every insert, update and delete
/// moves, so an export is read again when the table's data changes. It is
/// read from the database's information schema, on the configured warehouse.
/// A table this read cannot reach is described instead of exported.
async fn last_altered(context: &Context, arguments: &Value) -> Result<Option<String>> {
    let result = match broker_read(context, "tables.last_altered", arguments.clone()).await {
        Ok(response) => response.body,
        Err(ClientError::Provider(failure)) if failure.provider_status == 401 => {
            return Err(ConnectorError::Permission);
        }
        Err(ClientError::Provider(_)) => return Ok(None),
        Err(error) => return Err(error.into()),
    };
    let altered = result["data"][0][0].as_str().filter(|altered| {
        (1..=64).contains(&altered.len())
            && altered
                .bytes()
                .all(|byte| byte.is_ascii_digit() || b". +-".contains(&byte))
    });
    Ok(altered.map(|altered| format!("altered:{altered}")))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn account_hosts_and_identifiers_resolve_unquoted() {
        for host in [
            "myorg-myaccount.snowflakecomputing.com",
            "xy12345.us-east-2.aws.snowflakecomputing.com",
            "xy12345.us-west-2.privatelink.snowflakecomputing.com",
        ] {
            assert!(account_host(host), "{host}");
        }
        for host in [
            "snowflakecomputing.com",
            "my_org-account.snowflakecomputing.com",
            "evil.com",
            "a.snowflakecomputing.com.evil.com",
        ] {
            assert!(!account_host(host), "{host}");
        }
        assert!(split("ANALYTICS.PUBLIC").is_ok());
        for container in ["analytics.PUBLIC", "ANALYTICS", "A$B.PUBLIC", "1DB.PUBLIC"] {
            assert!(split(container).is_err(), "{container}");
        }
        assert!(authority("XY12345/ADA"));
        assert!(authority("XY12345/ada@example.com"));
        assert!(!authority("ADA"));
    }
}
