//! Managed Databricks schema inventories through Unity Catalog: every table
//! and view in a selected schema. A container names the schema,
//! "catalog.schema"; the authority is the user's numeric SCIM ID.
//!
//! The connection's configuration names the workspace host, which the broker
//! sends every request to, and optionally the SQL warehouse that exports
//! tables. Without a warehouse every table is described.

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
    common::{Cursor, Response, Result, broker_read, observed_now, request},
    files::transfer_original,
    warehouse::{self, Column, Exported, PAGE_SIZE, Table, Warehouse, plain_name},
};

const WAREHOUSE: Warehouse = Warehouse {
    provider: "databricks",
    description: "databricks-table-v1",
    export: "databricks-table-csv-v1",
};
const TABLE: &str = "application/vnd.databricks.table";
const VIEW: &str = "application/vnd.databricks.view";
/// The hosts of Databricks workspaces on AWS, Azure and Google Cloud. The
/// catalog's `host_patterns` allow exactly these.
const HOST_SUFFIXES: [&str; 3] = [
    ".cloud.databricks.com",
    ".azuredatabricks.net",
    ".gcp.databricks.com",
];

/// Managed Databricks inventories of the tables in selected schemas.
pub struct Databricks;

/// A Unity Catalog object name: at most 255 characters, without a period,
/// space, slash or control character.
fn object_name(value: &str) -> bool {
    (1..=255).contains(&value.chars().count())
        && !value
            .chars()
            .any(|character| matches!(character, '.' | ' ' | '/') || character.is_control())
}

/// A selected schema names a catalog and schema that need no quoting, since
/// the broker binds them through templates.
fn split(container: &str) -> Result<(&str, &str)> {
    warehouse::split(container, plain_name)
}

/// A workspace host, such as dbc-1a2b3c4d-5e6f.cloud.databricks.com or
/// adb-1234567890123456.7.azuredatabricks.net.
pub(crate) fn workspace_host(host: &str) -> bool {
    warehouse::host_under(host, &HOST_SUFFIXES)
}

fn warehouse_id(id: &str) -> bool {
    (1..=64).contains(&id.len()) && id.bytes().all(|byte| byte.is_ascii_alphanumeric())
}

/// The configuration a connection stores: its workspace host and, to export
/// tables, a SQL warehouse ID.
fn config_schema() -> Value {
    json!({"type":"object","properties":{
        "workspace_host":{"type":"string","minLength":1,"maxLength":253},
        "warehouse_id":{"type":"string","pattern":"^[A-Za-z0-9]{1,64}$"}},
        "required":["workspace_host"],"additionalProperties":false})
}

fn validate_context(context: &Context) -> Result<()> {
    let host = context.config["workspace_host"]
        .as_str()
        .unwrap_or_default();
    let warehouse = &context.config["warehouse_id"];
    if context.credential_mode != CredentialMode::Managed
        || !context.complete_inventory
        || !workspace_host(host)
        || !(warehouse.is_null() || warehouse.as_str().is_some_and(warehouse_id))
        || !(1..=20).contains(&context.authority.len())
        || !context.authority.bytes().all(|byte| byte.is_ascii_digit())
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

impl Connector for Databricks {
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
                supported_filters: ["container", "content_type", "created_at", "modified_at"]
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
            if me["id"].as_str() != Some(context.authority.as_str()) {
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
            let (catalog, _) = split(container)?;
            let schema = request(context, "schemas.get", json!({"schema":container})).await?;
            let full_name = schema["full_name"]
                .as_str()
                .filter(|name| name.eq_ignore_ascii_case(container))
                .ok_or(ConnectorError::Response)?;
            Ok(ResourcePage {
                resources: vec![Resource {
                    id: container.clone(),
                    name: full_name.into(),
                    kind: "schema".into(),
                    parent_id: Some(catalog.into()),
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
    let (catalog, schema) = split(container)?;
    let mut arguments = json!({"catalog_name":catalog,"schema_name":schema,
        "max_results":PAGE_SIZE.to_string()});
    if !cursor.page.is_empty() {
        arguments["page_token"] = cursor.page.clone().into();
    }
    let listing = request(context, "tables.list", arguments).await?;
    let tables = match &listing["tables"] {
        Value::Null => &[][..],
        Value::Array(tables) if tables.len() <= PAGE_SIZE => tables,
        _ => return Err(ConnectorError::Response),
    };
    let host = context.config["workspace_host"]
        .as_str()
        .ok_or(ConnectorError::Configuration)?;
    let exports = context.config["warehouse_id"].is_string();
    let observed_at_ms = observed_now()?;
    let mut events = Vec::with_capacity(tables.len() * 2);
    let mut identities = HashSet::with_capacity(tables.len());
    for info in tables {
        let table = table(container, catalog, schema, host, info)?;
        if !identities.insert(table.object_id.clone()) {
            return Err(ConnectorError::Response);
        }
        let arguments = json!({"catalog":catalog,"schema":schema,"table":table.name});
        let table_id = table.object_id.clone();
        let export = exports.then_some(move |export: warehouse::Export| async move {
            let Some(version) = delta_version(context, &arguments, &table_id).await? else {
                return Ok(None);
            };
            let revision = export.revision(&format!("delta:{version}"));
            // The statement reads the version the revision names, so a commit
            // during the export cannot change what is stored under it.
            let mut arguments = arguments;
            arguments["version"] = version.into();
            let fetched = transfer_original(
                context,
                "tables.export",
                arguments,
                export.file(&revision),
                export.max_bytes,
            )
            .await?;
            Ok(Some(Exported { revision, fetched }))
        });
        events.extend(
            warehouse::table_events(context, &WAREHOUSE, &table, observed_at_ms, export).await?,
        );
    }
    cursor.advance(warehouse::next_token(&listing["next_page_token"])?)?;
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

/// A Unity Catalog `TableInfo`, checked against the schema it was listed in.
fn table<'a>(
    container: &'a str,
    catalog: &str,
    schema: &str,
    host: &str,
    info: &Value,
) -> Result<Table<'a>> {
    let text = |field: &str| info[field].as_str().filter(|value| !value.is_empty());
    let table_name = text("name").filter(|value| object_name(value));
    let table_id = text("table_id").filter(|id| {
        id.len() == 36
            && id
                .bytes()
                .all(|byte| byte.is_ascii_hexdigit() || byte == b'-')
    });
    let (Some(table_name), Some(table_id)) = (table_name, table_id) else {
        return Err(ConnectorError::Response);
    };
    // The listing names the schema in its query; each table is checked here.
    if !text("catalog_name").is_some_and(|value| value.eq_ignore_ascii_case(catalog))
        || !text("schema_name").is_some_and(|value| value.eq_ignore_ascii_case(schema))
    {
        return Err(ConnectorError::Response);
    }
    let table_type = text("table_type").unwrap_or("UNKNOWN");
    let (kind, content_type, stores_data) = match table_type {
        "MANAGED" => ("Managed table", TABLE, true),
        "EXTERNAL" => ("External table", TABLE, true),
        "MANAGED_SHALLOW_CLONE" | "EXTERNAL_SHALLOW_CLONE" => ("Shallow clone", TABLE, true),
        "STREAMING_TABLE" => ("Streaming table", TABLE, true),
        // A materialized view cannot be read at a version, so an export could
        // not be pinned to the version its revision names.
        "MATERIALIZED_VIEW" => ("Materialized view", VIEW, false),
        "VIEW" => ("View", VIEW, false),
        "METRIC_VIEW" => ("Metric view", VIEW, false),
        // A foreign table reads another database through federation, so an
        // export would query that database.
        "FOREIGN" => ("Foreign table", TABLE, false),
        _ => ("Table", TABLE, false),
    };
    let time = |field: &str| {
        info[field]
            .as_i64()
            .filter(|time| (0..=9_007_199_254_740_991).contains(time))
    };
    let created_at = time("created_at");
    let updated_at = time("updated_at").or(created_at);
    let columns = info["columns"]
        .as_array()
        .map(Vec::as_slice)
        .unwrap_or_default()
        .iter()
        .map(|column| Column {
            name: column["name"].as_str().unwrap_or_default().into(),
            data_type: column["type_text"]
                .as_str()
                .or_else(|| column["type_name"].as_str())
                .unwrap_or("unknown")
                .into(),
            nullable: column["nullable"].as_bool(),
            comment: column["comment"].as_str().map(str::to_owned),
        })
        .collect();
    Ok(Table {
        container,
        name: table_name.into(),
        object_id: table_id.into(),
        kind: kind.into(),
        content_type,
        format: text("data_source_format").map(str::to_owned),
        owner: text("owner").map(str::to_owned),
        comment: text("comment").map(str::to_owned),
        columns,
        row_count: None,
        stored_bytes: None,
        created_at_ms: created_at,
        modified_at_ms: updated_at,
        exportable: stores_data && plain_name(table_name),
        url: plain_name(table_name)
            .then(|| format!("https://{host}/explore/data/{catalog}/{schema}/{table_name}")),
    })
}

/// The table's Delta version, which every commit raises, so an export is
/// read again exactly when the table's data changes, and reads that version.
/// Unity Catalog reports it only for one table at a time, in its Delta
/// metadata. A table without one is described instead of exported, and so is
/// one this read cannot reach.
async fn delta_version(
    context: &Context,
    arguments: &Value,
    table_id: &str,
) -> Result<Option<String>> {
    let mut arguments = arguments.clone();
    arguments["include_delta_metadata"] = "true".into();
    let table = match broker_read(context, "tables.get", arguments).await {
        Ok(response) => response.body,
        Err(ClientError::Provider(failure)) if failure.provider_status == 401 => {
            return Err(ConnectorError::Permission);
        }
        Err(ClientError::Provider(_)) => return Ok(None),
        Err(error) => return Err(error.into()),
    };
    if table["table_id"].as_str() != Some(table_id) {
        return Ok(None);
    }
    let version = table["delta_runtime_properties_kvpairs"]["delta_runtime_properties"]
        ["delta.lastUpdateVersion"]
        .as_str()
        .filter(|version| {
            (1..=20).contains(&version.len()) && version.bytes().all(|byte| byte.is_ascii_digit())
        });
    Ok(version.map(str::to_owned))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn workspace_hosts_name_a_databricks_cloud() {
        for host in [
            "dbc-1a2b3c4d-5e6f.cloud.databricks.com",
            "acme.cloud.databricks.com",
            "adb-1234567890123456.7.azuredatabricks.net",
            "1234567890123456.7.gcp.databricks.com",
        ] {
            assert!(workspace_host(host), "{host}");
        }
        for host in [
            "cloud.databricks.com",
            ".cloud.databricks.com",
            "evil.com",
            "dbc.cloud.databricks.com.evil.com",
            "DBC.cloud.databricks.com",
            "-a.cloud.databricks.com",
            "a..b.azuredatabricks.net",
            "a/b.cloud.databricks.com",
        ] {
            assert!(!workspace_host(host), "{host}");
        }
    }
}
