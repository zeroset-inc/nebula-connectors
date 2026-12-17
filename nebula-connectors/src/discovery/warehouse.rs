//! Warehouse pickers list catalogs or databases, then the schemas inside one,
//! which are what a connection selects.
use super::{Error, Operation, Resource, Result, common::*};
use serde_json::{Value, json};

/// Schemas every catalog or database has, which describe the warehouse
/// itself rather than data.
const SYSTEM_SCHEMAS: [&str; 1] = ["information_schema"];
/// Names asked for per Snowflake listing. A full listing continues from the
/// last name it returned.
const SNOWFLAKE_LIMIT: usize = 100;

/// A Databricks catalog or schema name the adapter reads.
fn databricks_name(value: &str) -> bool {
    (1..=255).contains(&value.len())
        && value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || b"_-".contains(&byte))
}

/// A Snowflake database or schema name the adapter reads: an unquoted,
/// uppercase identifier without `$`.
fn snowflake_name(value: &str) -> bool {
    (1..=255).contains(&value.len())
        && !value.starts_with(|first: char| first.is_ascii_digit())
        && value
            .bytes()
            .all(|byte| byte.is_ascii_uppercase() || byte.is_ascii_digit() || byte == b'_')
}

fn system_schema(name: &str) -> bool {
    SYSTEM_SCHEMAS.contains(&name.to_ascii_lowercase().as_str())
}

pub(super) fn plan(
    provider: &str,
    parent: &str,
    _query: &str,
    next: &str,
) -> Result<Option<Operation>> {
    if next.len() > 2048 {
        return Err(Error::InvalidCursor);
    }
    let (name, mut args, continuation) = match provider {
        "databricks" if parent.is_empty() => (
            "setup.catalogs.list",
            json!({"max_results":"100"}),
            "page_token",
        ),
        "databricks" if databricks_name(parent) => (
            "setup.schemas.list",
            json!({"catalog_name":parent,"max_results":"100"}),
            "page_token",
        ),
        "snowflake" if parent.is_empty() => (
            "setup.databases.list",
            json!({"showLimit":SNOWFLAKE_LIMIT.to_string()}),
            "fromName",
        ),
        "snowflake" if snowflake_name(parent) => (
            "setup.schemas.list",
            json!({"database":parent,"showLimit":SNOWFLAKE_LIMIT.to_string()}),
            "fromName",
        ),
        "databricks" | "snowflake" => return Err(Error::InvalidCursor),
        _ => return Err(Error::Unavailable),
    };
    if !next.is_empty() {
        args[continuation] = next.into();
    }
    operation(name, args)
}

pub(super) fn interpret(
    provider: &str,
    parent: &str,
    query: &str,
    page_token: &str,
    value: &Value,
) -> Result<(Vec<Resource>, String)> {
    match provider {
        "databricks" => databricks(parent, query, value),
        "snowflake" => snowflake(parent, query, page_token, value),
        _ => Err(Error::Unavailable),
    }
}

fn databricks(parent: &str, query: &str, value: &Value) -> Result<(Vec<Resource>, String)> {
    let mut items = vec![];
    if parent.is_empty() {
        for row in rows(value, "catalogs")? {
            let name = text(row, "name");
            if databricks_name(name) && matches(name, query) {
                items.push(resource(name, name, "catalog", "", true, false));
            }
        }
    } else {
        for row in rows(value, "schemas")? {
            let name = text(row, "name");
            if databricks_name(name)
                && text(row, "catalog_name").eq_ignore_ascii_case(parent)
                && !system_schema(name)
                && matches(name, query)
            {
                let id = format!("{parent}.{name}");
                items.push(resource(&id, name, "schema", parent, false, true));
            }
        }
    }
    let next = match &value["next_page_token"] {
        Value::Null => String::new(),
        Value::String(token) if token.len() <= 2048 => token.clone(),
        _ => return Err(Error::Unavailable),
    };
    Ok((items, next))
}

/// Snowflake lists an array of names. A listing from a name may or may not
/// repeat that name's row, so a repeat is dropped, and a full listing
/// continues from its last name. A database or schema whose name the adapter
/// cannot read unquoted is listed but cannot be selected.
fn snowflake(
    parent: &str,
    query: &str,
    page_token: &str,
    value: &Value,
) -> Result<(Vec<Resource>, String)> {
    let listed = value.as_array().ok_or(Error::Unavailable)?;
    if listed.len() > SNOWFLAKE_LIMIT {
        return Err(Error::Unavailable);
    }
    let mut items = vec![];
    for row in listed {
        let name = text(row, "name");
        if name.is_empty() || name.len() > 255 || !page_token.is_empty() && name == page_token {
            continue;
        }
        let readable = snowflake_name(name);
        if parent.is_empty() {
            if label_valid(name) && matches(name, query) {
                items.push(resource(name, name, "database", "", readable, false));
            }
        } else if text(row, "database_name") == parent
            && !system_schema(name)
            && label_valid(name)
            && matches(name, query)
        {
            let id = format!("{parent}.{name}");
            items.push(resource(&id, name, "schema", parent, false, readable));
        }
    }
    let next = match listed.last() {
        Some(last) if listed.len() == SNOWFLAKE_LIMIT => text(last, "name").to_owned(),
        _ => String::new(),
    };
    Ok((items, next))
}
