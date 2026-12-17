//! Table descriptions and exports shared by the warehouse adapters.
//!
//! A warehouse adapter syncs each table of a selected schema as up to two
//! items. Every table is described as a Markdown document, with its columns,
//! types and comments. A table that stores data is also exported as a CSV
//! original, under its own object ID, which the engine builds into a table.
//! The engine keeps a source a document or a table for good, so the two never
//! share an object: an export that cannot be read leaves its own item skipped
//! or failed, and the description stands either way.

use std::future::Future;

use nebula_connector_sdk::{
    ConnectorError, Context,
    client::TransferFile,
    connector::stable_id,
    protocol::{ConnectorEvent, ItemMetadata},
    scope::Selection,
};
use serde_json::{Value, json};

use crate::{common::Result, files::Fetched};

/// Tables per page. Each costs up to four events, its description's and its
/// export's, and up to `MAX_TEXT_BYTES` of description, so four keep a page
/// within the runner's 98 events and 1 MiB batch.
pub(crate) const PAGE_SIZE: usize = 4;
/// The longest description. Columns past it are counted, not listed.
pub(crate) const MAX_TEXT_BYTES: usize = 96 << 10;
/// The largest CSV export, the service's ceiling for an original it holds.
/// The catalogs' export operations allow exactly this much.
pub(crate) const MAX_EXPORT_BYTES: u64 = 64 << 20;
/// Longest table comment kept in the description; column comments keep
/// `MAX_CELL_CHARS`.
const MAX_COMMENT_CHARS: usize = 8192;
const MAX_CELL_CHARS: usize = 1024;
/// The most UTF-8 bytes a searchable metadata string may hold.
const MAX_METADATA_BYTES: usize = 1024;
/// Room kept for the line that counts the columns left out.
const OMITTED_LINE_BYTES: usize = 64;

/// What one warehouse adapter names its items and representations.
pub(crate) struct Warehouse {
    pub(crate) provider: &'static str,
    /// The description's representation version.
    pub(crate) description: &'static str,
    /// The CSV export's representation, which names its source revisions.
    pub(crate) export: &'static str,
}

pub(crate) struct Column {
    pub(crate) name: String,
    pub(crate) data_type: String,
    pub(crate) nullable: Option<bool>,
    pub(crate) comment: Option<String>,
}

/// One table as its warehouse lists it.
pub(crate) struct Table<'a> {
    /// The selected schema, "catalog.schema" or "DATABASE.SCHEMA".
    pub(crate) container: &'a str,
    pub(crate) name: String,
    /// The warehouse's stable identity for the table.
    pub(crate) object_id: String,
    /// How the description names its kind, such as "Managed table".
    pub(crate) kind: String,
    /// The item's content type, which scope filters match: one for tables
    /// and one for views.
    pub(crate) content_type: &'static str,
    pub(crate) format: Option<String>,
    pub(crate) owner: Option<String>,
    pub(crate) comment: Option<String>,
    pub(crate) columns: Vec<Column>,
    pub(crate) row_count: Option<u64>,
    /// Bytes the warehouse stores for the table. An export is at least this
    /// large, so a larger table is not exported.
    pub(crate) stored_bytes: Option<u64>,
    pub(crate) created_at_ms: Option<i64>,
    /// When the table last changed, where the listing says.
    pub(crate) modified_at_ms: Option<i64>,
    /// Whether the table stores data an export can read. A view, a foreign
    /// table or a table whose name needs quoting has no export item.
    pub(crate) exportable: bool,
    pub(crate) url: Option<String>,
}

/// A table's CSV export, for the broker to store as an original.
pub(crate) struct Export {
    pub(crate) object_id: String,
    pub(crate) filename: String,
    pub(crate) max_bytes: u64,
    representation: &'static str,
}

impl Export {
    /// The export's source revision, for a tag that changes whenever the
    /// table's data changes, such as a Delta version.
    pub(crate) fn revision(&self, data_tag: &str) -> String {
        stable_id(
            self.representation,
            &[self.object_id.as_bytes(), data_tag.as_bytes()],
        )
    }

    pub(crate) fn file<'a>(&'a self, revision: &'a str) -> TransferFile<'a> {
        TransferFile {
            object_id: &self.object_id,
            revision,
            filename: &self.filename,
            content_type: "text/csv",
            unverified_upload: None,
        }
    }
}

/// What an export did, under the revision it read.
pub(crate) struct Exported {
    pub(crate) revision: String,
    pub(crate) fetched: Fetched,
}

/// A name an export can quote in a statement and a broker template.
pub(crate) fn plain_name(name: &str) -> bool {
    (1..=255).contains(&name.len())
        && name
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || b"_-".contains(&byte))
}

impl Table<'_> {
    pub(crate) fn full_name(&self) -> String {
        format!("{}.{}", self.container, self.name)
    }

    fn filename(&self) -> String {
        format!("{}.csv", self.full_name())
    }
}

/// The table as Markdown: its name, kind and owner, its comment, then one row
/// per column. Columns that do not fit in `MAX_TEXT_BYTES` are counted.
pub(crate) fn describe(table: &Table<'_>) -> String {
    let mut text = format!("# {}\n\n{}", table.full_name(), table.kind);
    if let Some(format) = &table.format {
        text.push_str(&format!(" · {format}"));
    }
    if let Some(owner) = &table.owner {
        text.push_str(&format!(" · owner: {}", cell(owner)));
    }
    if let Some(rows) = table.row_count {
        text.push_str(&format!(" · {rows} rows"));
    }
    text.push('\n');
    if let Some(comment) = table
        .comment
        .as_deref()
        .map(str::trim)
        .filter(|comment| !comment.is_empty())
    {
        text.push('\n');
        text.extend(comment.chars().take(MAX_COMMENT_CHARS));
        text.push('\n');
    }
    if table.columns.is_empty() {
        return text;
    }
    text.push_str("\n## Columns\n\n| Column | Type | Description |\n| --- | --- | --- |\n");
    for (listed, column) in table.columns.iter().enumerate() {
        let mut data_type = cell(&column.data_type);
        if column.nullable == Some(false) {
            data_type.push_str(" not null");
        }
        let comment = column.comment.as_deref().map(cell).unwrap_or_default();
        let row = format!("| {} | {data_type} | {comment} |\n", cell(&column.name));
        if text.len() + row.len() + OMITTED_LINE_BYTES > MAX_TEXT_BYTES {
            let omitted = table.columns.len() - listed;
            text.push_str(&format!("\n{omitted} more columns are not listed.\n"));
            break;
        }
        text.push_str(&row);
    }
    text
}

/// A value fit for one Markdown table cell: one line, no pipes, bounded.
fn cell(value: &str) -> String {
    value
        .trim()
        .chars()
        .take(MAX_CELL_CHARS)
        .map(|character| match character {
            '|' => '/',
            character if character.is_control() => ' ',
            character => character,
        })
        .collect()
}

/// The metadata scope filters match a table's description by.
fn metadata(table: &Table<'_>) -> Result<ItemMetadata> {
    item_metadata(table, table.content_type, &table.full_name())
}

/// The metadata scope filters match one of a table's items by.
fn item_metadata(table: &Table<'_>, content_type: &str, path: &str) -> Result<ItemMetadata> {
    let mut metadata = json!({"container_id":table.container,"path":path,
        "content_type":content_type});
    if let Some(created) = table.created_at_ms {
        metadata["created_at_ms"] = created.into();
    }
    if let Some(modified) = table.modified_at_ms {
        metadata["modified_at_ms"] = modified.into();
    }
    serde_json::from_value(metadata).map_err(|_| ConnectorError::Response)
}

/// Whether the scope selects the table, so an adapter can skip reading more
/// about one it excludes.
pub(crate) fn selected(context: &Context, table: &Table<'_>) -> Result<bool> {
    Ok(context.scope.select(&metadata(table)?) == Selection::Selected)
}

/// The table's items: its description, and its export when the table is
/// exportable and the adapter can export. Each item is observed and, when
/// selected, changed. `export` runs only for a selected export the engine
/// accepts: it reads the table's data tag, transfers the CSV under that
/// revision and answers what the transfer did, or `None` for a table without
/// a tag.
pub(crate) async fn table_events<F>(
    context: &Context,
    warehouse: &Warehouse,
    table: &Table<'_>,
    observed_at_ms: i64,
    export: Option<impl FnOnce(Export) -> F>,
) -> Result<Vec<ConnectorEvent>>
where
    F: Future<Output = Result<Option<Exported>>>,
{
    let description = describe(table);
    let described = stable_id(
        warehouse.description,
        &[table.object_id.as_bytes(), description.as_bytes()],
    );
    let metadata = metadata(table)?;
    let selection = context.scope.select(&metadata);
    let fetched = match selection {
        Selection::Selected => Fetched::Text(description),
        _ => Fetched::Skipped(selection.reason()),
    };
    let mut events = item_events(
        context,
        warehouse,
        table,
        Item {
            object_id: &table.object_id,
            path: &table.full_name(),
            revision: &described,
            metadata,
            selection,
            fetched,
        },
        observed_at_ms,
    )?;
    let (true, Some(export)) = (table.exportable, export) else {
        return Ok(events);
    };
    let filename = table.filename();
    let metadata = item_metadata(table, "text/csv", &filename)?;
    let selection = context.scope.select(&metadata);
    let request = Export {
        object_id: format!("{}/csv", table.object_id),
        filename,
        max_bytes: MAX_EXPORT_BYTES,
        representation: warehouse.export,
    };
    // The revision of an export that read no data tag.
    let untagged = request.revision("");
    let (revision, fetched) = if selection == Selection::Selected {
        let eligibility = context
            .service
            .source_eligibility(
                &context.run,
                &request.filename,
                "text/csv",
                table.stored_bytes,
            )
            .await?;
        let max_bytes = eligibility.max_bytes.min(MAX_EXPORT_BYTES);
        match eligibility.reason {
            Some(reason) => (untagged, Fetched::Skipped(reason.as_str())),
            None if table.stored_bytes.is_some_and(|size| size > max_bytes) => {
                (untagged, Fetched::Skipped("too_large"))
            }
            None => {
                let object_id = request.object_id.clone();
                let exported = export(Export {
                    max_bytes,
                    ..request
                })
                .await?;
                match exported {
                    Some(Exported { revision, fetched }) => {
                        events.extend(item_events(
                            context,
                            warehouse,
                            table,
                            Item {
                                object_id: &object_id,
                                path: &table.filename(),
                                revision: &revision,
                                metadata,
                                selection,
                                fetched,
                            },
                            observed_at_ms,
                        )?);
                        return Ok(events);
                    }
                    None => (untagged, Fetched::Skipped("unsupported")),
                }
            }
        }
    } else {
        (untagged, Fetched::Skipped(selection.reason()))
    };
    events.extend(item_events(
        context,
        warehouse,
        table,
        Item {
            object_id: &format!("{}/csv", table.object_id),
            path: &table.filename(),
            revision: &revision,
            metadata,
            selection,
            fetched,
        },
        observed_at_ms,
    )?);
    Ok(events)
}

/// One of a table's items, as an adapter read it.
struct Item<'a> {
    object_id: &'a str,
    /// The path the item's searchable title names.
    path: &'a str,
    revision: &'a str,
    metadata: ItemMetadata,
    selection: Selection,
    fetched: Fetched,
}

/// An item's observation and, when it is selected, its change: an upsert of
/// what was read, or a presence for an item skipped or failed.
fn item_events(
    context: &Context,
    warehouse: &Warehouse,
    table: &Table<'_>,
    item: Item<'_>,
    observed_at_ms: i64,
) -> Result<Vec<ConnectorEvent>> {
    let Item {
        object_id,
        path,
        revision,
        metadata,
        selection,
        fetched,
    } = item;
    let mut source =
        json!({"authority":context.authority,"object_id":object_id,"revision":revision});
    if let Some(link) = table
        .url
        .as_deref()
        .filter(|link| link.starts_with("https://") && link.len() <= 8192)
    {
        source["url"] = link.into();
    }
    let observation_id = stable_id(
        &format!("{}-observation-v1", warehouse.provider),
        &[
            context.run.scan_id.as_bytes(),
            context.run.id.as_bytes(),
            &context.run.fence.to_be_bytes(),
            &context.run.next_sequence.to_be_bytes(),
            context.authority.as_bytes(),
            object_id.as_bytes(),
            revision.as_bytes(),
        ],
    );
    let (outcome, reason) = match (selection, &fetched) {
        (Selection::Excluded, _) => ("skipped", selection.reason()),
        (Selection::MissingMetadata, _) => ("failed", selection.reason()),
        (_, Fetched::Skipped(reason)) => ("skipped", *reason),
        (_, Fetched::Failed(reason)) => ("failed", *reason),
        (_, Fetched::Text(_) | Fetched::Original(_)) => ("fetched", "in_scope"),
    };
    let mut events = vec![
        json!({"type":"item_observed","observation_id":observation_id,
        "scan_id":context.run.scan_id,"source":source,"observed_at_ms":observed_at_ms,
        "metadata":metadata,"selection":selection.selection(),"outcome":outcome,"reason":reason}),
    ];
    if let Fetched::Original(transfer) = &fetched {
        events[0]["sha256"] = transfer.sha256.as_str().into();
    }
    if selection == Selection::Selected {
        let kind = if outcome == "fetched" {
            "upsert"
        } else {
            "presence"
        };
        let mut change = json!({"type":kind,"change_id":stable_id(&format!("{}-change-v1", warehouse.provider), &[observation_id.as_bytes(),kind.as_bytes()]),
            "observation_id":observation_id,"source":source,"observed_at_ms":observed_at_ms});
        let content = match fetched {
            Fetched::Text(text) => Some(
                json!({"kind":"text","text":text,"media_type":"text/markdown",
                "representation_version":warehouse.description}),
            ),
            Fetched::Original(transfer) => Some(
                json!({"kind":"file","upload_id":transfer.upload_id,"sha256":transfer.sha256,
                "byte_length":transfer.byte_length,"filename":table.filename(),
                "media_type":"text/csv","representation":"original"}),
            ),
            _ => None,
        };
        if let Some(content) = content {
            change["permissions"] = json!({"state":"unavailable"});
            change["metadata"] = change_metadata(warehouse, table, object_id, path);
            change["content"] = content;
        }
        events.push(change);
    }
    events
        .into_iter()
        .map(|event| serde_json::from_value(event).map_err(|_| ConnectorError::Response))
        .collect()
}

/// The longest prefix of `text` within `max_bytes`, cut between characters.
fn within(text: &str, max_bytes: usize) -> &str {
    let mut end = max_bytes.min(text.len());
    while !text.is_char_boundary(end) {
        end -= 1;
    }
    &text[..end]
}

/// Searchable metadata for either item. The table's own comment is kept here
/// too, so its export carries it.
fn change_metadata(warehouse: &Warehouse, table: &Table<'_>, item_id: &str, path: &str) -> Value {
    let bounded = |text: &str| within(text, MAX_METADATA_BYTES).to_owned();
    let mut metadata = json!({"provider":warehouse.provider,"item_id":item_id,
        "title":bounded(path),"table":bounded(&table.name),"container_id":table.container,
        "kind":bounded(&table.kind),"columns":table.columns.len()});
    if let Some(owner) = &table.owner {
        metadata["owner"] = bounded(owner).into();
    }
    if let Some(comment) = &table.comment {
        metadata["comment"] = bounded(comment.trim()).into();
    }
    metadata
}

/// Whether `host` is a subdomain of one of `suffixes`, each starting with a
/// period: lowercase DNS labels, none empty or edged with a hyphen.
pub(crate) fn host_under(host: &str, suffixes: &[&str]) -> bool {
    suffixes.iter().any(|suffix| {
        host.strip_suffix(suffix).is_some_and(|prefix| {
            prefix.len() <= 128
                && prefix.split('.').all(|label| {
                    (1..=63).contains(&label.len())
                        && !label.starts_with('-')
                        && !label.ends_with('-')
                        && label.bytes().all(|byte| {
                            byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'-'
                        })
                })
        })
    })
}

/// Splits a "parent.schema" container whose parts each satisfy `valid`.
pub(crate) fn split(container: &str, valid: impl Fn(&str) -> bool) -> Result<(&str, &str)> {
    container
        .split_once('.')
        .filter(|(parent, schema)| valid(parent) && valid(schema))
        .ok_or(ConnectorError::Configuration)
}

/// The next page token a listing returned: absent, null or empty ends it.
pub(crate) fn next_token(value: &Value) -> Result<Option<&Value>> {
    match value {
        Value::Null => Ok(None),
        Value::String(token) if token.is_empty() => Ok(None),
        token @ Value::String(_) => Ok(Some(token)),
        _ => Err(ConnectorError::Response),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn table(columns: usize, comment: &str) -> Table<'static> {
        Table {
            container: "main.sales",
            name: "orders".into(),
            object_id: "t1".into(),
            kind: "Managed table".into(),
            content_type: "application/vnd.databricks.table",
            format: Some("DELTA".into()),
            owner: Some("ada@example.com".into()),
            comment: Some("Orders by day.".into()),
            columns: (0..columns)
                .map(|index| Column {
                    name: format!("column_{index}"),
                    data_type: "bigint".into(),
                    nullable: Some(index != 0),
                    comment: Some(comment.into()),
                })
                .collect(),
            row_count: None,
            stored_bytes: None,
            created_at_ms: None,
            modified_at_ms: None,
            exportable: false,
            url: None,
        }
    }

    #[test]
    fn a_description_lists_columns_as_one_line_cells() {
        assert_eq!(
            describe(&table(2, "Day | total\nin USD")),
            "# main.sales.orders\n\nManaged table · DELTA · owner: ada@example.com\n\nOrders by day.\n\n\
             ## Columns\n\n| Column | Type | Description |\n| --- | --- | --- |\n\
             | column_0 | bigint not null | Day / total in USD |\n\
             | column_1 | bigint | Day / total in USD |\n"
        );
    }

    #[test]
    fn a_wide_table_counts_the_columns_that_do_not_fit() {
        let text = describe(&table(5000, &"x".repeat(100)));
        assert!(text.len() <= MAX_TEXT_BYTES, "{}", text.len());
        let listed = text.matches("| column_").count();
        assert!(listed > 100 && listed < 5000);
        assert!(text.ends_with(&format!(
            "\n{} more columns are not listed.\n",
            5000 - listed
        )));
    }

    #[test]
    fn metadata_strings_are_cut_by_bytes_between_characters() {
        let comment = "表".repeat(400);
        let mut wide = table(1, "");
        wide.comment = Some(comment.clone());
        wide.owner = Some("é".repeat(1024));
        let warehouse = Warehouse {
            provider: "databricks",
            description: "databricks-table-v1",
            export: "databricks-table-csv-v1",
        };
        let metadata = change_metadata(&warehouse, &wide, "t1", "main.sales.orders");
        let comment_kept = metadata["comment"].as_str().unwrap();
        assert_eq!(comment_kept.len(), 1023, "341 three-byte characters");
        assert!(comment.starts_with(comment_kept));
        assert_eq!(metadata["owner"].as_str().unwrap().len(), 1024);
        assert_eq!(within("abc", 1024), "abc");
    }

    #[test]
    fn containers_split_into_valid_parts() {
        let simple = |part: &str| !part.is_empty() && part.bytes().all(|b| b.is_ascii_lowercase());
        assert_eq!(split("main.sales", simple).unwrap(), ("main", "sales"));
        for invalid in ["main", "main.", ".sales", "main.sales.orders", "Main.sales"] {
            assert!(split(invalid, simple).is_err(), "{invalid}");
        }
        assert!(next_token(&Value::Null).unwrap().is_none());
        assert!(next_token(&json!("")).unwrap().is_none());
        assert_eq!(next_token(&json!("p2")).unwrap(), Some(&json!("p2")));
        assert!(next_token(&json!(2)).is_err());
    }
}
