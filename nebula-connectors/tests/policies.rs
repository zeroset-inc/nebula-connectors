use std::collections::BTreeMap;

use nebula_connector_sdk::connector::effective_specification;
use nebula_connectors::{databricks::Databricks, snowflake::Snowflake};
use serde_json::Value;

#[test]
fn quota_rules_that_share_a_bucket_agree_across_catalogs() {
    let policies = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("policies");
    let mut buckets = BTreeMap::new();
    let mut catalogs = 0;
    for entry in std::fs::read_dir(policies).unwrap() {
        let path = entry.unwrap().path();
        if path.extension().is_none_or(|extension| extension != "json") {
            continue;
        }
        let catalog: Value = serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
        for operation in catalog["operations"].as_array().unwrap() {
            for rule in operation["quotas"].as_array().unwrap() {
                let bucket = format!("{}:{}:{}", rule["namespace"], rule["scope"], rule["name"]);
                let limits = [
                    &rule["capacity"],
                    &rule["window_seconds"],
                    &rule["concurrency"],
                ]
                .map(Value::clone);
                let (first, source) = buckets
                    .entry(bucket.clone())
                    .or_insert_with(|| (limits.clone(), path.clone()));
                assert_eq!(
                    *first,
                    limits,
                    "{bucket} in {} and {}",
                    source.display(),
                    path.display()
                );
            }
        }
        catalogs += 1;
    }
    assert!(catalogs >= 13);
}

#[test]
fn microsoft_operations_use_the_buckets_their_limits_were_derived_for() {
    let policies = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("policies");
    for (catalog, buckets) in [
        ("onedrive-v1.json", &["sharepoint_online_user"][..]),
        ("sharepoint-v1.json", &["sharepoint_online_user"][..]),
        ("outlook-v1.json", &["outlook_mailbox"][..]),
        ("teams-v1.json", &["teams_channel", "teams_setup"][..]),
    ] {
        let value: Value =
            serde_json::from_slice(&std::fs::read(policies.join(catalog)).unwrap()).unwrap();
        for operation in value["operations"].as_array().unwrap() {
            for rule in operation["quotas"].as_array().unwrap() {
                assert!(
                    rule["namespace"] == "microsoft_graph"
                        && rule["scope"] == "account"
                        && buckets.iter().any(|name| rule["name"] == *name),
                    "{catalog} {} uses {rule}",
                    operation["id"]
                );
            }
        }
    }
}

#[test]
fn warehouse_catalogs_send_every_request_to_the_configured_host() {
    let policies = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("policies");
    for (catalog, connector, operations) in [
        (
            "databricks-v1.json",
            effective_specification(&Databricks),
            &[
                "me.get",
                "schemas.get",
                "tables.list",
                "tables.get",
                "tables.export",
                "setup.catalogs.list",
                "setup.schemas.list",
            ][..],
        ),
        (
            "snowflake-v1.json",
            effective_specification(&Snowflake),
            &[
                "me.get",
                "schemas.get",
                "tables.list",
                "tables.get",
                "tables.last_altered",
                "tables.export",
                "setup.databases.list",
                "setup.schemas.list",
            ][..],
        ),
    ] {
        let value: Value =
            serde_json::from_slice(&std::fs::read(policies.join(catalog)).unwrap()).unwrap();
        assert_eq!(value["provider"], connector.provider.as_str());
        let host = format!(
            "{{config.{}}}",
            connector.config_schema["required"][0].as_str().unwrap()
        );
        let found = value["operations"].as_array().unwrap();
        assert_eq!(
            found
                .iter()
                .map(|operation| operation["id"].as_str().unwrap())
                .collect::<Vec<_>>(),
            operations
        );
        for operation in found {
            assert_eq!(
                operation["host"],
                host.as_str(),
                "{catalog} {}",
                operation["id"]
            );
            for pattern in operation["host_patterns"].as_array().unwrap() {
                assert!(
                    pattern.as_str().unwrap().starts_with("*."),
                    "{catalog} {pattern}"
                );
            }
        }
        let exports: Vec<_> = found
            .iter()
            .filter(|operation| operation["response"] == "statement_csv")
            .collect();
        assert_eq!(exports.len(), 1, "{catalog}");
        assert_eq!(exports[0]["id"], "tables.export");
        assert_eq!(exports[0]["max_response_bytes"], 64 << 20);
    }
}
