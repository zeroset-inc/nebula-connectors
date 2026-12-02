use std::collections::BTreeMap;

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
