use serde_json::Value;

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
