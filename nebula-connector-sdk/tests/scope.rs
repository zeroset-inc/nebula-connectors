use nebula_connector_sdk::{
    protocol::ItemMetadata,
    scope::{Filter, Recursion},
};
use serde::Deserialize;
use serde_json::{Value, json};

#[derive(Deserialize)]
struct Case {
    name: String,
    scope: Value,
    recurring: bool,
    supported: Vec<String>,
    #[serde(default)]
    recursion: Recursion,
    valid: bool,
    metadata: Option<Value>,
    selection: Option<String>,
    reason: Option<String>,
}

#[test]
fn shared_scope_cases_match_service_selection() {
    for fixture in [
        include_str!("../fixtures/scope-v1.json"),
        include_str!("../fixtures/scope-v2.json"),
    ] {
        check_cases(serde_json::from_str(fixture).unwrap());
    }
}

fn check_cases(cases: Vec<Case>) {
    for case in cases {
        let result = Filter::parse(
            &serde_json::to_vec(&case.scope).unwrap(),
            case.recurring,
            &case.supported,
        )
        .and_then(|filter| filter.validate_recursion(case.recursion).map(|()| filter));
        assert_eq!(result.is_ok(), case.valid, "{}", case.name);
        if case.valid {
            let filter = result.unwrap();
            let metadata: ItemMetadata = serde_json::from_value(case.metadata.unwrap()).unwrap();
            let selection = filter.select(&metadata);
            assert_eq!(
                selection.selection(),
                case.selection.unwrap(),
                "{}",
                case.name
            );
            assert_eq!(selection.reason(), case.reason.unwrap(), "{}", case.name);
        }
    }
}

#[test]
fn scope_count_and_utf8_bounds_apply_before_provider_work() {
    let supported = vec!["container".into(), "content_type".into()];
    let parse =
        |value: Value| Filter::parse(&serde_json::to_vec(&value).unwrap(), false, &supported);
    assert!(parse(json!({"containers":["é".repeat(2048)]})).is_ok());
    assert!(parse(json!({"containers":["é".repeat(2049)]})).is_err());
    assert!(
        parse(json!({"containers":(0..256).map(|n|n.to_string()).collect::<Vec<_>>()})).is_ok()
    );
    assert!(
        parse(json!({"containers":(0..257).map(|n|n.to_string()).collect::<Vec<_>>()})).is_err()
    );
    assert!(parse(json!({"containers":["a"],"content_types":(0..64).map(|n|n.to_string()).collect::<Vec<_>>()})).is_ok());
    assert!(parse(json!({"containers":["a"],"content_types":(0..65).map(|n|n.to_string()).collect::<Vec<_>>()})).is_err());
    assert!(parse(json!({"containers":(0..256).map(|n|format!("{n}{}", "x".repeat(300))).collect::<Vec<_>>()})).is_err());
    assert!(
        Filter::parse(
            br#"{"containers":["a"],"containers":["b"]}"#,
            false,
            &supported
        )
        .is_err()
    );
}

#[test]
fn version_two_reports_each_subfolder_choice_within_the_include_ceiling() {
    let supported = vec!["container".into()];
    let include = |count: usize| {
        let entries: Vec<Value> = (0..count)
            .map(|n| json!({"id":n.to_string(),"recursive":n % 2 == 0}))
            .collect();
        serde_json::to_vec(&json!({"version":2,"include":entries})).unwrap()
    };
    let filter = Filter::parse(&include(256), false, &supported).unwrap();
    assert_eq!(filter.containers().len(), 256);
    assert!(filter.includes_subfolders("0"));
    assert!(!filter.includes_subfolders("1"));
    assert!(Filter::parse(&include(257), false, &supported).is_err());
    let version_one = Filter::parse(br#"{"containers":["0"]}"#, false, &supported).unwrap();
    assert!(!version_one.includes_subfolders("0"));
}
