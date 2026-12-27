use cuemesh_core::notification::NotificationPolicy;
use serde_json::{json, Value};

fn policy(value: Value) -> NotificationPolicy {
    let policy: NotificationPolicy = serde_json::from_value(value.clone()).unwrap();
    assert_eq!(serde_json::to_value(&policy).unwrap(), value);
    policy
}

#[test]
fn policies_only_match_the_declared_outcomes() {
    let always = policy(json!("always"));
    let silent = policy(json!("silent"));
    let failure = policy(json!({"mode":"on_condition","conditions":["failed"]}));
    let attention =
        policy(json!({"mode":"on_condition","conditions":["needs_input","needs_approval"]}));
    let rules = policy(
        json!({"mode":"on_condition","conditions":["cancelled",{"result_contains":"告警"}]}),
    );
    assert!(!always.filters_outcomes());
    for item in [&always, &silent, &failure, &attention, &rules] {
        assert!(item.allows("needs_input", None));
        assert!(item.allows("needs_approval", None));
    }
    for item in [&silent, &failure] {
        assert!(item.filters_outcomes());
        assert!(item.allows("failed", None));
        assert!(!item.allows("completed", Some("failed")));
        assert!(!item.allows("retry_wait", None));
        assert!(!item.allows("cancelled", None));
    }
    assert!(!attention.allows("failed", None));
    assert!(rules.allows("completed", Some("CPU 告警")));
    assert!(!rules.allows("completed", Some("OK")));
    assert!(!rules.allows("completed", None));
    assert!(!rules.allows("failed", Some("告警")));
    assert!(rules.allows("cancelled", None));
}

#[test]
fn invalid_or_unbounded_rules_are_rejected() {
    for invalid in [
        json!("quiet"),
        json!("on_condition"),
        json!({"mode":"on_condition","conditions":[]}),
        json!({"mode":"on_condition","conditions":["failure"]}),
        json!({"mode":"on_condition","conditions":["failed"],"typo":true}),
        json!({"mode":"silent","conditions":["cancelled"]}),
        json!({"mode":"on_condition","conditions":vec!["failed"; 17]}),
        json!({"mode":"on_condition","conditions":[{"result_contains":"   "}]}),
        json!({"mode":"on_condition","conditions":[{"result_contains":"x".repeat(257)}]}),
        json!({"mode":"on_condition","conditions":[{"result_contains":"a\nb"}]}),
    ] {
        assert!(
            serde_json::from_value::<NotificationPolicy>(invalid.clone()).is_err(),
            "{invalid}"
        );
    }
}
