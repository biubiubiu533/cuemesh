use super::*;

#[test]
fn schema_checks_exact_integers_choices_and_optional_fields() {
    let raw = json!({
        "type":"object", "properties":{
            "number":{"type":"integer", "minimum":0,"maximum":9007199254740992_u64},
            "view":{"oneOf":[{"const":"a","title":"A"},{"const":"b","title":"B"}]},
            "names":{"type":"array","items":{"anyOf":[{"const":"x","title":"X"}]}},
            "enabled":{"type":"boolean","default":true},
            "due":{"type":"string","format":"date"},
        }
    });
    let schema = project(&raw, &stream_privacy::Stream::default()).unwrap();
    assert!(!valid(&schema, &json!({})));
    assert!(valid(&schema, &json!({"number":0,"enabled":false})));
    assert!(valid(
        &schema,
        &json!({"number":9007199254740992_u64,"view":"a","names":["x"]})
    ));
    assert!(!valid(&schema, &json!({"number":9007199254740993_u64})));
    assert!(!valid(&schema, &json!({"number":-1})));
    assert!(!valid(&schema, &json!({"names":["invalid"]})));
    assert!(!valid(&schema, &json!({"enabled":null})));
    assert!(!valid(&schema, &json!({"due":"2026-02-29"})));
    assert!(!schema.to_string().contains("default"));
}

#[test]
fn malformed_schema_or_unsupported_constraints_never_authorize_an_empty_form() {
    for schema in [
        json!({"type":"array"}),
        json!({"type":"object","required":["missing"]}),
        json!({"properties":{"f":{"type":"object"}}}),
        json!({"properties":{"f":{"type":"string","pattern":"x"}}}),
        json!({"properties":{"f":{"type":"string","enum":["a","a"]}}}),
    ] {
        assert!(form_request(
            &json!({"mode":"form","requestedSchema":schema})
        ));
        assert!(project(&schema, &stream_privacy::Stream::default()).is_none());
    }
    assert!(!form_request(&json!({"mode":"url"})));
    assert!(!form_request(
        &json!({"mode":"form","requestedSchema":{"type":"object","properties":{}}})
    ));
}
