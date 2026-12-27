//! MCP form fields are a bounded, flat subset of JSON Schema. Fail closed
//! for unsupported validation keywords instead of accepting unchecked input.
use super::*;

const MAX_BYTES: usize = 64 * 1024;

#[cfg(test)]
#[path = "schema_tests.rs"]
mod tests;

pub(super) fn project(raw: &Value, privacy: &stream_privacy::Stream<'_>) -> Option<Value> {
    let props = raw["properties"].as_object()?;
    if props.is_empty()
        || props.len() > 64
        || raw.to_string().len() > MAX_BYTES
        || raw.get("type").is_some_and(|v| v != "object")
        || !raw.as_object()?.keys().all(|k| {
            matches!(
                k.as_str(),
                "type"
                    | "properties"
                    | "required"
                    | "title"
                    | "description"
                    | "additionalProperties"
                    | "$schema"
            )
        })
    {
        return None;
    }
    let required = raw.get("required").cloned().unwrap_or_else(|| json!([]));
    for item in required.as_array()? {
        props.get(item.as_str()?)?;
    }
    let mut schema =
        json!({"type":"object","required":required,"properties":{},"additionalProperties":false});
    for (name, field) in props {
        if identifier(name, "field").is_err() || name != &privacy.complete(name) {
            return None;
        }
        schema["properties"][name] = project_field(field, privacy, false)?;
    }
    Some(schema)
}

fn project_field(raw: &Value, privacy: &stream_privacy::Stream<'_>, item: bool) -> Option<Value> {
    let kind = raw["type"].as_str().or_else(|| {
        (raw.get("type").is_none()
            && ["enum", "oneOf", "anyOf"]
                .iter()
                .any(|k| raw.get(k).is_some()))
        .then_some("string")
    })?;
    if !matches!(kind, "boolean" | "string" | "number" | "integer" | "array")
        || (item && kind != "string")
    {
        return None;
    }
    let mut result = json!({"type":kind});
    for (key, val) in raw.as_object()? {
        match key.as_str() {
            // Runtime-provided examples and prefills are neither answers nor safe audit data.
            "type" | "default" | "examples" | "enumNames" => continue,
            "title" | "description" => result[key] = json!(privacy.complete(val.as_str()?)),
            "format"
                if kind == "string"
                    && matches!(val.as_str()?, "email" | "uri" | "date" | "date-time") =>
            {
                result[key] = val.clone()
            }
            "minimum" | "maximum" if matches!(kind, "number" | "integer") && val.is_number() => {
                result[key] = val.clone()
            }
            "minLength" | "maxLength" if kind == "string" && val.is_u64() => {
                result[key] = val.clone()
            }
            "minItems" | "maxItems" if kind == "array" && val.is_u64() => result[key] = val.clone(),
            "uniqueItems" if kind == "array" && val.is_boolean() => result[key] = val.clone(),
            "items" if kind == "array" => result[key] = project_field(val, privacy, true)?,
            "enum" | "oneOf" | "anyOf" if kind == "string" => {
                let options = val.as_array()?;
                if options.is_empty() || options.len() > 256 || result.get("enum").is_some() {
                    return None;
                }
                let mut values = Vec::new();
                let mut labels = Vec::new();
                for (index, option) in options.iter().enumerate() {
                    let (value, label) = if key == "enum" {
                        (option.as_str()?, raw["enumNames"][index].as_str())
                    } else {
                        (option["const"].as_str()?, option["title"].as_str())
                    };
                    if value != privacy.complete(value) || values.contains(&value) {
                        return None;
                    }
                    values.push(value);
                    labels.push(privacy.complete(label.unwrap_or(value)));
                }
                result["enum"] = json!(values);
                result["enumNames"] = json!(labels);
            }
            _ => return None,
        }
    }
    if kind == "array" && !result["items"]["enum"].is_array() {
        return None;
    }
    Some(result)
}

pub(super) fn valid(schema: &Value, content: &Value) -> bool {
    let Some(values) = content.as_object() else {
        return false;
    };
    !values.is_empty()
        && content.to_string().len() <= MAX_BYTES
        && schema["required"].as_array().is_some_and(|keys| {
            keys.iter()
                .all(|k| k.as_str().is_some_and(|name| values.contains_key(name)))
        })
        && values
            .iter()
            .all(|(name, value)| valid_field(&schema["properties"][name], value))
}

// Comparing two integer JSON values as f64 would silently lose precision
// beyond 2^53, including when an unsigned value exceeds the signed range.
fn at_most(left: &Value, right: &Value) -> bool {
    let integer = |v: &Value| {
        v.as_i64()
            .map(i128::from)
            .or_else(|| v.as_u64().map(i128::from))
    };
    if let (Some(a), Some(b)) = (integer(left), integer(right)) {
        a <= b
    } else {
        left.as_f64()
            .zip(right.as_f64())
            .is_some_and(|(a, b)| a <= b)
    }
}

fn valid_field(field: &Value, value: &Value) -> bool {
    match field["type"].as_str() {
        Some("boolean") => value.is_boolean(),
        Some(kind @ ("integer" | "number")) => {
            if kind == "integer" && !value.is_i64() && !value.is_u64() {
                return false;
            }
            value.is_number()
                && field.get("minimum").is_none_or(|min| at_most(min, value))
                && field.get("maximum").is_none_or(|max| at_most(value, max))
        }
        Some("string") => value.as_str().is_some_and(|s| {
            let len = s.chars().count() as u64;
            !s.trim().is_empty()
                && field["minLength"].as_u64().is_none_or(|min| len >= min)
                && field["maxLength"].as_u64().is_none_or(|max| len <= max)
                && field["enum"]
                    .as_array()
                    .is_none_or(|options| options.contains(value))
                && match field["format"].as_str() {
                    None => true,
                    Some("date") => chrono::NaiveDate::parse_from_str(s, "%Y-%m-%d").is_ok(),
                    Some("date-time") => chrono::DateTime::parse_from_rfc3339(s).is_ok(),
                    Some("uri") => reqwest::Url::parse(s).is_ok(),
                    Some("email") => {
                        !s.chars().any(char::is_whitespace)
                            && s.split_once('@').is_some_and(|(user, domain)| {
                                !user.is_empty() && !domain.is_empty() && !domain.contains('@')
                            })
                    }
                    _ => false,
                }
        }),
        Some("array") => value.as_array().is_some_and(|a| {
            let len = a.len() as u64;
            len > 0
                && len <= 256
                && field["minItems"].as_u64().is_none_or(|min| len >= min)
                && field["maxItems"].as_u64().is_none_or(|max| len <= max)
                && a.iter().enumerate().all(|(i, v)| {
                    valid_field(&field["items"], v)
                        && (field["uniqueItems"] != true || !a[..i].contains(v))
                })
        }),
        _ => false,
    }
}
