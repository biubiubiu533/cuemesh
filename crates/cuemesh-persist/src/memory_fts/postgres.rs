//! A small projection grammar, deliberately not a PostgreSQL SQL passthrough.
//! READ ONLY by itself does not prevent set_config(), catalog reads or calls
//! to extensions. Build SQL exclusively from known identifiers and bind data.
use super::{db, PersistError, Value, MAX_CELL_BYTES};
use rusqlite::params;
use serde_json::json;

const INVALID: PersistError = PersistError::InvalidInput(
    "PostgreSQL memory queries support SELECT columns FROM table [WHERE column = 'value'] [ORDER BY column [ASC|DESC]] [LIMIT n]",
);

fn fields(table: &str) -> Result<&'static str, PersistError> {
    Ok(match table {
        "sessions" => "id agent_id status created_at updated_at closed_at",
        "messages" => "id session_id role content seq created_at context_json",
        "events" => "id session_id seq event_type data_json created_at",
        "tasks" => "id session_id agent_id kind source prompt status attempts created_at updated_at completed_at last_error waiting_reason",
        "runs" => "id session_id agent_id kind status skill_id server_id tool created_at updated_at finished_at",
        "approvals" => "id session_id run_id status summary created_at decided_at decided_by",
        "agent_memories" => "id agent_id source event_key content priority created_at",
        _ => return Err(INVALID),
    })
}

fn identifier(name: &str, allowed: &str) -> Result<String, PersistError> {
    allowed
        .split_whitespace()
        .find(|s| s.eq_ignore_ascii_case(name))
        .map(str::to_owned)
        .ok_or(INVALID)
}

/// Consume the next word or punctuation outside a literal.
fn token<'a>(s: &mut &'a str) -> &'a str {
    *s = s.trim_start();
    let end = s
        .find(|c: char| !c.is_ascii_alphanumeric() && c != '_')
        .unwrap_or(s.len());
    let (head, tail) = s.split_at(end);
    *s = tail;
    head
}

fn punctuation(s: &mut &str, c: char) -> bool {
    if let Some(tail) = s.trim_start().strip_prefix(c) {
        *s = tail;
        return true;
    }
    false
}

fn literal(s: &mut &str) -> Result<String, PersistError> {
    if !punctuation(s, '\'') {
        let number = token(s);
        return number
            .parse::<i64>()
            .map(|n| n.to_string())
            .map_err(|_| INVALID);
    }
    let mut value = String::new();
    loop {
        let (segment, tail) = s.split_once('\'').ok_or(INVALID)?;
        value.push_str(segment);
        if let Some(tail) = tail.strip_prefix('\'') {
            value.push('\'');
            *s = tail;
        } else {
            *s = tail;
            return Ok(value);
        }
    }
}

pub(super) fn query(
    connection: &db::Connection,
    mut input: &str,
    max_rows: usize,
) -> Result<Value, PersistError> {
    if input.len() > 16384 || !token(&mut input).eq_ignore_ascii_case("select") {
        return Err(INVALID);
    }
    let mut requested = Vec::new();
    let mut count = false;
    if !punctuation(&mut input, '*') {
        loop {
            let name = token(&mut input);
            if name.eq_ignore_ascii_case("count") && requested.is_empty() {
                if !punctuation(&mut input, '(')
                    || !punctuation(&mut input, '*')
                    || !punctuation(&mut input, ')')
                {
                    return Err(INVALID);
                }
                count = true;
                break;
            }
            if name.is_empty() || requested.len() >= 32 {
                return Err(INVALID);
            }
            requested.push(name);
            if !punctuation(&mut input, ',') {
                break;
            }
        }
    }
    if !token(&mut input).eq_ignore_ascii_case("from") {
        return Err(INVALID);
    }
    let table = token(&mut input).to_ascii_lowercase();
    let allowed = fields(&table)?;
    let columns: Vec<String> = if count {
        vec!["count".to_owned()]
    } else if requested.is_empty() {
        allowed.split_whitespace().map(str::to_owned).collect()
    } else {
        requested
            .iter()
            .map(|name| identifier(name, allowed))
            .collect::<Result<_, _>>()?
    };
    let projection = if count {
        "COUNT(*) AS count".to_owned()
    } else {
        columns.join(",")
    };
    let mut sql = format!("SELECT {projection} FROM {table}");
    let mut clause = token(&mut input).to_ascii_lowercase();
    let mut filter = None;
    if clause == "where" {
        let key = identifier(token(&mut input), allowed)?;
        if !punctuation(&mut input, '=') {
            return Err(INVALID);
        }
        filter = Some(literal(&mut input)?);
        sql.push_str(&format!(" WHERE {key}::text=?1"));
        clause = token(&mut input).to_ascii_lowercase();
    }
    if clause == "order" && !count {
        if !token(&mut input).eq_ignore_ascii_case("by") {
            return Err(INVALID);
        }
        let order = identifier(token(&mut input), allowed)?;
        sql.push_str(&format!(" ORDER BY {order}"));
        clause = token(&mut input).to_ascii_lowercase();
        if matches!(clause.as_str(), "asc" | "desc") {
            sql.push_str(if clause == "asc" { " ASC" } else { " DESC" });
            clause = token(&mut input).to_ascii_lowercase();
        }
    }
    let fetch = match clause.as_str() {
        "limit" => token(&mut input)
            .parse::<usize>()
            .map_err(|_| INVALID)?
            .min(max_rows + 1),
        "" => max_rows + 1,
        _ => return Err(INVALID),
    };
    if !input.trim().is_empty() {
        return Err(INVALID);
    }
    let sql = format!("SELECT row_to_json(result)::text FROM ({sql} LIMIT {fetch}) result");
    let tx = connection.begin(false)?;
    let mut stmt = tx.prepare(&sql)?;
    let mut rows = if let Some(filter) = filter {
        stmt.query_map([filter], |r| r.get::<String>(0))?
    } else {
        stmt.query_map(params![], |r| r.get::<String>(0))?
    };
    let truncated = rows.len() > max_rows;
    let mut result = Vec::new();
    for row in rows.by_ref().take(max_rows) {
        let mut obj: serde_json::Map<String, Value> = serde_json::from_str(&row?)?;
        for value in obj.values_mut() {
            if let Value::String(s) = value {
                if s.len() > MAX_CELL_BYTES {
                    *s = s.chars().take(1024).chain(['…']).collect();
                }
            }
        }
        result.push(obj);
    }
    tx.commit()?;
    Ok(json!({"columns":columns,"row_count":result.len(),"rows":result,"truncated":truncated}))
}
