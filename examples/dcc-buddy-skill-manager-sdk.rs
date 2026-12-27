//! Optional offline bridge to the official DCC-MCP marketplace SDK.
//!
//! This binary is intentionally kept outside CueMesh's Cargo workspace. The
//! e2e harness renders a private Cargo manifest that points at the Desktop
//! checkout's cached dcc-mcp-sdk source. It accepts one JSON request per
//! stdin line and emits one JSON receipt per line. It never executes Skill
//! content and supports only the local path catalog used by the harness.

use dcc_mcp_sdk::marketplace::MarketplaceService;
use dcc_mcp_sdk::skills::{build_skill_manifest, SkillFileSet, SkillScanner};
use serde_json::{json, Value};
use std::io::{self, BufRead, Write};
use std::path::{Path, PathBuf};

type BoxError = Box<dyn std::error::Error + Send + Sync>;

fn required_string(request: &Value, key: &str) -> Result<String, String> {
    request
        .get(key)
        .and_then(Value::as_str)
        .filter(|value| !value.trim().is_empty())
        .map(str::to_owned)
        .ok_or_else(|| format!("missing string field {key}"))
}

fn service(request: &Value) -> Result<(MarketplaceService, String), String> {
    let root = PathBuf::from(required_string(request, "marketplace_root")?);
    let config = PathBuf::from(required_string(request, "config_path")?);
    let catalog = required_string(request, "catalog_path")?;
    let service = MarketplaceService::new(root).with_config_path(config);
    Ok((service, catalog))
}

fn manifest_value(path: &Path, name: &str) -> Result<Value, String> {
    let manifest = build_skill_manifest(path, name).map_err(|error| error.to_string())?;
    let files = match manifest.resources {
        SkillFileSet::Files(files) => files
            .into_iter()
            .map(|file| {
                json!({
                    "uri": file.uri,
                    "digest": file.digest,
                    "size": file.size,
                    "relative_path": file.relative_path,
                })
            })
            .collect::<Vec<_>>(),
        SkillFileSet::Dynamic => return Err("SDK returned a dynamic manifest".to_owned()),
    };
    Ok(json!({
        "uri": manifest.uri,
        "frontmatter": manifest.frontmatter.as_object(),
        "files": files,
    }))
}

async fn handle(request: Value) -> Result<Value, String> {
    let op = required_string(&request, "op")?;
    let (service, catalog) = service(&request)?;
    let configured_sources = service
        .add_source(&catalog)
        .map_err(|error| error.to_string())?;
    if configured_sources.len() != 1 || configured_sources[0].url != catalog {
        return Err(format!(
            "unexpected source set: {}",
            serde_json::to_string(&configured_sources).unwrap_or_default()
        ));
    }

    match op.as_str() {
        "sources" => Ok(json!({
            "sources": configured_sources,
            "catalog": catalog,
        })),
        "inspect" => {
            let name = required_string(&request, "name")?;
            let dcc = required_string(&request, "dcc")?;
            let result = service
                .search(Some(name.clone()), Some(dcc), vec![catalog], Some(2), false)
                .await
                .map_err(|error| error.to_string())?;
            if result.count != 1 || result.hits.len() != 1 || result.hits[0].entry.name != name {
                return Err(format!(
                    "catalog lookup was not unique: {}",
                    serde_json::to_string(&result).unwrap_or_default()
                ));
            }
            Ok(json!({
                "count": result.count,
                "source": result.hits[0].source,
                "entry": result.hits[0].entry,
            }))
        }
        "install" => {
            let name = required_string(&request, "name")?;
            let dcc = required_string(&request, "dcc")?;
            let result = service
                .install(name, Some(dcc), vec![catalog], false, false)
                .await
                .map_err(|error| error.to_string())?;
            Ok(serde_json::to_value(result).map_err(|error| error.to_string())?)
        }
        "list" => {
            let dcc = required_string(&request, "dcc")?;
            let result = service
                .list_installed(Some(&dcc))
                .map_err(|error| error.to_string())?;
            Ok(serde_json::to_value(result).map_err(|error| error.to_string())?)
        }
        "verify" => {
            let path = PathBuf::from(required_string(&request, "skill_path")?);
            let name = required_string(&request, "name")?;
            let dcc = required_string(&request, "dcc")?;
            let explicit_root = path
                .parent()
                .ok_or_else(|| "skill path has no parent".to_owned())?
                .to_path_buf();
            let explicit_root_string = explicit_root.to_string_lossy().into_owned();
            let search_paths = SkillScanner::collect_search_paths(
                Some(std::slice::from_ref(&explicit_root_string)),
                Some(&dcc),
            );
            let mut scanner = SkillScanner::new();
            let discovered = scanner.scan(
                Some(std::slice::from_ref(&explicit_root_string)),
                Some(&dcc),
                true,
            );
            let manifest = manifest_value(&path, &name)?;
            Ok(json!({
                "search_paths": search_paths,
                "discovered": discovered,
                "manifest": manifest,
            }))
        }
        _ => Err(format!("unsupported operation {op}")),
    }
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), BoxError> {
    let stdin = io::stdin();
    let mut stdout = io::BufWriter::new(io::stdout().lock());
    for line in stdin.lock().lines() {
        let line = line?;
        if line.trim().is_empty() {
            continue;
        }
        let reply = match serde_json::from_str::<Value>(&line) {
            Ok(request) => match handle(request).await {
                Ok(value) => json!({"ok": true, "result": value}),
                Err(error) => json!({"ok": false, "error": error}),
            },
            Err(error) => json!({"ok": false, "error": format!("invalid JSON: {error}")}),
        };
        serde_json::to_writer(&mut stdout, &reply)?;
        stdout.write_all(b"\n")?;
        stdout.flush()?;
    }
    Ok(())
}
