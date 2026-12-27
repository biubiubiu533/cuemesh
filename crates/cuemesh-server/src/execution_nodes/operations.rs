use super::{process, Fault, Request, Result, MAX_TEXT, PROTOCOL};
use crate::command_receipts::{
    CommandReceipt, CommandState, TerminationReason, COMMAND_SUMMARY_CHARS,
};
use crate::tool_output_preview::sanitize_tool_text;
use std::path::{Component, Path};
use std::time::{Duration, Instant};
use tokio::io::AsyncReadExt;

/// Only regular files under the bound checkout. Reject every symlink, Windows
/// reparse point, alternate stream and Git admin path, including intermediate
/// components. The per-run lock excludes concurrent node operations.
pub(super) async fn read_file(cwd: &Path, relative: &str) -> Result<String> {
    let invalid = Fault::FileUnavailable;
    if relative.is_empty()
        || relative.contains([':', '\\', '\0'])
        || relative.split('/').any(|p| {
            p.is_empty()
                || p == "."
                || p == ".."
                || p.eq_ignore_ascii_case(".git")
                || p.ends_with(['.', ' '])
        })
    {
        return Err(invalid);
    }
    let root = std::fs::canonicalize(cwd).map_err(|_| invalid)?;
    let mut path = root.clone();
    for component in Path::new(relative).components() {
        let Component::Normal(name) = component else {
            return Err(invalid);
        };
        path.push(name);
        let meta = std::fs::symlink_metadata(&path).map_err(|_| invalid)?;
        if super::redirected(&meta) {
            return Err(invalid);
        }
    }
    let path = std::fs::canonicalize(&path).map_err(|_| invalid)?;
    if !path.starts_with(&root) || !path.is_file() {
        return Err(invalid);
    }
    let file = tokio::fs::File::open(path).await.map_err(|_| invalid)?;
    let mut text = String::new();
    file.take(MAX_TEXT as u64 + 1)
        .read_to_string(&mut text)
        .await
        .map_err(|_| invalid)?;
    if text.len() > MAX_TEXT || text.contains('\0') {
        return Err(invalid);
    }
    Ok(sanitize_tool_text(&text))
}

pub(super) fn receipt(request: &Request, state: CommandState) -> CommandReceipt {
    CommandReceipt::new(
        request.operation_id.as_deref().expect("validated command"),
        &request.run_id,
        request.attempt,
        request.binding.execution_node(),
        PROTOCOL,
        state,
    )
}

/// The owner explicitly supplies an argv. Never interpolate it into an SSH,
/// PowerShell or cmd.exe command line. A shell is itself an explicit program.
pub(super) async fn execute(
    state: &crate::AppState,
    request: &Request,
    cwd: &Path,
    argv: &[String],
    timeout_ms: u64,
) -> CommandReceipt {
    let started = Instant::now();
    let mut result = receipt(request, CommandState::Exited);
    // Windows can resolve a relative executable against the parent process
    // before applying current_dir. Resolve explicit relative paths ourselves
    // and keep bare program names on the selected node's PATH.
    let program = Path::new(&argv[0]);
    let mut command = if program.is_relative() && program.components().count() > 1 {
        process::clean_command(cwd.join(program))
    } else {
        process::clean_command(program)
    };
    let configured = state.runtime_home().and_then(|home| {
        if let Some(home) = home {
            home.configure(&mut command)?;
            home.resolve("node workspace", &cwd.to_string_lossy())?;
        }
        command.env(
            "CUEMESH_DEPLOYMENT_CONTRACT",
            serde_json::to_string(&request.admission.contract)?,
        );
        Ok(())
    });
    if configured.is_err() {
        result.state = CommandState::LaunchFailed;
        result.termination_reason = Some(TerminationReason::LaunchError);
        return result;
    }
    command.args(&argv[1..]).current_dir(cwd);
    match process::run(
        &mut command,
        &[],
        Duration::from_millis(timeout_ms),
        MAX_TEXT,
    )
    .await
    {
        Err(err) if err.kind() == std::io::ErrorKind::TimedOut => {
            result.state = CommandState::TimedOut;
            result.termination_reason = Some(TerminationReason::Timeout);
        }
        Err(_) => {
            result.state = CommandState::LaunchFailed;
            result.termination_reason = Some(TerminationReason::LaunchError);
        }
        Ok(output) => {
            result.exit_code = output.status.code();
            result.has_stderr_warning = output.status.success() && !output.stderr.is_empty();
            result.termination_reason = Some(TerminationReason::Exit);
            #[cfg(unix)]
            {
                use std::os::unix::process::ExitStatusExt;
                if let Some(signal) = output.status.signal() {
                    result.signal = Some(signal.to_string());
                    result.termination_reason = Some(TerminationReason::Signal);
                }
            }
            let mut text = sanitize_tool_text(&String::from_utf8_lossy(&output.stdout));
            if !output.stderr.is_empty() {
                if !text.is_empty() && !text.ends_with('\n') {
                    text.push('\n');
                }
                text.push_str(&sanitize_tool_text(&String::from_utf8_lossy(
                    &output.stderr,
                )));
            }
            result.output_bounded =
                output.truncated || text.chars().count() > COMMAND_SUMMARY_CHARS;
            result.log_artifact_unavailable = result.output_bounded;
            if !text.is_empty() {
                result.output_summary = Some(text.chars().take(COMMAND_SUMMARY_CHARS).collect());
            }
        }
    }
    result.elapsed_ms = Some(started.elapsed().as_millis() as u64);
    result
}
