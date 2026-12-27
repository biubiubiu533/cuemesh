//! Bounded process I/O shared by the worker and transports. Continue draining
//! full pipes after the capture limit so a chatty child cannot deadlock.
use cuemesh_lifecycle::ContainedChild;
use std::io;
use std::process::{ExitStatus, Stdio};
use std::time::Duration;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWriteExt};
use tokio::process::Command;

pub(super) struct Output {
    pub status: ExitStatus,
    pub stdout: Vec<u8>,
    pub stderr: Vec<u8>,
    pub truncated: bool,
}

pub(super) fn clean_command(program: impl AsRef<std::ffi::OsStr>) -> Command {
    let mut command = Command::new(program);
    command.env_clear();
    // Do not pass service credentials, Git directory overrides, agent sockets,
    // init scripts, platform-specific preload variables or proxy configuration.
    for key in [
        "PATH",
        "LANG",
        "LC_ALL",
        "TMP",
        "TEMP",
        "TMPDIR",
        "SystemRoot",
        "WINDIR",
        "COMSPEC",
        "PATHEXT",
        "USERPROFILE",
        "HOME",
        "LOCALAPPDATA",
        "APPDATA",
        "ProgramFiles",
        "ProgramFiles(x86)",
        "ProgramData",
        "USER",
        "USERNAME",
    ] {
        if let Some(value) = std::env::var_os(key) {
            command.env(key, value);
        }
    }
    command
}

async fn capture(mut pipe: impl AsyncRead + Unpin, cap: usize) -> io::Result<(Vec<u8>, bool)> {
    let mut buf = [0; 8192];
    let mut bytes = Vec::new();
    let mut truncated = false;
    loop {
        let count = pipe.read(&mut buf).await?;
        if count == 0 {
            return Ok((bytes, truncated));
        }
        let take = count.min(cap - bytes.len());
        truncated |= take < count;
        bytes.extend_from_slice(&buf[..take]);
    }
}

pub(super) async fn run(
    command: &mut Command,
    input: &[u8],
    deadline: Duration,
    limit: usize,
) -> io::Result<Output> {
    command
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    let mut child = ContainedChild::spawn(command)?;
    if !child.is_contained() {
        let _ = child.kill().await;
        return Err(io::Error::other("process containment unavailable"));
    }
    let mut stdin = child.take_stdin().expect("piped stdin");
    let stdout = child.take_stdout().expect("piped stdout");
    let stderr = child.take_stderr().expect("piped stderr");
    let collect = async {
        let write = async move {
            // Even a peer that rejects a request before reading it may have
            // useful diagnostics, e.g. a host-key failure.
            let result = stdin.write_all(input).await;
            drop(stdin);
            result
        };
        let (status, written, out, err) = tokio::join!(
            child.wait(),
            write,
            capture(stdout, limit),
            capture(stderr, limit)
        );
        let status = status?;
        if status.success() {
            written?;
        }
        let (stdout, stdout_truncated) = out?;
        let (stderr, stderr_truncated) = err?;
        Ok(Output {
            status,
            stdout,
            stderr,
            truncated: stdout_truncated || stderr_truncated,
        })
    };
    match tokio::time::timeout(deadline, collect).await {
        Ok(result) => result,
        Err(_) => {
            let _ = child.kill().await;
            Err(io::ErrorKind::TimedOut.into())
        }
    }
}
