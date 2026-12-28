//! Standalone offline executable for the scoped login protocol tests.
use std::env;
use std::fs::{self, File, OpenOptions};
use std::io::{self, BufRead};
use std::path::PathBuf;

fn main() {
    let codex = env::args().any(|arg| arg == "app-server");
    let (own, other, login) = if codex {
        ("CODEX_HOME", "CLAUDE_CONFIG_DIR", "auth.json")
    } else {
        ("CLAUDE_CONFIG_DIR", "CODEX_HOME", ".credentials.json")
    };
    let selected = PathBuf::from(env::var_os(own).unwrap());

    for line in io::stdin().lock().lines() {
        let line = line.unwrap();
        assert_eq!(fs::read_dir(&selected).unwrap().count(), 1);
        assert_eq!(
            fs::read_dir(env::var_os(other).unwrap()).unwrap().count(),
            0
        );
        assert_eq!(fs::read_dir(".").unwrap().count(), 0);
        let file = selected.join(login);
        assert!(file.is_symlink());
        assert!(File::open(&file).is_ok());
        assert!(OpenOptions::new().write(true).open(&file).is_err());
        assert!(fs::rename(&file, selected.join("moved")).is_err());
        if !codex {
            assert!(line.contains(r#""text":"hello""#));
            emit(
                r#"{"type":"system","subtype":"init","session_id":"private","tools":[],"permissionMode":"plan","model":"fixture-v1"}"#,
            );
            emit(
                r#"{"type":"result","subtype":"success","session_id":"private","is_error":false,"result":"approved Claude fixture"}"#,
            );
            break;
        }
        if line.contains(r#""method":"initialize""#) {
            emit(r#"{"id":1,"result":{}}"#);
        } else if line.contains(r#""method":"initialized""#) {
            continue;
        } else if line.contains(r#""method":"thread/start""#) {
            emit(
                r#"{"id":2,"result":{"thread":{"id":"private","turns":[]},"model":"fixture-v1","sandbox":"read-only","approvalPolicy":"on-request"}}"#,
            );
        } else if line.contains(r#""method":"turn/start""#) {
            assert!(line.contains(r#""text":"hello""#));
            emit(r#"{"id":3,"result":{"turn":{"id":"one"}}}"#);
            emit(
                r#"{"method":"item/completed","params":{"threadId":"private","turnId":"one","item":{"type":"agentMessage","text":"approved Codex fixture"}}}"#,
            );
            emit(
                r#"{"method":"turn/completed","params":{"threadId":"private","turn":{"id":"one","status":"completed"}}}"#,
            );
            break;
        } else {
            panic!("unexpected operation");
        }
    }
}

fn emit(value: &str) {
    println!("{value}");
}
