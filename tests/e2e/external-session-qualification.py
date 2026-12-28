"""Fail-closed evidence gate for real Codex/Claude federation qualification."""
from __future__ import annotations
import argparse
import json
import os
from pathlib import Path

def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--evidence", type=Path)
    args = parser.parse_args()
    if os.environ.get("CUEMESH_EXTERNAL_SESSION_REAL_E2E") != "1":
        print("SKIP external-session qualification requires CUEMESH_EXTERNAL_SESSION_REAL_E2E=1")
        return 0
    raw_path = args.evidence or Path(os.environ.get("CUEMESH_EXTERNAL_SESSION_EVIDENCE", ""))
    if not raw_path or not raw_path.is_absolute():
        raise SystemExit("provide an absolute --evidence path or CUEMESH_EXTERNAL_SESSION_EVIDENCE")
    for name in ("CODEX_HOME", "CLAUDE_CONFIG_DIR"):
        value = os.environ.get(name)
        if not value or not Path(value).is_absolute():
            raise SystemExit(f"{name} must be an explicit absolute isolated directory")
    evidence = json.loads(raw_path.read_text(encoding="utf-8"))
    if evidence.get("evidence_level") != "real_client_verified":
        raise SystemExit("evidence_level must be real_client_verified")
    providers = evidence.get("providers")
    if not isinstance(providers, list) or {row.get("provider") for row in providers} != {"codex", "claude"}:
        raise SystemExit("evidence must contain both Codex and Claude rows")
    for row in providers:
        for field in ("native_session_id", "native_turn_ids", "directions", "attachment_digests"):
            if field not in row:
                raise SystemExit(f"missing provider evidence field {field}")
        if row.get("duplicate_effects", 1) != 0 or row.get("ordered_after_reconnect") is not True:
            raise SystemExit("provider evidence contains duplicates or unordered reconnect history")
    if evidence.get("owner_signoffs") != ["#120", "#162", "#174", "#160", "#190"]:
        raise SystemExit("owner sign-offs are incomplete")
    if "raw_transcript" in evidence or "credentials" in evidence:
        raise SystemExit("raw transcript and credentials must not be stored")
    print(json.dumps({"status":"real_client_federation_evidence_validated",
                      "providers":["codex","claude"], "ordered_after_reconnect":True,
                      "duplicate_effects":0}, sort_keys=True))
    return 0

if __name__ == "__main__":
    raise SystemExit(main())
