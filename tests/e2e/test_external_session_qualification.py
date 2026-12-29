import importlib.util
import json
import io
import os
from pathlib import Path
import sys
import tempfile
import unittest
from contextlib import redirect_stdout
from unittest.mock import patch


SCRIPT = Path(__file__).with_name("external-session-qualification.py")
SPEC = importlib.util.spec_from_file_location("external_session_qualification", SCRIPT)
assert SPEC and SPEC.loader
MODULE = importlib.util.module_from_spec(SPEC)
sys.modules[SPEC.name] = MODULE
SPEC.loader.exec_module(MODULE)


class ExternalSessionQualificationTests(unittest.TestCase):
    def test_default_invocation_skips(self) -> None:
        output = io.StringIO()
        with (
            patch.dict(os.environ, {}, clear=True),
            patch.object(sys, "argv", [str(SCRIPT)]),
            redirect_stdout(output),
        ):
            self.assertEqual(MODULE.main(), 0)
        self.assertIn("SKIP", output.getvalue())

    def test_opt_in_requires_explicit_binary_paths(self) -> None:
        with tempfile.TemporaryDirectory() as root:
            codex_home = Path(root) / "codex-home"
            claude_home = Path(root) / "claude-home"
            evidence = Path(root) / "evidence.json"
            codex_home.mkdir()
            claude_home.mkdir()
            evidence.write_text("{}", encoding="utf-8")
            env = {
                "CUEMESH_EXTERNAL_SESSION_REAL_E2E": "1",
                "CODEX_HOME": str(codex_home),
                "CLAUDE_CONFIG_DIR": str(claude_home),
                "CUEMESH_EXTERNAL_SESSION_EVIDENCE": str(evidence),
                "HOME": str(Path.home()),
                "USERPROFILE": str(Path.home()),
            }
            with (
                patch.dict(os.environ, env, clear=True),
                patch.object(sys, "argv", [str(SCRIPT)]),
            ):
                with self.assertRaisesRegex(SystemExit, "CUE_CODEX_BIN"):
                    MODULE.main()

    def test_opt_in_rejects_default_home(self) -> None:
        with tempfile.TemporaryDirectory() as root:
            home = Path.home()
            binary = Path(root) / "client.exe"
            binary.write_text("fixture", encoding="utf-8")
            evidence = Path(root) / "evidence.json"
            evidence.write_text("{}", encoding="utf-8")
            claude_home = Path(root) / "claude-home"
            claude_home.mkdir()
            env = {
                "CUEMESH_EXTERNAL_SESSION_REAL_E2E": "1",
                "CODEX_HOME": str(home / ".codex"),
                "CLAUDE_CONFIG_DIR": str(claude_home),
                "CUE_CODEX_BIN": str(binary),
                "CUE_CLAUDE_BIN": str(binary),
                "CUEMESH_EXTERNAL_SESSION_EVIDENCE": str(evidence),
                "HOME": str(home),
                "USERPROFILE": str(home),
            }
            with (
                patch.dict(os.environ, env, clear=True),
                patch.object(sys, "argv", [str(SCRIPT)]),
            ):
                with self.assertRaisesRegex(SystemExit, "default \\.codex home"):
                    MODULE.main()


    def check_ledger(self, ledger, refusal=None):
        """Synthetic artifact/schema fixtures only; binary sentinels never run."""
        with tempfile.TemporaryDirectory() as root:
            root = Path(root)
            codex_home = root / "codex-home"
            claude_home = root / "claude-home"
            codex_home.mkdir()
            claude_home.mkdir()
            binary = root / "not-a-native-binary.txt"
            binary.write_text("synthetic schema test", encoding="utf-8")
            evidence = root / "evidence.json"
            evidence.write_text(json.dumps(ledger), encoding="utf-8")
            env = {
                "CUEMESH_EXTERNAL_SESSION_REAL_E2E": "1",
                "CODEX_HOME": str(codex_home),
                "CLAUDE_CONFIG_DIR": str(claude_home),
                "CUE_CODEX_BIN": str(binary),
                "CUE_CLAUDE_BIN": str(binary),
                "CUEMESH_EXTERNAL_SESSION_EVIDENCE": str(evidence),
                "HOME": str(Path.home()),
                "USERPROFILE": str(Path.home()),
            }
            output = io.StringIO()
            with (
                patch.dict(os.environ, env, clear=True),
                patch.object(sys, "argv", [str(SCRIPT)]),
                redirect_stdout(output),
            ):
                if refusal:
                    with self.assertRaisesRegex(SystemExit, refusal):
                        MODULE.main()
                else:
                    self.assertEqual(MODULE.main(), 0)
                    result = json.loads(output.getvalue())
                    self.assertEqual(result["status"], "external_session_ledger_schema_validated")
                    self.assertIs(result["native_effects_verified"], False)

    @staticmethod
    def fixture():
        return {
            "evidence_level": "real_client_verified",
            "providers": [
                {
                    "provider": provider,
                    "native_session_id": provider + "-synthetic-session",
                    "native_turn_ids": ["synthetic-turn-a", "synthetic-turn-b"],
                    "directions": ["cuemesh_to_native", "native_to_cuemesh"],
                    "attachment_digests": [],
                    "duplicate_effects": 0,
                    "ordered_after_reconnect": True,
                }
                for provider in ("codex", "claude")
            ],
            "owner_signoffs": ["#120", "#162", "#174", "#160", "#190"],
        }

    def test_valid_ledger_shape_allows_no_attachments(self):
        self.check_ledger(self.fixture())

    def test_valid_ledger_shape_accepts_sha256(self):
        ledger = self.fixture()
        ledger["providers"][1]["attachment_digests"] = ["a" * 64]
        self.check_ledger(ledger)

    def test_empty_native_evidence_refused(self):
        ledger = self.fixture()
        for row in ledger["providers"]:
            row.update(native_session_id="", native_turn_ids=[], directions=[])
        self.check_ledger(ledger, "native_session_id")

    def test_malformed_provider_rows_refused(self):
        for rows in ([None, {}], [self.fixture()["providers"][0]] * 2,
                     self.fixture()["providers"] + [self.fixture()["providers"][0]]):
            with self.subTest(rows=rows):
                ledger = self.fixture()
                ledger["providers"] = rows
                self.check_ledger(ledger, "exactly one")

    def test_missing_or_invalid_native_fields_refused(self):
        for field, value in (
            ("native_session_id", None),
            ("native_turn_ids", []),
            ("native_turn_ids", ["only-one"]),
            ("native_turn_ids", ["same", "same"]),
            ("native_turn_ids", ["valid", 2]),
            ("directions", ["cuemesh_to_native"]),
            ("directions", ["cuemesh_to_native", "cuemesh_to_native"]),
            ("directions", ["cuemesh_to_native", {}]),
            ("attachment_digests", ["not-a-digest"]),
            ("attachment_digests", None),
            ("duplicate_effects", False),
        ):
            with self.subTest(field=field, value=value):
                ledger = self.fixture()
                ledger["providers"][0][field] = value
                pattern = field if field != "duplicate_effects" else "duplicates"
                self.check_ledger(ledger, pattern)

    def test_owner_signoffs_still_exact(self):
        ledger = self.fixture()
        ledger["owner_signoffs"].pop()
        self.check_ledger(ledger, "owner sign-offs")

    def test_nested_forbidden_evidence_refused(self):
        ledger = self.fixture()
        ledger["providers"][0]["details"] = {"token": "synthetic"}
        self.check_ledger(ledger, "raw transcripts")


if __name__ == "__main__":
    unittest.main()
