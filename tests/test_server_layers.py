import importlib.util
import pathlib
import tempfile
import unittest

ROOT = pathlib.Path(__file__).resolve().parents[1]
SPEC = importlib.util.spec_from_file_location(
    "check_server_layers", ROOT / "scripts" / "check_server_layers.py"
)
layers = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(layers)


def _write_fixture(root: pathlib.Path, lib_rs: str, modules: dict) -> pathlib.Path:
    src = root / "src"
    src.mkdir(parents=True, exist_ok=True)
    (src / "lib.rs").write_text(lib_rs, encoding="utf-8")
    for rel_path, content in modules.items():
        path = src / rel_path
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(content, encoding="utf-8")
    return src


class ServerLayerBoundaryTests(unittest.TestCase):
    def test_repository_respects_declared_server_layers(self):
        self.assertEqual(layers.layer_violations(), [])

    def test_all_top_level_modules_are_classified(self):
        all_mods, _ = layers.parse_lib_modules(layers.SERVER_SRC / "lib.rs")
        self.assertEqual(all_mods - set(layers.MODULE_LAYERS.keys()), set())
        self.assertEqual(set(layers.MODULE_LAYERS.keys()) - all_mods, set())

    def test_core_to_adapter_edge_fails_when_undeclared(self):
        with tempfile.TemporaryDirectory() as tmp:
            src = _write_fixture(
                pathlib.Path(tmp),
                "mod scheduler;\nmod codex_app_server;\n",
                {
                    "scheduler.rs": "use crate::codex_app_server;\npub fn tick() { let _ = codex_app_server::run(); }\n",
                    "codex_app_server.rs": "pub fn run() {}\n",
                },
            )
            problems = layers.layer_violations(
                src_root=src,
                module_layers={"scheduler": "core", "codex_app_server": "adapter"},
                declared_exceptions=frozenset(),
            )
            self.assertEqual(
                problems,
                ["undeclared core -> adapter edge: scheduler -> codex_app_server"],
            )

    def test_core_to_adapter_via_super_glob_fails_when_undeclared(self):
        with tempfile.TemporaryDirectory() as tmp:
            src = _write_fixture(
                pathlib.Path(tmp),
                "mod scheduler;\nmod personal;\n",
                {
                    "scheduler.rs": "use super::*;\npub fn tick() { personal::tick_scheduler(); }\n",
                    "personal.rs": "pub fn tick_scheduler() {}\n",
                },
            )
            problems = layers.layer_violations(
                src_root=src,
                module_layers={"scheduler": "core", "personal": "adapter"},
                declared_exceptions=frozenset(),
            )
            self.assertEqual(
                problems,
                ["undeclared core -> adapter edge: scheduler -> personal"],
            )

    def test_adapter_to_adapter_edge_fails_when_undeclared(self):
        with tempfile.TemporaryDirectory() as tmp:
            src = _write_fixture(
                pathlib.Path(tmp),
                "mod feishu;\nmod gateway;\n",
                {
                    "feishu.rs": "use crate::gateway::send;\npub fn deliver() { send(); }\n",
                    "gateway.rs": "pub fn send() {}\n",
                },
            )
            problems = layers.layer_violations(
                src_root=src,
                module_layers={"feishu": "adapter", "gateway": "adapter"},
                declared_exceptions=frozenset(),
            )
            self.assertEqual(
                problems,
                ["undeclared adapter -> adapter edge: feishu -> gateway"],
            )

    def test_unclassified_top_level_module_fails(self):
        with tempfile.TemporaryDirectory() as tmp:
            src = _write_fixture(
                pathlib.Path(tmp),
                "mod scheduler;\nmod mystery_runtime;\n",
                {
                    "scheduler.rs": "pub fn tick() {}\n",
                    "mystery_runtime.rs": "pub fn run() {}\n",
                },
            )
            problems = layers.layer_violations(
                src_root=src,
                module_layers={"scheduler": "core"},
                declared_exceptions=frozenset(),
            )
            self.assertEqual(
                problems,
                ["mystery_runtime: top-level module needs an explicit layer assignment"],
            )

    def test_cfg_test_edges_are_ignored(self):
        with tempfile.TemporaryDirectory() as tmp:
            src = _write_fixture(
                pathlib.Path(tmp),
                "mod scheduler;\nmod codex_app_server;\n",
                {
                    "scheduler.rs": (
                        "pub fn tick() {}\n"
                        "#[cfg(test)]\n"
                        "mod tests {\n"
                        "    use crate::codex_app_server;\n"
                        "    #[test]\n"
                        "    fn helper() { let _ = codex_app_server::run(); }\n"
                        "}\n"
                    ),
                    "codex_app_server.rs": "pub fn run() {}\n",
                },
            )
            problems = layers.layer_violations(
                src_root=src,
                module_layers={"scheduler": "core", "codex_app_server": "adapter"},
                declared_exceptions=frozenset(),
            )
            self.assertEqual(problems, [])

    def test_wildcard_exception_is_rejected(self):
        with tempfile.TemporaryDirectory() as tmp:
            src = _write_fixture(
                pathlib.Path(tmp),
                "mod scheduler;\n",
                {"scheduler.rs": "pub fn tick() {}\n"},
            )
            problems = layers.layer_violations(
                src_root=src,
                module_layers={"scheduler": "core"},
                declared_exceptions=frozenset([("scheduler", "*")]),
                check_stale=False,
            )
            self.assertEqual(
                problems,
                ["wildcard exception (scheduler, *) is forbidden"],
            )


if __name__ == "__main__":
    unittest.main()
