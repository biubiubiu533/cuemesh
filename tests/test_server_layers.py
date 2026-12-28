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

    def test_inline_top_level_module_requires_classification(self):
        with tempfile.TemporaryDirectory() as tmp:
            src = _write_fixture(
                pathlib.Path(tmp),
                "mod scheduler;\nmod gateway { pub fn send() {} }\n",
                {"scheduler.rs": "pub fn tick() { crate::gateway::send(); }\n"},
            )
            problems = layers.layer_violations(
                src_root=src,
                module_layers={"scheduler": "core"},
                declared_exceptions=frozenset(),
            )
            self.assertEqual(
                problems,
                ["gateway: top-level module needs an explicit layer assignment"],
            )

    def test_cfg_test_const_with_array_type_is_ignored(self):
        with tempfile.TemporaryDirectory() as tmp:
            src = _write_fixture(
                pathlib.Path(tmp),
                "mod scheduler;\nmod gateway;\n",
                {
                    "scheduler.rs": (
                        "pub fn tick() {}\n"
                        "#[cfg(test)]\n"
                        "const DATA: [u8; 1] = [crate::gateway::VALUE];\n"
                        "#[cfg(test)]\n"
                        "fn helper(_a: [u8; 1]) { let _ = crate::gateway::VALUE; }\n"
                    ),
                    "gateway.rs": "pub const VALUE: u8 = 1;\n",
                },
            )
            problems = layers.layer_violations(
                src_root=src,
                module_layers={"scheduler": "core", "gateway": "adapter"},
                declared_exceptions=frozenset(),
            )
            self.assertEqual(problems, [])

    def test_cfg_test_child_mod_ignored_while_unconditional_child_checked(self):
        with tempfile.TemporaryDirectory() as tmp:
            src = _write_fixture(
                pathlib.Path(tmp),
                "mod scheduler;\nmod gateway;\n",
                {
                    "scheduler.rs": (
                        "#[cfg(test)]\n"
                        "mod support;\n"
                        "mod acceptance_tests;\n"
                        "pub fn tick() { acceptance_tests::run(); }\n"
                    ),
                    "scheduler/support.rs": "pub fn only_test() { crate::gateway::send(); }\n",
                    "scheduler/acceptance_tests.rs": "pub fn run() { crate::gateway::send(); }\n",
                    "gateway.rs": "pub fn send() {}\n",
                },
            )
            problems = layers.layer_violations(
                src_root=src,
                module_layers={"scheduler": "core", "gateway": "adapter"},
                declared_exceptions=frozenset(),
            )
            self.assertEqual(
                problems,
                ["undeclared core -> adapter edge: scheduler -> gateway"],
            )

    def test_namespace_aliases_and_inherited_root_alias_are_resolved(self):
        with tempfile.TemporaryDirectory() as tmp:
            src = _write_fixture(
                pathlib.Path(tmp),
                "mod scheduler;\nmod gateway;\n",
                {
                    "scheduler.rs": "use crate as root;\npub fn tick() { root::gateway::send(); }\n",
                    "gateway.rs": "pub fn send() {}\n",
                },
            )
            self.assertEqual(
                layers.layer_violations(
                    src_root=src,
                    module_layers={"scheduler": "core", "gateway": "adapter"},
                    declared_exceptions=frozenset(),
                ),
                ["undeclared core -> adapter edge: scheduler -> gateway"],
            )
        with tempfile.TemporaryDirectory() as tmp:
            src = _write_fixture(
                pathlib.Path(tmp),
                "mod scheduler;\nmod gateway;\nuse gateway as transport;\n",
                {
                    "scheduler.rs": "use super::*;\npub fn tick() { transport::send(); }\n",
                    "gateway.rs": "pub fn send() {}\n",
                },
            )
            self.assertEqual(
                layers.layer_violations(
                    src_root=src,
                    module_layers={"scheduler": "core", "gateway": "adapter"},
                    declared_exceptions=frozenset(),
                ),
                ["undeclared core -> adapter edge: scheduler -> gateway"],
            )

    def test_nested_inline_and_deep_file_super_chains_are_resolved(self):
        with tempfile.TemporaryDirectory() as tmp:
            src = _write_fixture(
                pathlib.Path(tmp),
                "mod scheduler;\nmod gateway;\n",
                {
                    "scheduler.rs": (
                        "mod child {\n"
                        "    pub fn tick() { super::super::gateway::send(); }\n"
                        "}\n"
                    ),
                    "gateway.rs": "pub fn send() {}\n",
                },
            )
            self.assertEqual(
                layers.layer_violations(
                    src_root=src,
                    module_layers={"scheduler": "core", "gateway": "adapter"},
                    declared_exceptions=frozenset(),
                ),
                ["undeclared core -> adapter edge: scheduler -> gateway"],
            )
        with tempfile.TemporaryDirectory() as tmp:
            src = _write_fixture(
                pathlib.Path(tmp),
                "mod scheduler;\nmod gateway;\n",
                {
                    "scheduler.rs": "mod a;\n",
                    "scheduler/a.rs": "mod b;\n",
                    "scheduler/a/b.rs": "pub fn tick() { super::super::super::gateway::send(); }\n",
                    "gateway.rs": "pub fn send() {}\n",
                },
            )
            self.assertEqual(
                layers.layer_violations(
                    src_root=src,
                    module_layers={"scheduler": "core", "gateway": "adapter"},
                    declared_exceptions=frozenset(),
                ),
                ["undeclared core -> adapter edge: scheduler -> gateway"],
            )

    def test_crate_root_glob_scans_unqualified_paths(self):
        with tempfile.TemporaryDirectory() as tmp:
            src = _write_fixture(
                pathlib.Path(tmp),
                "mod scheduler;\nmod gateway;\n",
                {
                    "scheduler.rs": "use crate::*;\npub fn tick() { gateway::send(); }\n",
                    "gateway.rs": "pub fn send() {}\n",
                },
            )
            self.assertEqual(
                layers.layer_violations(
                    src_root=src,
                    module_layers={"scheduler": "core", "gateway": "adapter"},
                    declared_exceptions=frozenset(),
                ),
                ["undeclared core -> adapter edge: scheduler -> gateway"],
            )

    def test_grouped_ancestor_import_is_normalized(self):
        with tempfile.TemporaryDirectory() as tmp:
            src = _write_fixture(
                pathlib.Path(tmp),
                "mod scheduler;\nmod gateway;\n",
                {
                    "scheduler.rs": "mod child;\n",
                    "scheduler/child.rs": "use super::{super::gateway::send};\npub fn tick() { send(); }\n",
                    "gateway.rs": "pub fn send() {}\n",
                },
            )
            self.assertEqual(
                layers.layer_violations(
                    src_root=src,
                    module_layers={"scheduler": "core", "gateway": "adapter"},
                    declared_exceptions=frozenset(),
                ),
                ["undeclared core -> adapter edge: scheduler -> gateway"],
            )


if __name__ == "__main__":
    unittest.main()
