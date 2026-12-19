"""Dependency permission escapes are rejected before Cargo runs."""

import importlib.util
from pathlib import Path
import shutil
import tempfile
import unittest

ROOT = Path(__file__).resolve().parents[2]
SPEC = importlib.util.spec_from_file_location("connector_boundaries", ROOT / "check.py")
POLICY = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(POLICY)


class PublicDependencyBoundary(unittest.TestCase):
    def test_unapproved_edges_cannot_hide_in_target_or_build_tables(self):
        for suffix in [
            '\n[target.\'cfg(any())\'.dependencies]\nsg-control = { workspace = true }\n',
            '\n[target.\'cfg(any())\'.build-dependencies]\nreqwest = { workspace = true }\n',
            '\n[patch.crates-io]\nserde = { path = "../../private" }\n',
        ]:
            with self.subTest(suffix=suffix), tempfile.TemporaryDirectory() as temporary:
                root = Path(temporary)
                for name in ["Cargo.toml", "Cargo.lock"]:
                    shutil.copyfile(ROOT / name, root / name)
                for member in POLICY.ALLOWED:
                    if (ROOT / member / "Cargo.toml").exists():
                        (root / member).mkdir()
                        shutil.copyfile(ROOT / member / "Cargo.toml", root / member / "Cargo.toml")
                self.assertEqual(POLICY.check(root), [])
                manifest = (ROOT / "nebula-connector-sdk/Cargo.toml").read_text()
                (root / "nebula-connector-sdk/Cargo.toml").write_text(manifest + suffix)
                self.assertTrue(POLICY.check(root))

    def test_go_module_accepts_only_reviewed_modules_and_no_overrides(self):
        go_mod = (ROOT / "go.mod").read_text()
        go_sum = (ROOT / "go.sum").read_text()
        for name, (mod, checksums, nested) in {
            "new direct module": (go_mod + "require example.com/dep v1.0.0\n", go_sum, False),
            "transitive pin promoted to direct": (go_mod.replace(" // indirect", ""), go_sum, False),
            "changed pin": (go_mod.replace("v6.0.3", "v6.0.2"), go_sum, False),
            "replacement": (go_mod + "replace example.com/dep => ../private\n", go_sum, False),
            "unreviewed checksum": (go_mod, go_sum + "example.com/dep v1.0.0 h1:x=\n", False),
            "nested module": (go_mod, go_sum, True),
        }.items():
            with self.subTest(name), tempfile.TemporaryDirectory() as temporary:
                root = Path(temporary)
                (root / "go.mod").write_text(go_mod)
                (root / "go.sum").write_text(go_sum)
                self.assertEqual(POLICY.go_errors(root), [])
                (root / "go.mod").write_text(mod)
                (root / "go.sum").write_text(checksums)
                if nested:
                    (root / "tools").mkdir()
                    (root / "tools/go.mod").write_text("module example.com/tools\n")
                self.assertTrue(POLICY.go_errors(root))


if __name__ == "__main__":
    unittest.main()
