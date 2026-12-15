import copy
from pathlib import Path
import sys
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))
from audit_public_sources import PUBLIC_REGISTRY, violations


class PublicSourceAudit(unittest.TestCase):
    def setUp(self):
        self.root = Path("/disposable/project")
        self.manifest = {"lints": {"rust": {"unsafe_code": "forbid"}}}
        self.metadata = {
            "workspace_members": ["root"],
            "packages": [
                {"id": "root", "name": "root", "manifest_path": str(self.root / "Cargo.toml"), "license": "Apache-2.0"},
                {"id": "dep", "name": "dep", "source": PUBLIC_REGISTRY, "license_file": "LICENSE"},
            ],
        }

    def test_public_registry_and_license_file_are_valid(self):
        self.assertEqual(violations(self.metadata, self.manifest, self.root), [])

    def test_private_git_registry_and_external_paths_are_rejected(self):
        for origin in [None, "git+https://private.invalid/repository", "registry+https://private.invalid/index"]:
            metadata = copy.deepcopy(self.metadata)
            metadata["packages"][1]["source"] = origin
            self.assertIn("non-public dependency source: dep", violations(metadata, self.manifest, self.root))

    def test_previous_foyer_fork_exception_is_rejected(self):
        revision = "d60dd0462c1de1e0853590791371208b659c90bf"
        source = f"git+https://github.com/borislitv/foyer?rev={revision}#{revision}"
        for name in ["foyer", "foyer-common", "foyer-memory", "foyer-storage", "foyer-tokio", "foyer-opendal"]:
            with self.subTest(package=name):
                metadata = copy.deepcopy(self.metadata)
                metadata["packages"][1].update(name=name, source=source)
                self.assertIn(
                    f"non-public dependency source: {name}",
                    violations(metadata, self.manifest, self.root),
                )

    def test_only_exact_upstream_foyer_packages_and_commit_are_allowed(self):
        revision = "66753449513d2292e702f0ad66dea2b173a52702"
        url = "git+https://github.com/foyer-rs/foyer"
        source = f"{url}?rev={revision}#{revision}"
        dependency = self.metadata["packages"][1]
        for name in ["foyer", "foyer-common", "foyer-memory", "foyer-opendal", "foyer-storage", "foyer-tokio"]:
            dependency.update(name=name, source=source)
            self.assertEqual(violations(self.metadata, self.manifest, self.root), [])
        for name, origin in [
            ("foyer", f"{url}?branch=main#{revision}"),
            ("foyer", f"{url}?rev={revision[:7]}#{revision}"),
            ("foyer", f"{url}?rev={revision}#{'f' * 40}"),
            ("foyer", source.replace("foyer-rs/", "other/")),
            ("foyer-storage", PUBLIC_REGISTRY),
            ("unrelated", source),
            ("foyer-extension", source),
            ("foyer-bytesize", source),
        ]:
            with self.subTest(name=name, source=origin):
                dependency.update(name=name, source=origin)
                self.assertTrue(violations(self.metadata, self.manifest, self.root))

    def test_unsafe_policy_cannot_be_relaxed(self):
        for policy in ["allow", "warn", "deny", None]:
            manifest = {"lints": {"rust": {"unsafe_code": policy}}}
            self.assertTrue(violations(self.metadata, manifest, self.root))

    def test_workspace_members_cannot_hide_an_external_dependency(self):
        self.metadata["workspace_members"].append("dep")
        self.metadata["packages"][1]["manifest_path"] = "/external/Cargo.toml"
        self.assertIn("unexpected workspace source: dep", violations(self.metadata, self.manifest, self.root))


if __name__ == "__main__":
    unittest.main()
