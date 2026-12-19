"""Enforce the accepted public Rust and Go dependency boundary without compiling."""

import json
from pathlib import Path
import subprocess
import sys
import tomllib


ALLOWED = {
    "nebula-connector-sdk": {
        "async-trait", "bytes", "futures", "jsonschema", "reqwest", "serde",
        "serde_json", "sha2", "thiserror", "tokio",
    },
    "nebula-connectors": {
        "nebula-connector-sdk", "axum", "base64", "chrono", "clap", "hmac",
        "jsonwebtoken", "reqwest", "rustls", "serde", "serde_json", "sha2",
        "tokio", "uuid", "zeroize",
    },
}
BUILD = {"nebula-connector-sdk": {"serde_json", "typify"}, "nebula-connectors": set()}
BINARY_TLS_FEATURE = "prefer-post-quantum"
GO_MODULE = "github.com/zeroset-inc/nebula-connectors"
GO_DIRECT = {"github.com/santhosh-tekuri/jsonschema/v6": "v6.0.3"}
GO_TRANSITIVE = {"golang.org/x/text": "v0.42.0", "github.com/dlclark/regexp2": "v1.11.0"}


def go_mod_entries(text):
    """Yield each go.mod directive's fields, expanding blocks, and whether it is marked indirect."""
    block = None
    for line in text.splitlines():
        code, _, comment = line.partition("//")
        fields = code.split()
        if not fields:
            continue
        if block:
            if fields == [")"]:
                block = None
            else:
                yield block, fields, comment.strip() == "indirect"
        elif fields[-1] == "(":
            block = fields[0]
        else:
            yield fields[0], fields[1:], comment.strip() == "indirect"


def go_errors(root):
    errors = []
    if [p for p in root.rglob("go.mod") if "target" not in p.parts] != [root / "go.mod"]:
        errors.append("nested or missing Go module requires approval")
        return errors
    if any(p.name in ("go.work", "go.work.sum") for p in root.rglob("go.work*")):
        errors.append("Go workspaces require approval")
    for directive, fields, indirect in go_mod_entries((root / "go.mod").read_text()):
        if directive == "module":
            if fields != [GO_MODULE]:
                errors.append("unexpected Go module path")
        elif directive == "require":
            approved = GO_TRANSITIVE if indirect else GO_DIRECT
            if len(fields) != 2 or approved.get(fields[0]) != fields[1]:
                errors.append(f"unapproved Go dependency {' '.join(fields)}")
        elif directive not in ("go", "toolchain"):
            errors.append(f"Go {directive} directive requires approval")
    reviewed = GO_DIRECT | GO_TRANSITIVE
    for line in (root / "go.sum").read_text().splitlines():
        path, version, _ = line.split(maxsplit=2)
        if reviewed.get(path) != version.removesuffix("/go.mod"):
            errors.append(f"unreviewed Go module {path} {version}")
    return errors


def check(root):
    errors = []
    workspace = tomllib.loads((root / "Cargo.toml").read_text())
    dependencies = workspace["workspace"]["dependencies"]
    members = workspace["workspace"]["members"]
    if set(members) - ALLOWED.keys():
        errors.append("unapproved public workspace member")
    if workspace.get("patch") or workspace.get("replace"):
        errors.append("dependency override requires approval")
    found = {p.parent.relative_to(root).as_posix() for p in root.rglob("Cargo.toml") if "target" not in p.parts and p.parent != root}
    if found != set(members):
        errors.append("unlisted or missing public package")
    for member in members:
        path = root / member / "Cargo.toml"
        if path.is_symlink() or not path.is_file():
            errors.append("invalid package manifest")
            continue
        manifest = tomllib.loads(path.read_text())
        name = manifest["package"]["name"]
        if name != member or name not in ALLOWED:
            errors.append("unapproved public package")
            continue
        if manifest.get("patch") or manifest.get("replace") or manifest.get("workspace"):
            errors.append("package dependency override requires approval")
        sections = [manifest, *manifest.get("target", {}).values()]
        for section in sections:
            for kind in ("dependencies", "dev-dependencies", "build-dependencies"):
                permitted = BUILD[name] if kind == "build-dependencies" else ALLOWED[name]
                for alias, entry in section.get(kind, {}).items():
                    if alias not in permitted:
                        errors.append(f"{name}: unapproved {kind} {alias}")
                        continue
                    if not isinstance(entry, dict) or entry != {"workspace": True}:
                        errors.append(f"{name}: dependency {alias} must inherit its reviewed workspace pin")
                    pin = dependencies.get(alias)
                    if isinstance(pin, str):
                        pin = {"version": pin}
                    if not isinstance(pin, dict):
                        errors.append(f"{name}: missing dependency pin {alias}")
                    elif alias == "nebula-connector-sdk":
                        if pin != {"path": "nebula-connector-sdk", "version": "=" + workspace["workspace"]["package"]["version"]}:
                            errors.append("SDK path must stay in the public workspace")
                    elif not str(pin.get("version", "")).startswith("=") or set(pin) - {"version", "features", "default-features"}:
                        errors.append(f"{name}: dependency {alias} needs an exact registry pin")
    for path in root.rglob("*"):
        if "target" not in path.parts and path.is_symlink():
            errors.append("public packages cannot escape through symlinks")
    lock = tomllib.loads((root / "Cargo.lock").read_text())
    for package in lock["package"]:
        if package["name"] in members and "source" not in package:
            continue
        if package.get("source") != "registry+https://github.com/rust-lang/crates.io-index" or len(package.get("checksum", "")) != 64:
            errors.append(f"unreviewed dependency source for {package['name']}")
    return errors


def binary_tls_errors(root):
    def cargo(*arguments):
        return subprocess.run(["cargo", *arguments, "--locked"], cwd=root, capture_output=True, text=True)

    metadata = cargo("metadata", "--no-deps", "--format-version", "1")
    if metadata.returncode:
        return [f"cargo metadata failed: {metadata.stderr.strip()}"]
    packages = [
        package["name"] for package in json.loads(metadata.stdout)["packages"]
        if any("bin" in target["kind"] for target in package["targets"])
    ]
    if not packages:
        return ["no package builds a binary"]
    errors = []
    for package in packages:
        tree = cargo("tree", "-p", package, "-e", "normal", "-i", "rustls", "--depth", "0", "--prefix", "none", "-f", "{f}")
        resolved = [set(line.split(",")) for line in tree.stdout.splitlines()]
        if tree.returncode:
            errors.append(f"{package}: cargo tree failed: {tree.stderr.strip()}")
        elif not resolved or not all(BINARY_TLS_FEATURE in features for features in resolved):
            errors.append(f"{package}: binaries must resolve rustls with {BINARY_TLS_FEATURE}")
    return errors


if __name__ == "__main__":
    root = Path(__file__).resolve().parent
    # Cargo may fetch dependencies, so it runs only after their sources pass review.
    errors = check(root) + go_errors(root) or binary_tls_errors(root)
    print("\n".join(errors) if errors else "Public connector dependency boundary passed")
    sys.exit(bool(errors))
