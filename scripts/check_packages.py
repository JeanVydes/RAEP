#!/usr/bin/env python3
"""Inspect the actual Cargo archives of a local RAEP release candidate, without uploading."""
import argparse
from graphlib import TopologicalSorter
import hashlib
import json
from pathlib import Path, PurePosixPath
import subprocess
import tarfile
import tomllib

ROOT = Path(__file__).resolve().parents[1]


def require(ok, message):
    if not ok:
        raise SystemExit(message)


def inspect_package(archive, package, libraries, head, allow_dirty):
    """Read ordinary files only; never extract or execute archive contents."""
    name = package["name"]
    stem = archive.stem
    source = Path(package["manifest_path"]).parent
    with tarfile.open(archive, "r:gz") as tar:
        files = {}
        for member in tar:
            path = PurePosixPath(member.name)
            require(member.isfile() and not path.is_absolute() and ".." not in path.parts
                    and len(path.parts) > 1 and path.parts[0] == stem, f"{name}: invalid archive entry {path}")
            relative = str(path.relative_to(stem))
            require(relative not in files, f"{name}: duplicate {relative}")
            files[relative] = member

        def read(relative):
            require(relative in files, f"{name}: missing {relative}")
            return tar.extractfile(files[relative]).read()

        vcs = json.loads(read(".cargo_vcs_info.json"))["git"]
        require(vcs["sha1"] == head and (allow_dirty or not vcs.get("dirty")),
                f"{name}: stale or dirty archive")
        manifest = tomllib.loads(read("Cargo.toml").decode())
        normalized = manifest["package"]
        for key in ("name", "version", "license", "repository", "description", "rust-version",
                    "keywords", "categories"):
            require(normalized.get(key) and normalized[key] == package[key.replace("-", "_")],
                    f"{name}: incorrect {key}")
        for filename in ("LICENSE", "LICENSE-APACHE"):
            require(read(filename) == (ROOT / filename).read_bytes(), f"{name}: bad {filename}")
        require(read(normalized["readme"]) == (source / package["readme"]).read_bytes(),
                f"{name}: wrong readme")
        for key in ("lib", "test", "example", "bin", "bench"):
            targets = manifest.get(key, [])
            for target in [targets] if isinstance(targets, dict) else targets:
                require(target["path"] in files, f"{name}: missing {target['path']}")
        require(read("Cargo.toml.orig") == Path(package["manifest_path"]).read_bytes(),
                f"{name}: stale crate manifest")
        metadata_files = {"Cargo.toml", "Cargo.toml.orig", "Cargo.lock", ".cargo_vcs_info.json",
                          "LICENSE", "LICENSE-APACHE", normalized["readme"]}
        for relative in files.keys() - metadata_files:
            require(relative.startswith(("src/", "tests/", "examples/"))
                    and Path(relative).suffix in {".rs", ".py", ".json"},
                    f"{name}: unexpected package content {relative}")
            require(read(relative) == (source / relative).read_bytes(),
                    f"{name}: stale or invalid {relative}")
        if name == "raep-conformance":
            read("examples/host.rs")
            for asset in ("schemas.json", "vectors.json"):
                require(read(f"tests/data/{asset}") == (ROOT / asset).read_bytes(),
                        f"{name}: noncanonical {asset}")

    internal = set()
    for group in ("dependencies", "dev-dependencies", "build-dependencies"):
        for alias, dep in manifest.get(group, {}).items():
            library = dep.get("package", alias)
            require(dep.get("version") and not {"git", "path", "workspace", "registry"} & dep.keys(),
                    f"{name}: {alias} is not a versioned crates.io dependency")
            if library in libraries:
                require(dep["version"] == libraries[library]["version"],
                        f"{name}: wrong release line for {library}")
                internal.add(library)
    local = {d["name"] for d in package["dependencies"] if d.get("path")}
    require(local == internal, f"{name}: missing, extra or unpublished sibling dependency")
    print(f"{hashlib.sha256(archive.read_bytes()).hexdigest()}  {archive.name}  {len(files)} files")
    return sorted(internal)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--allow-dirty", action="store_true", help="local rehearsal only")
    args = parser.parse_args()
    metadata = json.loads(subprocess.check_output(
        ["cargo", "metadata", "--format-version", "1", "--locked", "--offline", "--no-deps"],
        cwd=ROOT))
    head = subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=ROOT, text=True).strip()
    folder = Path(metadata["target_directory"]) / "package"
    libraries = {p["name"]: p for p in metadata["packages"] if p["publish"] != []}
    expected = {
        path.parent.name
        for path in ROOT.glob("raep-*/Cargo.toml")
        if tomllib.loads(path.read_text()).get("package", {}).get("publish") is not False
    }
    require(len(expected) == 10 and expected == libraries.keys(), "unexpected package set")
    for package in libraries.values():
        require(package["publish"] in (None, ["crates-io"])
                and any("lib" in t["kind"] for t in package["targets"]),
                f"{package['name']}: expected a crates.io library")
    dependencies = {}
    for name, package in sorted(libraries.items()):
        archive = folder / f"{name}-{package['version']}.crate"
        require(archive.is_file(), f"{archive} not found; run cargo package first")
        dependencies[name] = inspect_package(archive, package, libraries, head, args.allow_dirty)
    print("Order including dev-dependencies:", *TopologicalSorter(dependencies).static_order())


if __name__ == "__main__":
    main()
