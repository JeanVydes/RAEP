#!/usr/bin/env python3
"""Check the standalone external consumer's declared and normal dependency graph."""
from pathlib import Path
import tomllib
import sys

ROOT = Path(__file__).resolve().parents[1]
FIXTURE = ROOT / "raep-conformance" / "tests" / "external_consumer"
MANIFEST = FIXTURE / "Cargo.toml"
DIRECT = {"raep-client", "raep-net", "service-domain"}
FORBIDDEN = {
    "raep-server",
    "raep-http",
    "raep-ports",
    "raep-memory",
    "raep-core",
    "raep-reference",
    "raep-conformance",
    "raep-example",
    "raep-benches",
}


def manifest(path):
    return tomllib.loads(path.read_text(encoding="utf-8"))


def normalized(dependency):
    return dependency if isinstance(dependency, dict) else {}


def dependency_name(name, dependency):
    return normalized(dependency).get("package", name)


def local_manifest(name, dependencies):
    local = normalized(dependencies.get(name, {})).get("path")
    if local:
        return (FIXTURE / local).resolve() / "Cargo.toml"
    candidate = ROOT / name / "Cargo.toml"
    return candidate if candidate.is_file() else None


def main():
    root = manifest(MANIFEST)
    normal = root.get("dependencies", {})
    direct = {dependency_name(name, dependency) for name, dependency in normal.items()}
    if direct != DIRECT:
        print(f"FAIL: external consumer normal dependencies {sorted(direct)} != {sorted(DIRECT)}")
        return 1

    reached = set()
    pending = [(name, normal[name]) for name in sorted(normal)]
    while pending:
        name, dependency = pending.pop()
        package = dependency_name(name, dependency)
        if package in FORBIDDEN:
            print(f"FAIL: forbidden normal dependency: {package}")
            return 1
        if package in reached or (
            not package.startswith("raep-") and package != "service-domain"
        ):
            continue
        path = local_manifest(package, normal) if package in normal else ROOT / package / "Cargo.toml"
        if path is None or not path.is_file():
            continue
        reached.add(package)
        parsed = manifest(path)
        for child, child_dependency in parsed.get("dependencies", {}).items():
            child_package = dependency_name(child, child_dependency)
            if child_package.startswith("raep-") or child_package in DIRECT:
                pending.append((child, child_dependency))
    forbidden = reached & FORBIDDEN
    if forbidden:
        print(f"FAIL: forbidden normal dependencies: {sorted(forbidden)}")
        return 1
    print(
        f"external consumer OK: direct={sorted(direct)} "
        f"raep_normal={sorted(reached)}"
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
