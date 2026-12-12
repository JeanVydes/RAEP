#!/usr/bin/env python3
"""Enforce RAEP's architecture through Cargo's dependency graph.

Reads `cargo metadata` (no network access needed once the workspace is
resolved) and fails on a forbidden dependency edge. Also runs a self-test:
it checks that the rules would catch a known violation, so a silently broken
checker cannot pass.

Usage: python3 scripts/check_dependencies.py [--self-test]
"""
import json
from pathlib import Path
import subprocess
import sys

# crate -> crates it must not depend on (directly or transitively)
FORBIDDEN = {
    "raep-types": [
        "raep-ports",
        "raep-application",
        "raep-server",
        "raep-http",
        "raep-client",
        "raep-conformance",
        "tokio",
        "axum",
    ],
    "raep-core": ["raep-application", "raep-server", "raep-http", "raep-client", "raep-conformance"],
    "raep-domain": ["raep-types", "raep-ports", "raep-server", "raep-http", "raep-client"],
    "raep-ports": ["raep-server", "raep-http", "raep-client", "raep-conformance"],
    "raep-transport": ["raep-server", "raep-http", "raep-client", "tokio", "axum"],
    "raep-server": ["raep-http", "raep-client", "raep-conformance"],
    "raep-client": ["raep-server", "raep-http", "raep-conformance"],
    "raep-memory": ["raep-server", "raep-http", "raep-client"],
}

# every crate in the workspace that must stay independent of the reference consumers
NO_REFERENCE_CONSUMERS = [
    "raep-types", "raep-core", "raep-domain", "raep-ports", "raep-application",
    "raep-memory", "raep-transport", "raep-server", "raep-http", "raep-client",
    "raep-conformance",
]
REFERENCE_REPOS = ["norte-code", "norte", "norte_code", "faceta", "terminalui"]
FORBIDDEN_STORAGE_PACKAGES = {
    "raep-sqlite", "rusqlite", "tokio-rusqlite", "sqlx", "diesel",
    "sled", "rocksdb", "redb",
}


def metadata():
    out = subprocess.run(
        ["cargo", "metadata", "--format-version", "1", "--all-features", "--offline"],
        capture_output=True, text=True, check=False,
    )
    if out.returncode != 0:
        out = subprocess.run(
            ["cargo", "metadata", "--format-version", "1", "--all-features"],
            capture_output=True, text=True, check=True,
        )
    return json.loads(out.stdout)


def graph(meta):
    packages = {p["id"]: p["name"] for p in meta["packages"]}
    edges = {}
    for node in meta["resolve"]["nodes"]:
        edges[packages[node["id"]]] = {
            packages[d["pkg"]] for d in node["deps"] if d["pkg"] in packages
        }
    return edges


def reachable(edges, start):
    seen, stack = set(), [start]
    while stack:
        current = stack.pop()
        for nxt in edges.get(current, ()):
            if nxt not in seen:
                seen.add(nxt)
                stack.append(nxt)
    return seen


def violations(edges):
    failures = []
    for crate, forbidden in FORBIDDEN.items():
        if crate not in edges:
            failures.append(f"missing expected crate {crate}")
            continue
        transitive = reachable(edges, crate)
        for banned in forbidden:
            if banned in transitive:
                failures.append(f"{crate} must not depend on {banned}")
    for crate in NO_REFERENCE_CONSUMERS:
        transitive = reachable(edges, crate) if crate in edges else set()
        for name in transitive:
            lowered = name.lower()
            if any(ref in lowered for ref in REFERENCE_REPOS):
                failures.append(f"{crate} must not depend on reference consumer {name}")
    for name in sorted(set(edges) & FORBIDDEN_STORAGE_PACKAGES):
        failures.append(f"RAEP must not ship a production storage backend dependency: {name}")
    return failures


def storage_files():
    """Reject checked-in SQL migrations/schemas in the RAEP workspace."""
    root = Path(__file__).resolve().parent.parent
    return [
        path for path in root.rglob("*.sql")
        if ".git" not in path.parts and "target" not in path.parts
    ]


def self_test(edges):
    """A deliberately wrong edge must be detected by the same checker."""
    synthetic = dict(edges)
    synthetic.setdefault("raep-types", set()).add("raep-server")
    detected = any("raep-types must not depend on raep-server" in f
                   for f in violations(synthetic))
    if not detected:
        print("SELF-TEST FAILED: the checker does not detect a known violation")
        return 1
    print("self-test: a forbidden edge is detected")
    return 0


def main():
    edges = graph(metadata())
    failures = violations(edges)
    failures.extend(
        f"RAEP must not ship SQL schema or migration files: {path.relative_to(Path(__file__).resolve().parent.parent)}"
        for path in storage_files()
    )
    if "--self-test" in sys.argv:
        status = self_test(edges)
        if status:
            return status
    for failure in failures:
        print("FAIL:", failure)
    if failures:
        return 1
    print(f"dependency graph OK ({len(edges)} workspace crates)")
    return 0


if __name__ == "__main__":
    sys.exit(main())
