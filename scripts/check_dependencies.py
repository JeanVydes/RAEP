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

# Restrict production layers independently of test-only consumers.
INDEPENDENT = {"raep-server", "raep-http", "raep-client", "raep-net", "raep-example", "raep-conformance"}
PURE = {"tokio", "axum", "reqwest", "tokio-tungstenite", "hyper", "hyper-util", "rustls"}
FORBIDDEN = {
    "raep-types": INDEPENDENT | PURE | {"raep-ports", "raep-core", "raep-memory", "raep-transport"},
    "raep-core": INDEPENDENT | PURE | {"raep-ports", "raep-memory", "raep-transport"},
    "raep-ports": INDEPENDENT | {"raep-memory"},
    "raep-transport": INDEPENDENT | PURE,
    "raep-server": {"raep-http", "raep-client", "raep-net", "raep-example", "raep-conformance"},
    "raep-client": PURE | {"raep-server", "raep-http", "raep-net", "raep-example", "raep-conformance"},
    "raep-net": {"raep-server", "raep-http", "raep-example", "raep-conformance"},
    "raep-example": {"raep-conformance"},
    "raep-memory": INDEPENDENT,
    "raep-http": {"raep-net", "raep-example", "raep-conformance"},
}
# The reference domain is a consumer/example vocabulary, never a production dependency
# of the protocol crates. `raep-reference` may depend on `raep-types` and
# `raep-client` (for the domain-side message assembler), and nothing else from RAEP.
REFERENCE_DOMAIN = "raep-reference"
for _protocol_crate in (
    "raep-types", "raep-core", "raep-ports", "raep-transport", "raep-server",
    "raep-client", "raep-net", "raep-memory", "raep-http",
):
    FORBIDDEN[_protocol_crate] = FORBIDDEN[_protocol_crate] | {REFERENCE_DOMAIN}
FORBIDDEN[REFERENCE_DOMAIN] = (
    (INDEPENDENT - {"raep-client"})
    | PURE
    | {"raep-core", "raep-memory", "raep-ports", "raep-transport"}
)

REFERENCE_REPOS = ("norte", "faceta", "terminalui", "icr", "async-openai", "aws-sdk-bedrock")
RETIRED = {"raep-application", "raep-domain"}
FORBIDDEN_STORAGE_PACKAGES = {
    "raep-sqlite", "rusqlite", "tokio-rusqlite", "sqlx", "diesel",
    "sled", "rocksdb", "redb",
}


def metadata():
    out = subprocess.run(
        ["cargo", "metadata", "--format-version", "1", "--all-features", "--locked", "--offline"],
        capture_output=True, text=True, check=False,
    )
    if out.returncode != 0:
        out = subprocess.run(
            ["cargo", "metadata", "--format-version", "1", "--all-features", "--locked"],
            capture_output=True, text=True, check=True,
        )
    return json.loads(out.stdout)


def graph(meta):
    names = {p["id"]: p["name"] for p in meta["packages"]}
    # Use package IDs throughout traversal. Two versions of one package can
    # have different dependency trees; neither may mask the other.
    edges = {
        node["id"]: {
            dep["pkg"] for dep in node["deps"]
            if any(kind["kind"] != "dev" for kind in dep["dep_kinds"])
        }
        for node in meta["resolve"]["nodes"]
    }
    return {
        names[root]: {names[dep] for dep in reachable(edges, root)}
        for root in meta["workspace_members"]
    }


def reachable(edges, start):
    seen, stack = set(), [start]
    while stack:
        current = stack.pop()
        for nxt in edges.get(current, ()):
            if nxt not in seen:
                seen.add(nxt)
                stack.append(nxt)
    return seen


def violations(graph, packages):
    failures = []
    for crate, forbidden in FORBIDDEN.items():
        if crate not in graph:
            failures.append(f"missing expected crate {crate}")
            continue
        for banned in sorted(forbidden & graph[crate]):
            failures.append(f"{crate} must not depend on {banned}")
    # All dependencies, including dev-only and renamed dependencies.
    for name in sorted(packages):
        normalized = name.lower().replace("_", "-")
        if any(normalized == ref or normalized.startswith(ref + "-") for ref in REFERENCE_REPOS):
            failures.append(f"forbidden consumer dependency: {name}")
        if name in RETIRED | FORBIDDEN_STORAGE_PACKAGES:
            failures.append(f"forbidden runtime or storage package: {name}")
    return failures


def storage_files():
    """Reject checked-in SQL migrations/schemas in the RAEP workspace."""
    root = Path(__file__).resolve().parent.parent
    return [
        path for path in root.rglob("*.sql")
        if ".git" not in path.parts and "target" not in path.parts
    ]


def self_test():
    # A renamed, transitive dependency behind the first of two versions
    # must not disappear when the graph also contains a harmless version.
    def node(package, *dependencies):
        return {"id": package, "deps": [
            {"pkg": dep, "dep_kinds": [{"kind": None}]} for dep in dependencies
        ]}

    fixture = {
        "workspace_members": ["raep-types"],
        "packages": [{"id": p, "name": p.split("@")[0]}
                     for p in ("raep-types", "bridge@1", "bridge@2", "raep-server")],
        "resolve": {"nodes": [
            node("raep-types", "bridge@1"), node("bridge@1", "raep-server"),
            node("bridge@2"), node("raep-server"),
        ]},
    }
    if "raep-types must not depend on raep-server" not in violations(graph(fixture), set()):
        sys.exit("self-test: hidden transitive dependency not detected")


def main():
    meta = metadata()
    edges = graph(meta)
    failures = violations(edges, {p["name"] for p in meta["packages"]})
    for package in meta["packages"]:
        if package["name"] == "raep-example" and any(
            dep["name"] == "raep-conformance" for dep in package["dependencies"]
        ):
            failures.append("raep-example must not use conformance fixtures, even in tests")
    failures.extend(
        f"RAEP must not ship SQL schema or migration files: {path.relative_to(Path(__file__).resolve().parent.parent)}"
        for path in storage_files()
    )
    if "--self-test" in sys.argv:
        self_test()
    for failure in failures:
        print("FAIL:", failure)
    if failures:
        return 1
    print(f"dependency graph OK ({len(edges)} workspace crates)")
    return 0


if __name__ == "__main__":
    sys.exit(main())
