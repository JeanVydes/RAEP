#!/usr/bin/env python3
"""Check the standalone external consumer's declared and resolved normal graph."""
import json
from pathlib import Path
import subprocess
import sys

ROOT = Path(__file__).resolve().parents[1]
MANIFEST = ROOT / "raep-conformance" / "tests" / "external_consumer" / "Cargo.toml"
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


def host_triple():
    output = subprocess.check_output(["rustc", "-vV"], text=True)
    for line in output.splitlines():
        if line.startswith("host: "):
            return line.split(": ", 1)[1].strip()
    print("FAIL: rustc host triple unavailable")
    sys.exit(1)


def metadata(triple):
    # No --offline: CI may need index metadata even though it will only use
    # packages for the host platform. --filter-platform excludes other targets.
    return json.loads(
        subprocess.check_output(
            [
                "cargo",
                "metadata",
                "--format-version",
                "1",
                "--manifest-path",
                str(MANIFEST),
                "--locked",
                "--filter-platform",
                triple,
            ],
            text=True,
        )
    )


def main():
    meta = metadata(host_triple())
    packages = {package["id"]: package for package in meta["packages"]}
    root = next(
        package
        for package in packages.values()
        if package["name"] == "external-raep-consumer"
    )
    normal_direct = {
        dependency["name"]
        for dependency in root["dependencies"]
        if dependency.get("kind") is None
    }
    if normal_direct != DIRECT:
        print(
            "FAIL: external consumer normal dependencies "
            f"{sorted(normal_direct)} != {sorted(DIRECT)}"
        )
        return 1
    nodes = {node["id"]: node for node in meta["resolve"]["nodes"]}
    reached = set()
    stack = [root["id"]]
    while stack:
        current = stack.pop()
        if current in reached:
            continue
        reached.add(current)
        for dependency in nodes[current]["deps"]:
            if any(kind.get("kind") is None for kind in dependency["dep_kinds"]):
                stack.append(dependency["pkg"])
    reached_names = {packages[identity]["name"] for identity in reached}
    forbidden = reached_names & FORBIDDEN
    if forbidden:
        print(f"FAIL: forbidden normal dependencies: {sorted(forbidden)}")
        return 1
    raep = sorted(name for name in reached_names if name.startswith("raep-"))
    print(f"external consumer OK: direct={sorted(DIRECT)} raep_normal={raep}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
