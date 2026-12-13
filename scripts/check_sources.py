#!/usr/bin/env python3
"""Check lint inheritance and review decisions on the actual workspace, not a crate list."""
import json
from pathlib import Path
import subprocess
import sys
import tomllib

ROOT = Path(__file__).resolve().parents[1]
REVIEW_AT = 300
REQUIRED = {
    "rust": {"unsafe_code"},
    "clippy": {
        "unwrap_used", "expect_used", "panic", "todo", "unimplemented", "unreachable",
        "indexing_slicing", "arithmetic_side_effects",
    },
}


def manifest(path):
    return tomllib.loads(path.read_text(encoding="utf-8"))


def failures():
    lints = manifest(ROOT / "Cargo.toml")["workspace"].get("lints", {})
    for group, rules in REQUIRED.items():
        for rule in sorted(rules):
            if lints.get(group, {}).get(rule) not in ("deny", "forbid"):
                yield f"workspace.lints.{group}.{rule}: require deny or forbid"
    members = json.loads(subprocess.check_output([
        "cargo", "metadata", "--format-version", "1", "--locked", "--no-deps",
    ], cwd=ROOT))
    for member in members["packages"]:
        file = Path(member["manifest_path"])
        if manifest(file).get("lints", {}).get("workspace") is not True:
            yield f"{file.relative_to(ROOT)}: must inherit workspace lints"

    reviews = manifest(ROOT / "scripts" / "source_reviews.toml")
    paths = subprocess.check_output([
        "git", "ls-files", "-z", "--cached", "--others", "--exclude-standard", "--", "*.rs"
    ], cwd=ROOT, text=True).split("\0")
    for path in sorted(set(paths) - {""}):
        file = ROOT / path
        if not file.exists():
            continue  # uncommitted deletion
        if file.stem in {"utils", "misc", "common", "helpers"}:
            yield f"{path}: name the responsibility of this module"
        lines = len(file.read_text(encoding="utf-8").splitlines())
        if lines <= REVIEW_AT:
            continue
        review = reviews.pop(path, {})
        if not review.get("reason", "").strip() or lines > review.get("maximum", 0):
            yield f"{path}: {lines} lines; split by responsibility or justify cohesion in source_reviews.toml"
    for path in sorted(reviews):
        yield f"{path}: obsolete length exception"


if __name__ == "__main__":
    errors = list(failures())
    for message in errors:
        print(message, file=sys.stderr)
    sys.exit(bool(errors))
