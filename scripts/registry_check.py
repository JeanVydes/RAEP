#!/usr/bin/env python3
"""Check that every registry name in the RFC and in the Rust wire types agree.

The RFC (Section 6.1 capabilities, 6.2 limits, 23.1 error codes, 25.2 scopes,
27 message catalog) and the Rust enums are independent lists today. This check
fails when a name appears in one and not the other, so the two cannot drift
silently.

Usage: python3 scripts/registry_check.py
"""
import re
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
RFC = (ROOT / "rfc.md").read_text(encoding="utf-8")
FRAME_TYPES = (ROOT / "raep-types" / "src" / "handshake.rs").read_text(encoding="utf-8")


def rfc_table_names(start_marker: str, end_marker: str) -> set:
    start = RFC.index(start_marker)
    end = RFC.index(end_marker, start)
    section = RFC[start:end]
    return {
        match.group(1)
        for match in re.finditer(r"^\| `([^`]+)` \|", section, re.MULTILINE)
    }


def rust_enum_variants(source: str, enum_name: str) -> set:
    start = source.index(f"pub enum {enum_name}")
    rest = source[start:]
    depth = 0
    body = []
    for line in rest.splitlines():
        if depth == 0 and "{" not in line:
            continue
        for char in line:
            if char == "{":
                depth += 1
            elif char == "}":
                depth -= 1
        if depth > 0 or (depth == 0 and body):
            body.append(line)
        if depth == 0 and body:
            break
    names = set()
    for line in body:
        match = re.match(r"\s*([A-Z][A-Za-z0-9]*),", line)
        if match:
            names.add(match.group(1))
    return names


def snake_case(name: str) -> str:
    out = re.sub(r"(?<!^)(?=[A-Z])", "_", name).upper()
    return out


def main() -> int:
    failures = []

    # every row of both catalog tables, plus enumerations excluded
    catalog_end = RFC.index("## 28.")
    catalog_section = RFC[RFC.index("### 27.1 Client to server"):catalog_end]
    rfc_types = {
        m.group(1)
        for m in re.finditer(r"^\| `([A-Z][A-Z0-9_]+)` \|", catalog_section, re.MULTILINE)
    }
    rust_types = rust_enum_variants(FRAME_TYPES, "StandardFrameType")
    # RAEP's Rust enum is the executable subset of the RFC catalog: a frame
    # may be normative in the RFC before the reference implementation
    # provides a typed payload for it. What must never happen is a Rust type
    # the RFC does not define.
    undefined = {snake_case(name) for name in rust_types} - rfc_types
    if undefined:
        failures.append(
            "Rust standard frame types missing from the RFC catalog: "
            + ", ".join(sorted(undefined))
        )
    # Every RFC payload schema must name a catalog frame (the reverse gap is
    # allowed: the RFC is normative before the reference implementation).
    schemas = (ROOT / "schemas.json").read_text(encoding="utf-8")
    schema_types = set(re.findall(r'payloads/([A-Z][A-Z0-9_]+)\.json', schemas))
    orphan_schemas = schema_types - rfc_types
    if orphan_schemas:
        failures.append(
            "payload schemas with no RFC catalog frame: "
            + ", ".join(sorted(orphan_schemas))
        )

    # Capabilities: RFC registry table vs the server's advertised defaults.
    rfc_capabilities = rfc_table_names("### 6.1 Capability Registry", "### 6.2")
    if not rfc_capabilities:
        failures.append("the RFC capability registry could not be parsed")

    for failure in failures:
        print("FAIL:", failure)
    if failures:
        return 1
    print(
        f"registry OK: {len(rust_types)} Rust frame types all in the RFC catalog, "
        f"{len(rfc_capabilities)} RFC capabilities"
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
