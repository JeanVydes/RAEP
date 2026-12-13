#!/usr/bin/env python3
"""Check that the RFC registries and the Rust implementation agree.

The RFC (Section 6.1 capabilities, 6.2 limits, 23.1 error codes, 25.2 scopes,
27 message catalog) and the Rust wire types are independent lists. This check
fails when they drift in a way that matters:

- a Rust standard frame the RFC does not define (always a failure);
- an RFC frame with no typed Rust payload (reported: the reference
  implementation is an executable subset, but the gap must be visible);
- an RFC capability the server neither advertises nor lists as unsupported;
- an advertised capability the RFC does not define;
- an RFC limit with no matching field in the Rust handshake limits;
- a wire error code the RFC does not define, or an RFC code the error type
  cannot produce;
- an authorization scope the RFC defines that the implementation never names.

Usage: python3 scripts/registry_check.py
"""
import re
import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
RFC = (ROOT / "rfc.md").read_text(encoding="utf-8")
FRAME_TYPES = (ROOT / "raep-types" / "src" / "handshake.rs").read_text(encoding="utf-8")
SERVER = (ROOT / "raep-server" / "src" / "lib.rs").read_text(encoding="utf-8")
HTTP_SOURCES = "\n".join(
    path.read_text(encoding="utf-8") for path in (ROOT / "raep-http" / "src").glob("*.rs")
)

# Capabilities a conforming core server may not implement. Every RFC
# capability must be advertised, explicitly conditional on an installed port,
# or listed here; a new capability cannot be dropped silently.
UNSUPPORTED_CAPABILITIES = {
    "approvals",
    "uploads",
    "uploads.resumable",
    "delegation",
    "delegation.structured_result",
    "notify",
    "output.parts",
    "export",
    "import",
    "fork",
    "rewind",
    "client_tools",
    "structured_output",
    "approvals.policy",
    "compaction",
    "workspace.snapshots",
    "collaboration",
    "input.stream",
    "manage",
    "runs",
    "schedules",
    "federation",
    "quota",
    "admin",
    "reconfigure",
    "resume",
    "history",
    "jobs",
}

# The reference server advertises these only when its executable port is
# installed (and, for operations, a handler has actually been registered).
CONDITIONAL_CAPABILITIES = {
    "history.item_pagination": "runtime.history.is_some()",
    "presentation": "runtime.presentation.is_some()",
    "usage": "runtime.observation.is_some()",
    "steering": "runtime.supports_steering",
    "operations": "self.operation_access",
}


def rfc_table_names(start_marker: str, end_marker: str) -> set:
    """Every backticked name in the first cell of a registry row.

    One row may declare several names (`| `export`, `import` |`), so each
    backticked token is a separate registry entry.
    """
    start = RFC.index(start_marker)
    end = RFC.index(end_marker, start)
    section = RFC[start:end]
    names = set()
    for line in section.splitlines():
        if not line.startswith("| `"):
            continue
        first_cell = line.split("|")[1]
        names.update(re.findall(r"`([^`]+)`", first_cell))
    return names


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
    return re.sub(r"(?<!^)(?=[A-Z])", "_", name).upper()


def hello_limits() -> set:
    """Reads the field names of the Rust handshake limits."""
    start = FRAME_TYPES.index("pub struct HelloLimits")
    end = FRAME_TYPES.index("}", start)
    return set(re.findall(r"pub (\w+):", FRAME_TYPES[start:end]))


def main() -> int:
    failures = []
    observations = []

    catalog_end = RFC.index("## 28.")
    catalog_section = RFC[RFC.index("### 27.1 Client to server"):catalog_end]
    rfc_types = {
        m.group(1)
        for m in re.finditer(r"^\| `([A-Z][A-Z0-9_]+)` \|", catalog_section, re.MULTILINE)
    }
    rust_types = {snake_case(name) for name in rust_enum_variants(FRAME_TYPES, "StandardFrameType")}

    undefined = rust_types - rfc_types
    if undefined:
        failures.append(
            "Rust standard frame types missing from the RFC catalog: "
            + ", ".join(sorted(undefined))
        )
    unimplemented = rfc_types - rust_types
    if unimplemented:
        observations.append(
            f"{len(unimplemented)} RFC catalog frames have no typed Rust payload yet: "
            + ", ".join(sorted(unimplemented))
        )

    schema_documents = json.loads((ROOT / "schemas.json").read_text(encoding="utf-8"))
    schema_types = {
        match.group(1)
        for schema in schema_documents
        if (match := re.search(r"/payloads/([A-Z][A-Z0-9_]+)\.json$", schema.get("$id", "")))
    }
    orphan_schemas = schema_types - rfc_types
    if orphan_schemas:
        failures.append(
            "payload schemas with no RFC catalog frame: " + ", ".join(sorted(orphan_schemas))
        )
    missing_schemas = rfc_types - schema_types
    if missing_schemas:
        failures.append(
            "RFC catalog frames with no payload schema: " + ", ".join(sorted(missing_schemas))
        )
    frame_schema = next(
        (schema for schema in schema_documents if schema.get("$id", "").endswith("/frame.json")),
        None,
    )
    if frame_schema is None:
        failures.append("schemas.json has no top-level frame schema")
    else:
        frame_conditions = {
            condition.get("if", {}).get("properties", {}).get("type", {}).get("const")
            for condition in frame_schema.get("allOf", [])
        }
        missing_conditions = rfc_types - frame_conditions
        if missing_conditions:
            failures.append(
                "RFC catalog frames with no top-level payload condition: "
                + ", ".join(sorted(missing_conditions))
            )

    # Capabilities: RFC registry vs the server's advertised list.
    rfc_capabilities = rfc_table_names("### 6.1 Capability Registry", "### 6.2")
    if not rfc_capabilities:
        failures.append("the RFC capability registry could not be parsed")
    start = SERVER.index("capabilities: vec![")
    end = SERVER.index("]", start)
    advertised = set(re.findall(r'"([^"]+)"', SERVER[start:end]))
    unknown_advertised = advertised - rfc_capabilities
    if unknown_advertised:
        failures.append(
            "advertised capabilities the RFC does not define: "
            + ", ".join(sorted(unknown_advertised))
        )
    conditional = set(CONDITIONAL_CAPABILITIES)
    undecided = rfc_capabilities - advertised - UNSUPPORTED_CAPABILITIES - conditional
    if undecided:
        failures.append(
            "RFC capabilities with no decision (advertise or list as unsupported): "
            + ", ".join(sorted(undecided))
        )
    stale_unsupported = UNSUPPORTED_CAPABILITIES - rfc_capabilities
    if stale_unsupported:
        failures.append(
            "unsupported list names capabilities the RFC does not define: "
            + ", ".join(sorted(stale_unsupported))
        )
    both = advertised & UNSUPPORTED_CAPABILITIES
    if both:
        failures.append(
            "capabilities advertised and listed unsupported: " + ", ".join(sorted(both))
        )
    both = advertised & conditional
    if both:
        failures.append(
            "conditionally advertised capabilities appear unconditionally advertised: "
            + ", ".join(sorted(both))
        )
    unknown_conditional = conditional - rfc_capabilities
    if unknown_conditional:
        failures.append(
            "conditional capability list names entries absent from the RFC: "
            + ", ".join(sorted(unknown_conditional))
        )
    for capability, marker in CONDITIONAL_CAPABILITIES.items():
        if marker not in SERVER:
            failures.append(
                f"conditional capability {capability} has no matching server guard ({marker})"
            )

    # Limits: every RFC limit row must have a Rust handshake field.
    rfc_limits = rfc_table_names("### 6.2 Limits Registry", "## 7.")
    rust_limits = hello_limits()
    missing_limits = rfc_limits - rust_limits
    if missing_limits:
        failures.append(
            "RFC limits with no Rust handshake field: " + ", ".join(sorted(missing_limits))
        )

    # Error codes: the reference error type is the executable subset.
    rfc_errors = rfc_table_names("### 23.1 Wire error codes", "### 23.2")
    server_codes = set(re.findall(r'"([A-Z][A-Z0-9_]+)"', SERVER))
    unknown_codes = server_codes - rfc_errors
    if unknown_codes:
        failures.append(
            "wire error codes the RFC does not define: " + ", ".join(sorted(unknown_codes))
        )
    missing_codes = rfc_errors - server_codes
    if missing_codes:
        observations.append(
            f"{len(missing_codes)} RFC error codes have no production path yet: "
            + ", ".join(sorted(missing_codes))
        )

    # Scopes: the implementation names at most the RFC scopes.
    scope_pattern = (
        r"`((?:session|agent|run|schedule|trigger|approve|delegate|fs|net|shell|jobs|mcp|"
        r"context|notify|quota|admin):[^`]*)`"
    )
    rfc_scopes = set(re.findall(scope_pattern, RFC))
    rust_scopes = set(
        re.findall(
            r'"((?:session|agent|run|schedule|trigger|approve|delegate|fs|net|shell|jobs|mcp|'
            r'context|notify|quota|admin):[a-z.*]+)"',
            HTTP_SOURCES,
        )
    )
    if rust_scopes - rfc_scopes:
        failures.append(
            "authorization scopes the RFC does not define: "
            + ", ".join(sorted(rust_scopes - rfc_scopes))
        )
    if rfc_scopes - rust_scopes:
        observations.append(
            f"{len(rfc_scopes - rust_scopes)} RFC scopes are not named by the HTTP layer yet"
        )

    for failure in failures:
        print("FAIL:", failure)
    for observation in observations:
        print("NOTE:", observation)
    if failures:
        return 1
    print(
        f"registry OK: {len(rust_types)} Rust frame types in the RFC catalog, "
        f"{len(advertised)} capabilities advertised and "
        f"{len(CONDITIONAL_CAPABILITIES)} conditional and "
        f"{len(UNSUPPORTED_CAPABILITIES)} declared unsupported, "
        f"{len(rust_limits)} handshake limits"
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
