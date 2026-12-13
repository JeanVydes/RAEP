#!/usr/bin/env python3
"""Independently check the portable schema, offline resolution and both vector polarities."""
import json
from pathlib import Path
from jsonschema import Draft202012Validator
from referencing import Registry

ROOT = Path(__file__).resolve().parent


def check_references(root, value):
    if isinstance(value, list):
        for entry in value:
            check_references(root, entry)
    if isinstance(value, dict):
        for key, entry in value.items():
            if key in {"$ref", "$dynamicRef", "$recursiveRef"}:
                if not isinstance(entry, str) or not entry.startswith("#/"):
                    raise ValueError(f"nonlocal reference: {entry!r}")
                target = root
                for token in entry[2:].split("/"):
                    target = target[token.replace("~1", "/").replace("~0", "~")]
            check_references(root, entry)


def validate(schema, vectors):
    Draft202012Validator.check_schema(schema)
    check_references(schema, schema)
    validator = Draft202012Validator(schema, registry=Registry())
    ids = set()
    covered = set()
    for vector in vectors:
        name, valid = vector["id"], vector["valid"]
        if not isinstance(name, str) or not name or name in ids or not isinstance(valid, bool):
            raise ValueError(f"invalid or duplicate vector: {name!r}")
        ids.add(name)
        covered.add(valid)
        if validator.is_valid(vector["frame"]) != valid:
            raise ValueError(f"{name}: schema disagrees with expected validity {valid}")
    if covered != {True, False}:
        raise ValueError("both positive and negative frame vectors are required")
    print(f"Draft 2020-12: {len(ids)} vectors, all references local")


if __name__ == "__main__":
    validate(*(json.loads((ROOT / name).read_text(encoding="utf-8"))
               for name in ("schemas.json", "vectors.json")))
