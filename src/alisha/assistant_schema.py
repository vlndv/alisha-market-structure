"""Offline validation for the three bundled, pinned confirmation schemas."""
from __future__ import annotations

import json
import re
from datetime import datetime
from functools import cache
from importlib.resources import files
from math import isfinite

from alisha.confirmation_protocol import canonical


class EvidenceError(ValueError):
    """The trusted interpretation preconditions failed."""


def json_bytes(value):
    return canonical(value).encode("ascii")


def load_bounded(raw, limit):
    if not isinstance(raw, bytes) or len(raw) > limit:
        raise EvidenceError("JSON payload exceeds the permitted byte contract")

    def unique(pairs):
        obj = {}
        for key, value in pairs:
            if key in obj:
                raise EvidenceError("Duplicate JSON field")
            obj[key] = value
        return obj

    def nonfinite(_):
        raise EvidenceError("Nonfinite JSON value")

    try:
        return json.loads(raw, object_pairs_hook=unique, parse_constant=nonfinite)
    except (UnicodeError, ValueError, RecursionError) as exc:
        raise EvidenceError("Malformed JSON") from exc


@cache
def schema(name):
    if name not in {"v1", "v2", "replay", "interpretation", "selection"}:
        raise EvidenceError("Unrecognized evidence schema")
    raw = files("alisha").joinpath("assistant_schemas", name + ".json").read_bytes()
    return load_bounded(raw, 40_000)


_TYPES = {
    "object": lambda value: isinstance(value, dict),
    "array": lambda value: isinstance(value, list),
    "string": lambda value: isinstance(value, str),
    "integer": lambda value: type(value) is int,
    "number": lambda value: type(value) is int or type(value) is float and isfinite(value),
    "boolean": lambda value: type(value) is bool,
    "null": lambda value: value is None,
}


def exact(left, right):
    return json_bytes(left) == json_bytes(right)


def _date_time(value):
    try:
        return datetime.fromisoformat(value).utcoffset() is not None and "T" in value
    except ValueError:
        return False


def _matches(value, rule, root):
    if isinstance(rule, bool):
        return rule
    ref = rule.get("$ref")
    # Supported resources are bundled; there is no external reference resolution.
    if ref is not None and (
        not ref.startswith("#/$defs/") or not _matches(value, root["$defs"][ref.removeprefix("#/$defs/")], root)
    ):
        return False
    kinds = rule.get("type")
    if kinds is not None and not any(_TYPES[k](value) for k in ([kinds] if isinstance(kinds, str) else kinds)):
        return False
    if "const" in rule and not exact(value, rule["const"]):
        return False
    if "enum" in rule and not any(exact(value, allowed) for allowed in rule["enum"]):
        return False
    if "oneOf" in rule and sum(_matches(value, part, root) for part in rule["oneOf"]) != 1:
        return False
    if "if" in rule:
        branch = "then" if _matches(value, rule["if"], root) else "else"
        if branch in rule and not _matches(value, rule[branch], root):
            return False
    if isinstance(value, dict):
        properties = rule.get("properties", {})
        if any(key not in value for key in rule.get("required", [])):
            return False
        if not all(_matches(value[k], sub, root) for k, sub in properties.items() if k in value):
            return False
        extra = rule.get("additionalProperties", True)
        return all(_matches(value[k], extra, root) for k in value.keys() - properties.keys())
    if isinstance(value, list):
        items = rule.get("items", True)
        return (rule.get("minItems", 0) <= len(value) <= rule.get("maxItems", len(value))
                and all(_matches(item, items, root) for item in value)
                and (not rule.get("uniqueItems") or len({json_bytes(item) for item in value}) == len(value)))
    if isinstance(value, str):
        return (len(value) <= rule.get("maxLength", len(value)) and len(value) >= rule.get("minLength", 0)
                and ("pattern" not in rule or re.search(rule["pattern"], value) is not None)
                and (rule.get("format") != "date-time" or _date_time(value)))
    if type(value) in {int, float}:
        return (value >= rule.get("minimum", value) and value <= rule.get("maximum", value)
                and ("exclusiveMinimum" not in rule or value > rule["exclusiveMinimum"]))
    return True


def validate(name, value):
    contract = schema(name)
    try:
        matches = _matches(value, contract, contract)
    except (TypeError, ValueError, OverflowError, RecursionError) as exc:
        raise EvidenceError("Invalid evidence schema values") from exc
    if not matches:
        raise EvidenceError("JSON does not satisfy the pinned evidence schema")
