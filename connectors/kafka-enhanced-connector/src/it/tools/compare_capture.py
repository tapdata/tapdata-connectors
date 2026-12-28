#!/usr/bin/env python3
"""Compare Attunity (Qlik Replicate) and TapData captures field by field.

Input: JSONL produced by capture_kafka.py.

Both sides may use different envelopes:
    Attunity: {"headers": {...}, "data": {...}, "beforeData": {...}}
    TapData : {"op": "...", "after": {...}, "before": {...}}

Only business columns are compared. Volatile metadata (timestamp, changeSequence,
streamPosition, transactionId ...) is ignored by design.

Numbers are parsed into RawNumber so that the *literal text* and the JSON type
(number vs quoted string) are both preserved during comparison.

Example:
    python3 compare_capture.py --attunity attunity.jsonl --tapdata tapdata.jsonl \
        --pk id --ignore-fields c_ignored
"""

import argparse
import json
import sys
from collections import defaultdict


class RawNumber(str):
    """JSON number with its original text preserved."""


def parse_args():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--attunity", required=True, help="Attunity capture jsonl")
    parser.add_argument("--tapdata", required=True, help="TapData capture jsonl")
    parser.add_argument("--pk", required=True, help="comma separated primary key columns")
    parser.add_argument("--ignore-fields", default="",
                        help="comma separated business columns to skip")
    parser.add_argument("--max-diffs", type=int, default=50)
    return parser.parse_args()


def load(path, data_keys, before_keys):
    records = []
    with open(path, encoding="utf-8") as handle:
        for line in handle:
            line = line.strip()
            if not line:
                continue
            entry = json.loads(line)
            raw = entry.get("value")
            if raw is None:
                continue
            message = json.loads(raw, parse_float=RawNumber, parse_int=RawNumber)
            current = first_present(message, data_keys)
            previous = first_present(message, before_keys)
            operation = resolve_operation(message, current, previous)
            records.append({
                "operation": operation,
                "current": current,
                "previous": previous,
                "offset": entry.get("offset"),
            })
    return records


def first_present(message, keys):
    for key in keys:
        if isinstance(message, dict) and key in message:
            return message[key]
    return None


def resolve_operation(message, current, previous):
    headers = message.get("headers") if isinstance(message, dict) else None
    if isinstance(headers, dict) and headers.get("operation"):
        return str(headers["operation"]).upper()
    op = message.get("op") if isinstance(message, dict) else None
    if op:
        op = str(op).upper()
        for prefix in ("DML:", "DML_"):
            if op.startswith(prefix):
                return op[len(prefix):]
        return op
    if current is not None and previous is None:
        return "INSERT"
    if current is not None and previous is not None:
        return "UPDATE"
    return "DELETE"


def value_kind(value):
    if value is None:
        return "null"
    if isinstance(value, bool):
        return "boolean"
    if isinstance(value, RawNumber):
        return "number"
    if isinstance(value, str):
        return "string"
    if isinstance(value, (int, float)):
        return "number"
    if isinstance(value, list):
        return "array"
    if isinstance(value, dict):
        return "object"
    return type(value).__name__


def key_of(record, pk_columns):
    for image in (record["current"], record["previous"]):
        if isinstance(image, dict) and all(column in image for column in pk_columns):
            return tuple(str(image[column]) for column in pk_columns)
    return None


def group(records, pk_columns):
    grouped = defaultdict(list)
    for record in records:
        grouped[(record["operation"], key_of(record, pk_columns))].append(record)
    return grouped


def compare_images(kind, expected, actual, fields, diffs, key):
    for field in fields:
        left_present = field in expected
        right_present = isinstance(actual, dict) and field in actual
        if left_present != right_present:
            missing = "tapdata" if left_present else "attunity"
            diffs.append(f"[{kind}] {key} field={field} absent in {missing}")
            continue
        left = expected.get(field)
        right = actual.get(field) if right_present else None
        left_kind = value_kind(left)
        right_kind = value_kind(right)
        if left_kind != right_kind:
            diffs.append(f"[{kind}] {key} field={field} type {left_kind} != {right_kind} "
                         f"(attunity={left!r}, tapdata={right!r})")
            continue
        if left_kind in ("null", "object", "array"):
            continue
        if str(left) != str(right):
            diffs.append(f"[{kind}] {key} field={field} text {left!r} != {right!r}")


def main():
    args = parse_args()
    pk_columns = [column.strip() for column in args.pk.split(",") if column.strip()]
    ignored = {column.strip() for column in args.ignore_fields.split(",") if column.strip()}

    attunity = load(args.attunity, ["data"], ["beforeData"])
    tapdata = load(args.tapdata, ["after"], ["before"])
    if not attunity:
        print("no Attunity records captured", file=sys.stderr)
        return 2
    if not tapdata:
        print("no TapData records captured", file=sys.stderr)
        return 2

    left_groups = group(attunity, pk_columns)
    right_groups = group(tapdata, pk_columns)

    diffs = []
    compared = 0
    for key in sorted(set(left_groups) | set(right_groups), key=lambda item: str(item)):
        left_records = left_groups.get(key, [])
        right_records = right_groups.get(key, [])
        if len(left_records) != len(right_records):
            diffs.append(f"[count] {key} events attunity={len(left_records)} "
                         f"tapdata={len(right_records)}")
        for index in range(min(len(left_records), len(right_records))):
            left = left_records[index]
            right = right_records[index]
            compared += 1
            for kind, left_image, right_image in (
                    ("current", left["current"], right["current"]),
                    ("previous", left["previous"], right["previous"])):
                if left_image is None and right_image is None:
                    continue
                if left_image is None or right_image is None:
                    diffs.append(f"[{kind}] {key} one side has no {kind} image")
                    continue
                fields = (set(left_image) | set(right_image)) - ignored
                compare_images(kind, left_image, right_image, sorted(fields), diffs, key)
        if len(diffs) >= args.max_diffs:
            break

    print(f"compared {compared} event pair(s), {len(diffs)} difference(s)")
    for diff in diffs[:args.max_diffs]:
        print("  " + diff)
    return 1 if diffs else 0


if __name__ == "__main__":
    sys.exit(main())
