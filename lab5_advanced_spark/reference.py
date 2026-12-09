"""Independent Python calculations used to check Spark's validation, windows and watermark."""
import json
import math
import re
from collections import Counter, defaultdict
from datetime import datetime, timedelta, timezone
from streaming_runtime.core import check, json_rows, load, original_lines

MINUTE = 60_000_000
EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)


def micros(value):
    dt = datetime.fromisoformat(value)
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return (dt - EPOCH) // timedelta(microseconds=1)


def stamp(timestamp):
    return (EPOCH + timedelta(microseconds=timestamp)).isoformat()


def parse(line):
    try:
        row = json.loads(line)
    except ValueError:
        return None, "malformed_json"
    device = row.get("device_id")
    if not isinstance(device, str) or not re.fullmatch(r"sensor-[0-9]+", device):
        return None, "invalid_device"
    try:
        timestamp = micros(row["event_time"])
    except (ValueError, KeyError, TypeError):
        return None, "invalid_time"
    try:
        temp = float(row["temperature"])
        if not math.isfinite(temp) or not -80 <= temp <= 80:
            raise ValueError
    except (ValueError, KeyError, TypeError):
        return None, "invalid_temperature"
    code = {"fr": "FR", "france": "FR", "usa": "US", "united states": "US"}.get(str(row.get("country")).strip().lower())
    if not code:
        return None, "unrecognized_country"
    return (device, timestamp, temp, code), None


def reference_windows(valid):
    expected = {name: Counter() for name in ("tumbling", "sliding", "sessions2", "sessions10")}
    by_device = defaultdict(list)
    for device, timestamp, _, _ in valid.values():
        start = timestamp // (5 * MINUTE) * 5 * MINUTE
        expected["tumbling"][device, start, start + 5 * MINUTE] += 1
        for i in range(5):
            start = timestamp // MINUTE * MINUTE - i * MINUTE
            expected["sliding"][device, start, start + 5 * MINUTE] += 1
        by_device[device].append(timestamp)
    for device, timestamps in by_device.items():
        for gap in (2, 10):
            start = end = None
            count = 0
            for ts in sorted(timestamps):
                if end is None or ts > end:
                    if count:
                        expected[f"sessions{gap}"][device, start, end] = count
                    start, count = ts, 0
                end = ts + gap * MINUTE
                count += 1
            expected[f"sessions{gap}"][device, start, end] = count
    return expected


def indexed(rows):
    return {(r["device_id"], r["start_us"], r["end_us"]): r["count"] for r in rows}


def show(key, count):
    device, start, end = key
    return {"device": device, "start": stamp(start), "end": stamp(end), "count": count}


def verify_experiments(args, manifest, source):
    src = list(original_lines(source))
    validators = {}
    reasons = Counter()
    valid = {}
    for quality in ("rejected", "valid"):
        for row in json_rows(args.folder / "validation" / ("quality=" + quality)):
            offset = row["offset"]
            check(offset not in validators and row["raw"].encode() == src[offset], "Duplicated offset or changed payload")
            validators[offset] = row
            item, reason = parse(src[offset])
            check(row.get("reason") == reason and (quality == "rejected") == bool(reason), "Validation disagrees with source")
            if reason:
                reasons[reason] += 1
            else:
                # Spark's default JSON timestamp writer prints milliseconds. Window keys keep microseconds.
                device, ts, temp, code = item
                check((device, ts // 1000, temp, code) == (row["device_id"], micros(row["event_ts"]) // 1000, row["temp"], row["country_code"]),
                      "Normalized fields differ from the original record")
                valid[offset] = item
    check(sorted(validators) == list(range(len(src))) and len(src) == manifest["published"], "Missing input records")
    expected = reference_windows(valid)
    for name in expected:
        batches = sorted((args.folder / name).glob("batch-*"))
        check(batches, f"No streaming output for {name}")
        actual = {}
        for folder in (batches if name == "tumbling" else batches[-1:]):
            actual.update(indexed(json_rows(folder)))
        check(actual == expected[name], f"{name}: Spark window membership or counts differ")
    append = indexed(json_rows(args.folder / "tumbling_append"))
    for key, count in append.items():
        check(0 < count <= expected["tumbling"][key], "Impossible finalized count")
    progress = load(args.folder / "progress/tumbling_append.json")
    sample = None
    pos = 0
    for p in progress:
        limit = pos + p["numInputRows"]
        if sample is None and p["dropped_by_watermark"]:
            mark = p["eventTime"]["watermark"]
            for offset in range(pos, limit):
                if offset not in valid:
                    continue
                device, ts, _, _ = valid[offset]
                start = ts // (5 * MINUTE) * 5 * MINUTE
                key = (device, start, start + 5 * MINUTE)
                if key[2] <= micros(mark) and expected["tumbling"][key] == 1 and key not in append:
                    sample = {"offset": offset, "event_time": stamp(ts), **show(key, 1), "batch_id": p["batchId"],
                              "watermark": mark, "appears_in_append_output": False}
                    break
        pos = limit
    check(sample is not None, "No demonstrable late event in the ten-batch replay")
    device, ts, *_ = valid[30]
    examples = {name: [show(k, n) for k, n in sorted(rows.items())
                       if k[0] == device and k[1] <= ts < k[2]] for name, rows in expected.items()}
    session_key = "sensor-13"
    sessions = {name: [show(k, n) for k, n in sorted(expected[name].items()) if k[0] == session_key]
                for name in ("sessions2", "sessions10")}
    return {"input_sha256": manifest["input_sha256"], "published": len(src), "valid": len(valid),
            "rejected": sum(reasons.values()), "rejection_reasons": dict(reasons),
            "rejection_examples": [{"offset": i, "raw": validators[i]["raw"], "reason": validators[i]["reason"]} for i in (1, 3)],
            "groups": {name: len(rows) for name, rows in expected.items()}, "event_30": {"time": stamp(ts), "windows": examples},
            "session_comparison": {"key": session_key, "event_times": sorted(stamp(v[1]) for v in valid.values() if v[0] == session_key),
                                   **sessions},
            "dropped_by_watermark": sum(p["dropped_by_watermark"] for p in progress),
            "finalized_groups": len(append), "late_example": sample}
