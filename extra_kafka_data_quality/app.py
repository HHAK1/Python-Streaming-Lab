"""Route each flight event and record the source offset for an auditable replay."""
import base64
import hashlib
import json
import time
from collections import Counter
from kafka import KafkaConsumer, KafkaProducer, TopicPartition
from kafka.structs import OffsetAndMetadata
from streaming_runtime.core import ROOT, check, original_lines

DATA = ROOT / "extra_kafka_data_quality/data/flights_summary.json"
COUNTRIES = ("ORIGIN_COUNTRY_NAME", "DEST_COUNTRY_NAME")


def reject_constant(token):
    raise ValueError(f"Invalid JSON constant {token}")


def route(payload, offset):
    def invalid(reason, raw):
        return "invalid", {"source_offset": offset, "reason": reason, "raw": raw}

    if payload is None:
        return invalid("null_payload", None)
    try:
        raw = payload.decode("utf-8")
    except UnicodeDecodeError:
        return invalid("invalid_utf8_base64", base64.b64encode(payload).decode("ascii"))
    try:
        row = json.loads(raw, parse_constant=reject_constant)
    except (ValueError, RecursionError):
        return invalid("malformed_json", raw)
    if not isinstance(row, dict):
        return invalid("not_an_object", raw)
    if any(not isinstance(row.get(k), str) or not row[k].strip() for k in COUNTRIES):
        return invalid("invalid_country", raw)
    if type(row.get("count")) is not int:
        return invalid("invalid_count_type", raw)
    if row["count"] < 0:
        return invalid("negative_count", raw)
    return "valid", {"source_offset": offset, **{k: row[k].strip() for k in COUNTRIES}, "count": row["count"]}


def input_records(args):
    return original_lines(DATA), {"input_sha256": hashlib.sha256(DATA.read_bytes()).hexdigest()}


def messages(consumer, partition, end):
    last_message = time.monotonic()
    while end is None or consumer.position(partition) < end:
        batches = consumer.poll(timeout_ms=1000)
        for record in batches.get(partition, []):
            if end is not None and record.offset >= end:
                return
            last_message = time.monotonic()
            yield record
        if end is not None and time.monotonic() - last_message > 40:
            raise TimeoutError(f"Timed out reading {partition} through offset {end}")


def consume(args):
    consumer = KafkaConsumer(bootstrap_servers=args.broker, group_id=args.topic + "-router",
                             enable_auto_commit=False, auto_offset_reset="earliest")
    producer = KafkaProducer(bootstrap_servers=args.broker, acks="all")
    tp = TopicPartition(args.topic, 0)
    try:
        consumer.assign([tp])
        consumer.seek(tp, consumer.committed(tp) or 0)
        end = None if args.mode == "follow" else consumer.end_offsets([tp])[tp]
        for record in messages(consumer, tp, end):
            kind, row = route(record.value, record.offset)
            producer.send(args.topic + "-" + kind, key=str(record.offset).encode(),
                          value=json.dumps(row).encode()).get(timeout=30)
            consumer.commit({tp: OffsetAndMetadata(record.offset + 1, "", -1)})
    finally:
        producer.close(timeout=15)
        consumer.close()


def read_output(args, kind):
    consumer = KafkaConsumer(bootstrap_servers=args.broker, group_id=None, enable_auto_commit=False)
    tp = TopicPartition(args.topic + "-" + kind, 0)
    try:
        consumer.assign([tp])
        consumer.seek(tp, consumer.beginning_offsets([tp])[tp])
        return [json.loads(r.value) for r in messages(consumer, tp, consumer.end_offsets([tp])[tp])]
    finally:
        consumer.close()


def verify(args, manifest):
    original = list(original_lines(DATA))
    valid, invalid = [read_output(args, kind) for kind in ("valid", "invalid")]
    all_offsets = sorted(r["source_offset"] for r in valid + invalid)
    check(all_offsets == list(range(len(original))) and len(original) == manifest["published"],
          "Source offsets were lost or duplicated")
    for row in valid:
        src = json.loads(original[row["source_offset"]])
        check(all(row[k] == src[k].strip() and row[k] for k in COUNTRIES)
              and type(src["count"]) is int and row["count"] == src["count"] >= 0, "Invalid clean event")
    for row in invalid:
        check(row["raw"].encode() == original[row["source_offset"]], "Quarantine payload changed")
    by_offset = {r["source_offset"]: r for r in valid + invalid}
    check(by_offset[0]["count"] == 15 and by_offset[16]["count"] == 0
          and by_offset[1]["reason"] == "invalid_count_type" and by_offset[4]["reason"] == "negative_count"
          and by_offset[8]["reason"] == "malformed_json", "Reference cases failed")
    return {"input_sha256": manifest["input_sha256"], "published": len(original), "valid": len(valid),
            "rejected": len(invalid), "distinct_source_offsets": len(set(all_offsets)),
            "rejection_reasons": dict(Counter(r["reason"] for r in invalid)),
            "samples": [by_offset[i] for i in (0, 1, 4, 8, 16)]}
