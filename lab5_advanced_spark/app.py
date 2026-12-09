"""Event-time window experiments using the original sensor stream."""
import hashlib
from pyspark.sql import functions as F
from streaming_runtime.core import ROOT, files, kafka_stream, original_lines, run_queries, snapshots, spark_session

DATA = ROOT / "lab5_advanced_spark/data/events_dirty.json"


def input_records(args):
    return original_lines(DATA), {"input_sha256": hashlib.sha256(DATA.read_bytes()).hexdigest()}


def validate(stream):
    schema = "device_id STRING, country STRING, temperature STRING, event_time STRING, _corrupt STRING"
    parsed = (stream.select("offset", F.col("value").cast("string").alias("raw"))
              .withColumn("record", F.from_json("raw", schema, {"columnNameOfCorruptRecord": "_corrupt"}))
              .select("offset", "raw", "record.*"))
    country = F.lower(F.trim("country"))
    country_code = (F.when(country.isin("fr", "france"), "FR").when(country.isin("usa", "united states"), "US"))
    rows = (parsed.withColumn("country_code", country_code)
            .withColumn("temp", F.col("temperature").try_cast("double"))
            .withColumn("event_ts", F.try_to_timestamp("event_time")))
    reason = (F.when(F.col("_corrupt").isNotNull(), "malformed_json")
              .when(F.col("device_id").isNull() | ~F.col("device_id").rlike("^sensor-[0-9]+$"), "invalid_device")
              .when(F.col("event_ts").isNull(), "invalid_time")
              .when(F.col("temp").isNull() | F.isnan("temp") | ~F.col("temp").between(-80, 80), "invalid_temperature")
              .when(F.col("country_code").isNull(), "unrecognized_country"))
    return (rows.withColumn("reason", reason)
            .withColumn("quality", F.when(F.col("reason").isNull(), "valid").otherwise("rejected"))
            .select("offset", "raw", "quality", "reason", "device_id", "country_code", "temp", "event_ts"))


def windows(rows, name):
    valid = rows.where("quality = 'valid'").withWatermark("event_ts", "10 minutes")
    if name == "sliding":
        span = F.window("event_ts", "5 minutes", "1 minute")
    elif name.startswith("sessions"):
        span = F.session_window("event_ts", "2 minutes" if name == "sessions2" else "10 minutes")
    else:
        span = F.window("event_ts", "5 minutes")
    return (valid.groupBy("device_id", span.alias("span")).count()
            .select("device_id", F.unix_micros("span.start").alias("start_us"),
                    F.unix_micros("span.end").alias("end_us"), "count"))


def consume(args):
    spark = spark_session("Individual lab: event time, state and data quality")
    try:
        # Keep the first four comparisons on exactly the same set of events.
        rows = validate(kafka_stream(spark, args, 1000))
        writers = [("validation", files(rows, args.folder / "validation").partitionBy("quality"))]
        for name, mode in (("tumbling", "update"), ("sliding", "complete"),
                           ("sessions2", "complete"), ("sessions10", "complete")):
            writers.append((name, snapshots(windows(rows, name), args.folder / name, mode)))
        # Smaller input batches allow the watermark to move between arrivals.
        chronological_arrivals = validate(kafka_stream(spark, args, 100))
        writers.append(("tumbling_append", files(windows(chronological_arrivals, "tumbling"), args.folder / "tumbling_append")))
        run_queries(args, writers)
    finally:
        spark.stop()


def verify(args, manifest):
    from .reference import verify_experiments
    return verify_experiments(args, manifest, DATA)
