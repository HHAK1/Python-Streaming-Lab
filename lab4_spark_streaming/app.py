"""Introductory Kafka-to-Spark microbatch filtering."""
import csv
import hashlib
import json
from pyspark.sql import functions as F
from streaming_runtime.core import ROOT, check, files, json_rows, kafka_stream, load, run_queries, spark_session

DATA = ROOT / "transactions.csv"


def transactions():
    with DATA.open(encoding="utf-8", newline="") as src:
        for row in csv.DictReader(src):
            yield {"transaction_id":int(row["transaction_id"]), "user_id":int(row["user_id"]),
                   "amount":float(row["amount"]), "timestamp":row["timestamp"]}


def input_records(args):
    return (json.dumps(row).encode() for row in transactions()), {"csv_sha256":hashlib.sha256(DATA.read_bytes()).hexdigest()}


def consume(args):
    spark = spark_session("Individual lab: Spark Streaming")
    try:
        stream = kafka_stream(spark, args, 50)
        stream.printSchema()
        decoded = stream.select("partition", "offset", F.col("value").cast("string").alias("raw"))
        schema = "transaction_id INT, user_id INT, amount DOUBLE, timestamp STRING"
        events = decoded.select("partition","offset",F.from_json("raw",schema).alias("t")).select("partition","offset","t.*")
        console = decoded.writeStream.format("console").option("numRows",3).option("truncate",False)
        run_queries(args, [("inspect_raw",console),("above_threshold",files(events.where("amount > 300"),args.folder/"selected"))])
    finally:
        spark.stop()


def verify(args, manifest):
    source = list(transactions())
    expected = {r["transaction_id"]:r for r in source if r["amount"] > 300}
    actual = sorted(json_rows(args.folder / "selected"), key=lambda r:r["offset"])
    check(len(actual) == len(expected) and {r["transaction_id"] for r in actual} == set(expected)
          and all(expected[r["transaction_id"]] == {k:r[k] for k in source[0]} for r in actual), "Filtered output differs from CSV.")
    check(len(source) == manifest["published"] and len({r["offset"] for r in actual}) == len(actual), "Input or offset mismatch.")
    batches = [p["numInputRows"] for p in load(args.folder/"progress/above_threshold.json") if p["numInputRows"]]
    return {"published":len(source),"filter":"amount > 300","retained":len(actual),"positive_input_microbatches":batches,
            "sample":actual[:3],"csv_sha256":manifest["csv_sha256"]}
