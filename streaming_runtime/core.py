"""Common transport, checkpoints and evidence for the individual course exercises."""
import json
import os
from collections import deque
from pathlib import Path
from kafka import KafkaAdminClient, KafkaProducer
from kafka.admin import NewTopic

ROOT = Path(__file__).resolve().parents[1]


def save(path, data):
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(path.suffix + ".tmp")
    tmp.write_text(json.dumps(data, ensure_ascii=False, allow_nan=False, indent=2) + "\n", encoding="utf-8")
    tmp.replace(path)


def load(path):
    return json.loads(path.read_text(encoding="utf-8"))


def check(condition, message):
    if not condition:
        raise ValueError(message)


def original_lines(path):
    with path.open("rb") as f:
        for line in f:
            yield line.rstrip(b"\r\n")


def create_topics(broker, names):
    admin = KafkaAdminClient(bootstrap_servers=broker)
    try:
        admin.create_topics([NewTopic(name, num_partitions=1, replication_factor=1) for name in names])
    finally:
        admin.close()


def publish(broker, topic, records):
    producer = KafkaProducer(bootstrap_servers=broker, acks="all", retries=3,
                             max_in_flight_requests_per_connection=1, linger_ms=5, batch_size=65536)
    pending = deque()
    count = 0
    try:
        for record in records:
            pending.append(producer.send(topic, value=record))
            count += 1
            if len(pending) >= 1024:
                pending.popleft().get(timeout=60)
        producer.flush(timeout=60)
        for future in pending:
            future.get(timeout=60)
    finally:
        producer.close(timeout=15)
    return count


def spark_session(name):
    from pyspark.sql import SparkSession
    builder = (SparkSession.builder.appName(name).master(os.environ.get("LAB_SPARK_MASTER", "local[2]"))
               .config("spark.sql.session.timeZone", "UTC").config("spark.sql.shuffle.partitions", "2")
               .config("spark.ui.enabled", "false").config("spark.ui.showConsoleProgress", "false"))
    if os.environ.get("LAB_SPARK_JARS"):
        builder = builder.config("spark.jars", os.environ["LAB_SPARK_JARS"])
    else:
        builder = builder.config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.13:4.0.1")
    session = builder.getOrCreate()
    session.sparkContext.setLogLevel("WARN")
    return session


def kafka_stream(spark, args, max_offsets):
    return (spark.readStream.format("kafka").option("kafka.bootstrap.servers", args.broker)
            .option("subscribe", args.topic).option("startingOffsets", "earliest")
            .option("maxOffsetsPerTrigger", max_offsets).option("failOnDataLoss", "true").load())


def files(frame, path):
    return frame.writeStream.format("json").outputMode("append").option("path", str(path))


def snapshots(frame, path, mode):
    def write_batch(batch, batch_id):
        batch.write.mode("overwrite").json(str(path / f"batch-{batch_id:08d}"))
    return frame.writeStream.outputMode(mode).foreachBatch(write_batch)


def run_queries(args, named_writers):
    active = []
    try:
        for name, writer in named_writers:
            writer = writer.option("checkpointLocation", str(args.folder / "checkpoints" / name)).queryName(name)
            if args.mode == "follow":
                active.append(writer.trigger(processingTime="5 seconds").start())
                continue
            query = writer.trigger(availableNow=True).start()
            active.append(query)
            query.awaitTermination()
            rows = []
            for p in query.recentProgress:
                item = json.loads(p.json)
                rows.append({k: item.get(k) for k in ("batchId","numInputRows","eventTime")}
                            | {"dropped_by_watermark": sum(x.get("numRowsDroppedByWatermark", 0)
                                                         for x in item.get("stateOperators", []))})
            if rows:
                history = args.folder / "progress" / f"{name}.json"
                prior = load(history) if history.exists() else []
                combined = {row["batchId"]: row for row in prior + rows}
                save(history, [combined[k] for k in sorted(combined)])
        if args.mode == "follow":
            from pyspark.sql import SparkSession
            SparkSession.getActiveSession().streams.awaitAnyTermination()
    finally:
        for q in active:
            if q.isActive:
                q.stop()


def json_rows(folder):
    for path in sorted(folder.rglob("part-*.json")):
        with path.open(encoding="utf-8") as f:
            yield from (json.loads(line) for line in f if line.strip())
