# Spark Streaming

This application reads the assigned transaction CSV, publishes one JSON message per row to Kafka and reads the topic with Spark Structured Streaming. The raw-stream query prints the Kafka schema and a few decoded messages per batch. A second query parses the four fields, keeps amounts strictly above 300 and appends the matching records, partition and offset to JSON files.

[Original lab and data](https://github.com/nourbenali/Spark-Streaming/tree/ffb061141d5165269441b65cc45e1358cbcde85d) · [Application](app.py) · [Measured results](evidence/results.json)

## Run and inspect

After the [shared setup](../streaming_runtime/README.md), run `python -m streaming_runtime.run intro --run spark1`. The console shows binary key and value fields in the incoming schema and text after decoding. Open `.lab-runs/spark1/intro/selected/` for the file sink or [recorded query progress](evidence/above_threshold.json) to see batch sizes.

The input contained 200 transactions. Spark read four batches of 50. The filter wrote 89 transactions. Transaction 2, amount 337.10, appeared at offset 1. Transaction 1, amount 171.07, fell below the threshold. The verifier compared every returned row with the original CSV.

## Reflection

Kafka stores events in partition order and makes them available by offset. A plain Kafka consumer decides in application code how to parse, filter and write each event. Here Spark reads Kafka as a streaming DataFrame, parses a typed schema, evaluates the filter in microbatches and manages query progress in a checkpoint. Keeping the broker separate lets the raw-console query and the filter replay the same messages independently. A change to the threshold needs a new query checkpoint and output location for a full replay.
