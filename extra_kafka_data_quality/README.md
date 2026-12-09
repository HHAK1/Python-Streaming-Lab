# Extra credit · Streaming Data Quality with Kafka

The consumer reads the original 56 flight records from Kafka, validates each independently and publishes it to a valid or invalid topic. Its Kafka output key is the source offset. This demonstration has one source partition. The original course producer is an empty file at the revision used here. It is included unchanged. The separate replay utility publishes the original input lines, including malformed JSON.

[Original assignment](https://github.com/nourbenali/Streaming-Data-Quality-with-Kafka/tree/b49fb004d3526fe541b81659a0f0d2377d1166b1) · [Consumer](app.py) · [Input](data/flights_summary.json) · [Measured routing results](evidence/results.json)

## Rules and examples

Origin and destination must be nonempty strings. A count must be a nonnegative JSON integer. A string such as `"1"` is quarantined. Zero is valid. Extra fields are accepted. Invalid JSON, non-object JSON, null payloads and invalid UTF-8 also have explicit rejection reasons. The invalid topic retains the original payload (base64 for undecodable bytes) and its source offset.

| Original offset | Input detail | Destination |
| ---: | --- | --- |
| 0 | Romania → United States, count 15 | Valid |
| 1 | Count supplied as the string `"1"` | Invalid, wrong type |
| 4 | Count −15 | Invalid, negative count |
| 8 | `THIS_IS_NOT_JSON` | Invalid, malformed JSON |
| 16 | Count zero | Valid |

The two output topics contained 34 valid and 22 invalid records. Wrong count type accounted for 12, invalid countries for 4, negative counts for 3 and malformed JSON for 3. Reading both topics back accounted for all 56 original offsets exactly once. A clean restart resumed from the last committed offset. Delivery is at least once: a crash between the output acknowledgement and the input offset commit can replay the last record.

## Run and verify

After the [shared setup](../streaming_runtime/README.md), run:

```bash
python -m unittest extra_kafka_data_quality.test_consumer
python -m streaming_runtime.run quality --run flights1
python -m streaming_runtime.run quality --run flights1 --mode consume
python -m streaming_runtime.run quality --run flights1 --mode verify
```

Outputs are `psl-flights1-quality-valid` and `psl-flights1-quality-invalid`.
