# Advanced Spark Structured Streaming

The original 1,000 sensor messages arrive in file order on one Kafka partition. Spark parses an explicit schema, treats the source timestamps as UTC for this experiment, and counts by device and event time. The validation sink keeps each original payload, offset and rejection reason. The window queries use valid events only.

[Original assignment and input](https://github.com/nourbenali/Advanced-Spark-Structured-Streaming/tree/f678a481ccc5c3b01d0ca94d762d704630891f51) · [Spark application](app.py) · [Independent check](reference.py) · [Output samples](evidence/results.json) · [Watermark progress](evidence/tumbling_append.json)

## Validation

Of 1,000 messages, 140 passed and 860 were quarantined. Each rejection receives the first applicable reason. Temperature was missing, nonnumeric or outside the chosen −80 to +80 range in 303 cases. Another 214 failed the device rule, 193 were malformed JSON and 150 had an unrecognized country. France/FR and USA/United States are normalized. Unrecognized spellings stay in quarantine. At offset 1 the temperature was −999. Offset 3 contained only `THIS_IS_NOT_JSON`. Later valid messages continued through the stream. The verifier compares every raw payload and offset with the unmodified source.

## Comparing the windows

The first comparison reads all 1,000 arrivals in one microbatch so every window type sees the same 140 valid events before event time advances. All use a ten-minute watermark. Each distinct query has its own output and checkpoint.

| Window | Configuration and output | Observed groups | Use |
| --- | --- | ---: | --- |
| Tumbling | 5 minutes, update mode | 135 | Regular per-device reports |
| Sliding | 5 minutes long, 1-minute slide, complete mode | 678 | Rolling activity recalculated each minute |
| Session | 2-minute inactivity gap, complete mode | 136 | Short bursts of device activity |
| Session | 10-minute inactivity gap, complete mode | 114 | Longer episodes spanning short breaks |

**Boundary and overlap.** Sensor-25's event at 13:20:07.063302 falls in the tumbling interval [13:20, 13:25). An event at precisely 13:25 starts the next interval. For the sliding query we predicted five half-open intervals: 13:16–13:21, 13:17–13:22, 13:18–13:23, 13:19–13:24 and 13:20–13:25. Spark returned one event for that device in each. Summing those five would count the original observation five times.

**Sessions.** Sensor-13 produced seven separate sessions at a two-minute gap and four at ten minutes. Its first three readings at 11:29, 11:37 and 11:43 became a single session ending at 11:53:07.065929. The readings at 11:58:07.064660 and 12:08:07.069006 stayed in separate sessions: their gap exceeds ten minutes by about four milliseconds. All event times and session boundaries are in the output samples.

**Late event.** A separate append-mode query replays the original order in batches of 100. At offset 202, sensor-39 reported 12:04:07.064591. Its 12:00–12:05 window had closed because the watermark was already 13:12:07.063. The all-at-once comparison counted it once. In the ten-batch replay its window was absent. Spark reported 91 rows dropped by watermark and emitted 28 finalized groups. Event time chooses a window. The watermark determines when Spark may close it. At the end of a finite replay, the most recent windows can still be open.

**When output appears.** Update mode emits changed tumbling counts per trigger. Complete mode writes the full aggregate table each trigger, which lets us compare sliding and session membership. Each snapshot is keyed by batch ID. Append writes only finalized tumbling windows. No wall-clock waiting or fabricated late message was needed.

## Reproduce

After the [shared setup](../streaming_runtime/README.md), run `python -m streaming_runtime.run advanced --run sensors1`. The output under `.lab-runs/sensors1/advanced/` includes validation partitions, aggregate snapshots and per-query progress. The verifier recomputes all four sets of windows from the raw file in Python and checks every window key and count against Spark.
