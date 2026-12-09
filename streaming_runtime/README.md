# Running the individual streaming labs

Run from the root of this repository. Use Python 3.12, Java 17 or 21, and Docker Compose v2 with Docker running. Give Spark and Kafka several GB of free memory. Dependency installation and the first connector download need internet access. On Windows the commands below work in WSL2 with Docker Desktop integration. A native Linux run with Kafka 3.9.1, Java 21 and PySpark 4.0.1 produced the checked-in JSON results.

```bash
python3.12 -m venv .venv
source .venv/bin/activate
pip install -r streaming_runtime/requirements.txt
export SPARK_LOCAL_IP=127.0.0.1
export LAB_SPARK_JARS="$(python -m streaming_runtime.connector .lab-runs/connectors)"
docker compose -f lab2_kafka_cli/docker-compose.yml up -d --wait --wait-timeout 180
python -m streaming_runtime.run intro --run first
python -m streaming_runtime.run advanced --run first
python -m streaming_runtime.run quality --run first
python -m streaming_runtime.run ml --run first --data /path/to/creditcard.csv
```

The [ML report](../lab6_ml_streaming/README.md) gives the download command. The CSV and the original single-CSV ZIP both work. On Windows PowerShell, activate with `.\.venv\Scripts\Activate.ps1`, set `$env:SPARK_LOCAL_IP = "127.0.0.1"` and `$env:LAB_SPARK_JARS = python -m streaming_runtime.connector .lab-runs/connectors`. A broker already running elsewhere can be selected with `--broker host:port`.

Each default run creates a one-partition Kafka topic named `psl-<run>-<lab>`, publishes the input, consumes it and checks the results. Each distinct Spark query has its own checkpoint. The default trigger drains the Kafka backlog in microbatches and exits. Choose a fresh run name for a new experiment. Full output is in `.lab-runs/<run>/<lab>/`. The checked-in evidence contains small summaries only.

| Mode | Use |
| --- | --- |
| `--mode publish` | Create topics and publish input without starting the consumer. |
| `--mode consume` | Resume the bounded run on the same topics and checkpoints. |
| `--mode follow` | Keep consuming incoming records until Ctrl+C. Start with `publish`. |
| `--mode verify` | Compare outputs with the original input or an independent calculation. The quality lab reads its two Kafka output topics back and needs the broker running. |

To stop this lab's Docker services, run `docker compose -f lab2_kafka_cli/docker-compose.yml stop`. Coursework data and reports are attributed in each lab. Topics, checkpoints, and large raw prediction files are local run data.
