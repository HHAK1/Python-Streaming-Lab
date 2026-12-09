# Data Streaming coursework · Harutyun Hakobyan

PSL M2 Artificial Intelligence and Society · individual lab submissions for Nour Ben Ali.

| Required lab | Submission | Recorded check |
| --- | --- | --- |
| Python Streaming Lab | [Producer and consumer](#lab-1-python-streaming-lab--producer--consumer-using-csv) · [run the pipeline](pipeline.py) | 200 transactions, 11 users, total 52,761.57 |
| Kafka Streaming | [CSV and JSON producers, consumers and report](lab3_kafka_streaming/README.md) | [Real-broker output and restart checks](lab3_kafka_streaming/REPORT.md) |
| Spark Streaming | [Application and reflections](lab4_spark_streaming/README.md) | 89 of 200 transactions passed the filter |
| Advanced Spark Structured Streaming | [Window experiments and late-arrival analysis](lab5_advanced_spark/README.md) | 140 valid sensor events and 860 rejections explained |
| Machine Learning in Streaming | [Fraud inference, anomaly flags and drift monitoring](lab6_ml_streaming/README.md) | 56,962 held-out transactions evaluated |

| Extra-credit lab | Submission | Recorded check |
| --- | --- | --- |
| Hands on Kafka | [CLI experiments and answers](lab2_kafka_cli/REPORT.md) | [Docker execution evidence](KAFKA_VERIFICATION.md) |
| Streaming Data Quality with Kafka | [Consumer, routing rules and evidence](extra_kafka_data_quality/README.md) | 34 valid flights, 22 quarantined, all 56 source offsets accounted for |

The course titles above are the grading order. The folder numbers follow the order the work was added to the repository. The extra-credit Kafka CLI lab is in folder 2.

[Set up Kafka and Spark and reproduce the new labs](streaming_runtime/README.md). Each report links to its original assignment and measured output. AI assistance was used to develop and document the solutions. The committed results come from running the code on the assigned data.

---

# Lab 1: Python Streaming Lab — Producer & Consumer Using CSV

In this lab, you will build a **simple streaming system** using only Python standard libraries.

Instead of processing data all at once, you will process events **one by one as they arrive**, simulating a real-time data stream.

---

## What Are We Building?

We are building a **producer–consumer pipeline**:

- A **Producer** reads data from a CSV file and emits events gradually
- A **Consumer** receives events and processes them immediately
- A **Queue** is used to pass events safely between components
- **Threads** allow the producer and consumer to run at the same time

---

## Project Structure


- producer.py → Reads CSV rows and streams them into a queue
- consumer.py → Reads and processes events
- pipeline.py → Runs producer + consumer simultaneously
- transactions.csv →  CSV file

---

##  Why Do We Use Threads?

In a streaming system:
- Data is produced and consumed **simultaneously**
- The producer should not wait for the consumer (and vice versa)

Threads allow both components to run **in parallel**, making the system behave like a real streaming pipeline.

---

## Why Do We Use a Queue?

The queue is the **communication channel** between the producer and the consumer.

It:
- Transfers events safely between threads
- Blocks the consumer when no data is available
- Ensures events are processed in order

---

## How the Pipeline Works

1. `pipeline.py` creates a shared queue  
2. The producer reads one row from the CSV and sends it to the queue  
3. The consumer waits for events and processes them immediately  
4. This continues until all CSV rows are consumed  

---

## How to Run the Lab

Run the full pipeline:

```bash
python pipeline.py
```

You should see events being produced and consumed in real time.

---

## What You Will Learn

- How streaming differs from batch processing

- The producer–consumer pattern

- How concurrency works using threads

- How events can be processed in real time

-> This lab prepares you for more advanced streaming tools later in the course.
