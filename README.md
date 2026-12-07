# Lab — Introduction to Spark Streaming

This lab is your **first hands-on introduction to Spark Structured Streaming**.

You will build a simple **Kafka → Spark Streaming pipeline** and apply basic transformations on streaming data.
The goal is to understand how Spark processes streams.


---

## Learning Objectives

By the end of this lab, you should be able to:

- Connect Spark Streaming to Kafka
- Read data continuously from a Kafka topic
- Understand what a streaming DataFrame is
- Apply simple transformations on streaming data
- Write streaming results to an output sink

---

## Concepts Covered

This lab focuses only on the following concepts:

- Kafka → Spark Streaming pipeline
- Spark Structured Streaming
- Streaming DataFrames
- Micro-batch execution model
- Basic transformations (`select`, `filter`)
- Writing streaming outputs


---

# Lab Overview

You will progressively build a streaming application that:

1. Reads events from a Kafka topic
2. Processes them using Spark Streaming
3. Writes the results continuously to an output sink

This lab builds directly on your previous Kafka labs.

---

## Requirements

Make sure you have:

- Docker
- Python 3.9+
- Kafka running via Docker
- Apache Spark available (local or Docker)

---

##  Lab Tasks

### 🔹 Task 1 — Start Kafka and Spark

- Start Kafka using Docker
- Start Spark
- Verify that both systems are running correctly

Goal: understand that **Kafka and Spark are two separate systems**.

---

### 🔹 Task 2 — Create a Spark Streaming Application

- Create a Spark session
- Configure Spark for streaming
- Prepare your application structure

Observe how Spark Streaming applications differ from batch applications.

---

### 🔹 Task 3 — Read Data from Kafka

- Connect Spark Streaming to a Kafka topic
- Read messages as a streaming DataFrame
- Inspect the schema of the streaming DataFrame

Key observation:
Kafka messages appear as rows with binary `key` and `value` columns.

---

### 🔹 Task 4 — Parse and Inspect the Stream

- Convert Kafka message values from bytes to strings
- Inspect incoming events
- Print the stream to the console

First insight:
Spark does not know or care where the data comes from once it is in a DataFrame.

---

### 🔹 Task 5 — Filter the Stream

- Apply one or more filter conditions
- Keep only events that match a criterion

Examples:
- Messages containing a specific keyword
- JSON events with a numeric field above a threshold

Key idea:
Transformations in Spark Streaming are the same as in batch Spark.

---

### 🔹 Task 6 — Write Streaming Results

- Write the processed stream to an output sink:
  - Console
  - Memory
  - File sink
- Observe continuous output over time

Notice how Spark processes data in **micro-batches**.

---

## Reflection Questions

### How is Spark Streaming different from a Kafka consumer?

A Kafka consumer is a client that pulls messages from Kafka and processes them one at a time. It manages offsets and consumer groups, but it does not provide a distributed processing engine, a query optimizer, or a high-level API for joins and aggregations.

Spark Structured Streaming reads Kafka as a continuously growing DataFrame and processes it as a series of micro-batches. The same DataFrame/SQL API as batch Spark applies (`select`, `filter`, `from_json`, etc.), and Spark distributes the work across the cluster and can use checkpoints to recover a query.

In short: Kafka is the transport and storage layer; Spark is the computation layer.

### What role does Kafka play in this pipeline?

Kafka is the durable, distributed event log between the producer and Spark. It receives the transaction JSON messages on the `transactions` topic, stores them in partitions for a configurable retention period, and tracks consumer offsets. It decouples the producer from Spark: Spark can start late, stop, or restart without losing events, and it can replay messages from an earlier offset.

### What role does Spark play?

Spark is the processing engine. It reads from the Kafka topic as a streaming DataFrame, converts the binary `value` into a string, applies transformations (filtering out empty messages here), and writes the result to a sink (the console in this lab). Spark schedules the micro-batches, parallelizes the work, and can persist query progress in a checkpoint so a failed query can resume.

### Why separate data storage (Kafka) from computation (Spark)?

- There is independent scaling as Kafka scales storage and ingestion while Spark scales compute resources.
- Events stay in Kafka even if Spark crashes, so processing can resume or be replayed.
- Multiple consumers (Spark, monitoring, archival jobs) can read the same topic without affecting the producer.
- A failed Spark job does not lose data; it can restart from its last committed offsets and checkpoint.
- Kafka is optimized for durable ordered logs, Spark for distributed data processing.

Separating them keeps the pipeline more resilient, scalable, and flexible than embedding storage and processing in a single application.

---

## Expected Outcome

After this lab, you should:

- Have a working Kafka → Spark Streaming pipeline
- Understand Spark Streaming at a high level
- Be comfortable reading and transforming streaming data
