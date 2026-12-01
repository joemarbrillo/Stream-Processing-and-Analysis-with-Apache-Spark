# Stream Processing and Analysis with Apache Spark

## Introduction to Stream Processing

> What Is a Data Stream

A stream is an unbounded data set:

- It has no theoretical beginning nor end - new records keep arriving for as long as the producing systems run
- In contrast, a batch is of known, finite size at the time of processing
- Streams can be messages from a messaging system such as Kafka; or
- Streams can be anything event driven, such as files being processed as they arrive in cloud storage

> From DStreams to Structured Streaming

Spark's streaming support has evolved through three generations:

- Spark Streaming (2013) was introduced as an extension to core Spark
    - Built on the RDD API
    - Used the DStream (Discretized Streams) model: the stream as a sequence of time-windowed RDDs
    - Processed data in small time-based batches
- Structured Streaming (2016) replaced DStreams
    - Built on the DataFrame and Dataset APIs
    - Introduced event-time processing
    - Simplified API with SQL-like operations
    - Better handling of late and out-of-order data
- Spark 4 (current) continues to build on Structured Streaming
    - transformWithState: a new arbitrary stateful processing API
    - The state store data source, for querying streaming state directly when debugging
    - On Databricks, Real-Time Mode: a continuous execution mode targeting sub-second latency (section 4)

> Micro-Batch Execution

Micro-batching is the basis for stream processing in a distributed environment:

- Micro-batching processes a stream as a series of small batches
- Data is collected into time-based chunks
- Each chunk is processed as a mini batch job using the same engine that runs batch workloads
- Typical batch intervals range from around 100 milliseconds to a few seconds
- The same fault tolerance, optimization, and scaling machinery as batch Spark applies to every micro-batch

> Streaming in the Real World
Where stream processing earns its keep:

💡 Streaming use cases
- Fraud detection
- Live dashboards
- Anomaly detection
- Clickstream analysis
- Sensor and IoT monitoring
- Continuous data ingestion and transformation
🔌 Common sources and destinations
- Apache Kafka
- Amazon Kinesis
- Azure Event Hubs
- Cloud storage file arrivals
- Alerts and notifications (destination)
- Lakehouse tables - Delta Lake, Apache Iceberg (destination)

## Your First Streaming Query

```python
rate_df = (
    spark.readStream
    .format("rate")
    .option("rowsPerSecond", 5)
    .load()
)

print(f"isStreaming: {rate_df.isStreaming}")
rate_df.printSchema()
```

> Transform the Stream

```python
from pyspark.sql.functions import col, when

labeled_df = rate_df.withColumn(
    "parity", when(col("value") % 2 == 0, "even").otherwise("odd")
)

display(labeled_df, checkpointLocation = "/tmp/rate_path/offsets")
for query in spark.streams.active:
    query.stop()
```

## Spark Structured Streaming

> Streaming Sources and Sinks

Where your streaming data comes from - the built-in sources:

| Source	| Description |
| --- | --- |
| File	| Reads files from a directory as they appear |
| Kafka	| Reads data from Apache Kafka topics |
| Delta	| Reads a UC table as a stream of changes |
| Socket	| Reads data from a socket connection (for testing) |
| Rate	| Testing source that generates data at a fixed rate |

And where it goes - the built-in sinks:

| | |
| --- | --- |
| Sink	| Description |
| File	| Stores the output to a directory |
| Kafka	| Writes output to Kafka topics |
| Delta	| Writes output to UC tables (the standard sink on Databricks) |
| Foreach / ForeachBatch	| Runs arbitrary computation on the output records |
| Console / Memory	| Used for testing and debugging |

## DataStreamReader and DataStreamWriter

Two interfaces bracket every streaming pipeline:

- DataStreamReader: creates streaming DataFrames - accessed through spark.readStream
- DataStreamWriter: writes streaming results - accessed through DataFrame.writeStream

```python
# Create a streaming DataFrame from JSON files in a directory
stream_df = (
    spark.readStream
    .format("json")
    .schema(order_schema)              # file sources require an explicit schema
    .option("maxFilesPerTrigger", 1)   # throttle: one file per micro-batch
    .load("/Volumes/catalog/schema/volume/orders")
)


# Write streaming results to a UC table
query = (
    stream_df.writeStream
    .format("delta")
    .outputMode("append")
    .option("checkpointLocation", checkpoint_path)
    .toTable("orders_bronze")
)
```

> Streaming Transformations and Queries

Between the reader and the writer sits ordinary DataFrame code:

```python
# Transformations: identical to batch DataFrame code, still lazy
from pyspark.sql.functions import col


large_orders_df = (
    stream_df
    .filter(col("quantity") >= 24)
    .withColumn("is_bulk", col("quantity") >= 48)
)
```

> The streaming query: starts execution and runs until stopped
```python
query = (
    large_orders_df.writeStream
    .outputMode("append")
    .format("delta")
    .queryName("large_orders")
    .trigger(processingTime="1 second")
    .option("checkpointLocation", checkpoint_path)
    .toTable("large_orders")
)
```

> Manage the query lifecycle
```python
query.stop()               # stop on request
query.awaitTermination()   # block until the query terminates
```

> Triggers

Triggers control when Structured Streaming processes data:

- Default trigger (as soon as possible)
    - Processes data as soon as the previous micro-batch completes
- Fixed interval trigger (processingTime)
    - Processes data at specified time intervals
    - Useful for controlling resource usage
- Available now trigger (availableNow)
    - Processes all available data (in multiple batches if throttled), then stops
    - Will not wait for new data to arrive afterwards - ideal for incremental batch jobs and for classroom demos

```python
# Default when no trigger is specified
df.writeStream.start()


# Process batches at fixed intervals
df.writeStream.trigger(processingTime="2 minutes").start()


# One-time processing of available data, then stop
df.writeStream.trigger(availableNow=True).start()
```

> Output Modes

Output modes define how Structured Streaming writes results to sinks:

- append (default)
    - Only adds new records to the sink
    - Best for simple (or stateless) queries without aggregations
- update (ideal for dashboards and real-time metrics)
    - Modifies existing records and adds new ones
    - Only outputs records that changed since the last trigger
- complete (ideal for running totals or leaderboards)
    - Writes the entire result table to the sink each time
    - Required for some aggregations

> Checkpointing and Fault Tolerance

The checkpoint location is the durable memory of a streaming query:

- Records which input has been processed (source offsets) and any operator state
- Enables recovery: restart the query with the same checkpoint and it resumes exactly where it left off
- Enables exactly-once end-to-end guarantees when combined with replayable sources (files, Kafka, Delta) and idempotent sinks (Delta)
- One checkpoint location per query - never share one between queries

```python
query = (
    df.writeStream
    .option("checkpointLocation", "/Volumes/catalog/schema/checkpoints/orders_bronze")
    .toTable("orders_bronze")
)
```

> Monitoring Streaming Queries
Understanding your streaming application's health:

- Spark UI: the Structured Streaming tab shows active queries with per-batch progress details
- External monitoring tools: Datadog, Grafana, Prometheus, and similar can track processing rates, latency, memory usage, and garbage collection
- Inspection from code:

```python
# Check if a DataFrame is streaming
df.isStreaming            # returns True or False


# Get the unique identifier for a query
query.id


# Get the current state of a query
query.status


# Inspect the most recent progress report (rates, durations, offsets)
query.lastProgress


# List all active queries on the session
spark.streams.active
```

## Stream Aggregations, Windows and Watermarks

> Stateful vs Stateless Operations

Understanding how streaming operations handle data over time:

- Stateless operations
    - Process each record independently
    - No memory of previous records
    - Examples: select, filter, withColumn
- Stateful operations
    - Maintain information across micro-batches
    - Require a checkpoint location
    - Examples: groupBy, join, dropDuplicates, and window operations (covered below)

> Maintaining State

Managing state in distributed streaming applications:

- Challenges in distributed state
    - Data is distributed across worker nodes
    - State must be fault tolerant to survive node failures
    - Memory is limited relative to potentially large state
    - Consistency must hold across failures and restarts
- RocksDB as the state store
    - Built-in state store backend for Spark Structured Streaming
    - Persists state off-heap with high performance
    - Features: efficient storage and retrieval, automatic compaction, support for large state sizes

