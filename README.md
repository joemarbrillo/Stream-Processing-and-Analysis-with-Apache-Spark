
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

> Streaming Aggregations

Understanding aggregations in streaming applications:

- Types of streaming aggregations (typically operating on grouped data):
    - count
    - sum / avg
    - min / max
- Approximate functions are available which typically perform better, e.g. approx_count_distinct()

> Window Operations

Windowing scopes a streaming computation to slices of time:

- Tumbling windows: fixed, non-overlapping intervals (e.g. count events every 5 minutes)
- Sliding windows: overlapping windows where an event can belong to multiple windows
- Session windows: dynamically sized windows based on activity, closing after a gap or session timeout

![Window operations](images/window_operations.png)

> Sliding Window Example

Get the number of credit card authorizations for the last 60 seconds, every 30 seconds:

```python
from pyspark.sql.functions import window, count


authorizations = ...  # Schema: { timestamp: Timestamp, card_id: String, amount: Double }


windowed_auths = (
    authorizations
    .groupBy(
        window(
            timeColumn=authorizations.timestamp,   # the event-time column
            windowDuration="60 seconds",           # each window covers 60 seconds
            slideDuration="30 seconds"             # a new window starts every 30 seconds
        ),
        authorizations.card_id                     # additional grouping key
    )
    .agg(count("*").alias("transaction_count"))
)


# Start a streaming query to send the output to a sink
```

> Handling Late Arriving Data

Events can be delayed in arriving for many reasons - network partitions, device buffering, upstream retries. A delayed event may carry a timestamp for a window that has already been processed.

Watermarks define how long Spark waits for out-of-order events:

```python
windowed_auths = (
    authorizations
    .withWatermark("timestamp", "2 minutes")   # accept events up to 2 minutes late
    .groupBy(
        window(authorizations.timestamp, "60 seconds", "30 seconds"),
        authorizations.card_id
    )
    .agg(count("*").alias("transaction_count"))
)
```

- Events arriving within the watermark threshold are incorporated into their (late) windows
- Events arriving beyond the threshold may be dropped
- Crucially, the watermark lets Spark finalize and drop old window state, preventing unbounded state growth
- A watermark is required to use append output mode with aggregations, since it defines when a window's result is final

> Streaming Joins

Understanding join types and limitations in streaming applications:

- A streaming DataFrame can be joined with:
    - Another streaming DataFrame (stream-stream join)
    - A static DataFrame (stream-static join), including a normal DataFrame or the results of a complete output mode streaming operation
- All join types are supported except full outer and cross joins (support varies by combination)
    - Challenges and limitations:
    - Stream-stream joins require maintaining state, increasing memory usage
    - Events from both streams must arrive within a defined interval to match
    - Late arriving data can present challenges - watermarks on both sides bound the join state

```python
# Stream-static join: enrich a stream with reference data (no special handling)
enriched = orders_stream.join(customers_static_df, "customer_id")


# Stream-stream join: watermark both sides and bound the match interval
joined = (
    orders_stream.withWatermark("order_time", "10 minutes")
    .join(
        payments_stream.withWatermark("payment_time", "10 minutes"),
        expr("""
            orders.order_id = payments.order_id AND
            payment_time BETWEEN order_time AND order_time + INTERVAL 10 MINUTES
        """)
    )
)
```

## Real-Time Mode in Structured Streaming

> What Real-Time Mode Is

Spark Structured Streaming's default execution model is micro-batch: the engine slices the input into small batches on a fixed cadence (typically every few seconds) and runs each batch as an ordinary Spark job. End-to-end latency is bounded below by the trigger interval plus the batch's own runtime - usually 5-30 seconds.

Real-Time Mode replaces that with a long-running continuous query. Records flow through the operator graph as soon as they arrive - no batch boundary, no inter-batch latency. Target end-to-end latency is sub-second. The only code change is the trigger:

`The realTime interval is misleading`

In .trigger(realTime="5 minutes"), the "5 minutes" is the checkpoint interval - how often Spark commits offset progress. It is not the processing latency, which targets sub-second. PySpark requires the interval to be specified; Scala can call RealTimeTrigger.apply() with no argument.

![Supported Sources and Sinks](images/supported_sources_sinks.png)
![Output Mode](images/output_mode.png)

Completion Certificate: [`Stream Processing and Analysis with Apache Spark`](Certificate%20for%20Stream%20Processing%20and%20Analysis%20with%20Apache%20Spark.pdf)