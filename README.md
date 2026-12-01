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

