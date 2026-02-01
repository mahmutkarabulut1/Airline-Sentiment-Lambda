# Real-Time Airline Sentiment Analysis Project

## 1. Project Overview
This project implements a complete Big Data pipeline based on the Lambda Architecture. It is designed to ingest, process, and analyze Twitter data regarding US Airlines in both real-time (Speed Layer) and batch (Batch Layer) modes. The system utilizes a fully containerized environment orchestrated by Docker Compose.

The primary goal is to demonstrate a robust data engineering workflow that handles high-throughput data ingestion via Apache Kafka, performs stateful stream processing with Apache Flink, executes historical analysis with Apache Spark, and provides a unified query interface using Apache Hive.

## 2. System Architecture
The pipeline consists of five distinct layers:

### 2.1. Ingestion Layer
* **Technology:** Apache Kafka, Python
* **Description:** A custom Python producer reads raw historical data from a CSV dataset and simulates a real-time event stream. Records are serialized into JSON format and pushed to a Kafka topic named 'tweets_topic'.

### 2.2. Speed Layer (Stream Processing)
* **Technology:** Apache Flink (PyFlink)
* **Functionality:**
    * Consumes the live stream from Kafka.
    * **Archiving:** Serializes and persists all incoming data to HDFS in Avro format for efficient, schema-enforced binary storage.
    * **Real-Time Alerting:** Filters tweets with 'negative' sentiment instantly. Alerts are logged to the console output to simulate an operational monitoring dashboard.

### 2.3. Batch Layer (Historical Processing)
* **Technology:** Apache Spark
* **Functionality:**
    * Reads the complete raw dataset from HDFS.
    * Performs aggregation transformations to calculate key metrics, such as total tweet counts and negative sentiment ratios per airline.
    * Writes the processed results to HDFS in Parquet format for optimized columnar storage and query performance.

### 2.4. Storage Layer (Data Lake)
* **Technology:** Hadoop HDFS
* **Description:** Acts as the central repository storing:
    * Raw Data (CSV)
    * Streamed Data (Avro/JSON)
    * Batch Results (Parquet)

### 2.5. Serving Layer
* **Technology:** Apache Hive
* **Description:** Provides an SQL interface over the files stored in HDFS. External tables are defined to allow standard SQL queries across all data formats.

## 3. Project Structure
* **docker-compose.yml:** Configuration for all services (Namenode, Datanode, Spark, Flink, Kafka, Hive, Zookeeper).
* **Makefile:** Automation script for lifecycle management (startup, setup, processing, shutdown).
* **producer/producer.py:** Script for simulating data ingestion into Kafka.
* **flink-jobs/streaming_job.py:** PyFlink logic for stream processing and alerting.
* **spark-jobs/spark_batch.py:** Spark logic for batch analytics.
* **data/Tweets.csv:** The source dataset.

## 4. Prerequisites
* Docker Engine
* Docker Compose
* Make

## 5. Installation and Execution

The entire project lifecycle is managed via the Makefile.

### Step 1: Initialize System
Start all Docker containers.
    make up

### Step 2: Setup Data Lake
Create HDFS directories, upload raw data, and initialize Hive tables.
    make setup

### Step 3: Run Stream Processing
Open three separate terminal windows to simulate a production environment:

* **Terminal 1 (Data Ingestion):**
    make stream-prod

* **Terminal 2 (Stream Processor):**
    make stream-flink

* **Terminal 3 (Alert Monitor):**
    make monitor

### Step 4: Run Batch Processing
Submit the Spark job for historical analysis.
    make batch-job

### Step 5: Query Results
Use the Hive interface to verify data and view reports.

* **View Real-Time Data:**
    make stream-query

* **View Batch Reports:**
    make batch-query

### Step 6: Shutdown
Stop all services and remove containers.
    make down

## 6. Engineering Notes
* **Data Consistency:** The system handles HDFS 'inprogress' file visibility issues by implementing an automated flush mechanism before querying.
* **Metastore Stability:** Hive Metastore locking issues are mitigated through automated cleanup routines in the startup scripts.
* **Format Selection:** The pipeline demonstrates polyglot storage usage, leveraging CSV for raw input, Avro for efficient stream archiving, and Parquet for high-performance batch analytics.

## 7. Author
Mahmut Karabulut
Computer Engineering Department, Ege University
