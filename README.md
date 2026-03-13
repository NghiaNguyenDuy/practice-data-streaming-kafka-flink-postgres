# Kafka + Flink + PostgreSQL Streaming Practice

This project is a small end-to-end streaming practice that uses:

- `Python` to generate events
- `Kafka` to transport the events
- `Flink` to process and aggregate the stream
- `PostgreSQL` to store the processed result
- `Docker Compose` to run the full stack locally

The practice goal is to understand how a streaming pipeline is wired together, not just how to run each tool separately.

## What This Practice Does

The system continuously generates fake weather readings. Each reading contains:

- `city`
- `temperature`

Those readings are published to a Kafka topic named `weather`. A Flink job consumes that topic, groups the events by city, calculates the average temperature per city over a 60-second tumbling window, and writes the aggregated values into PostgreSQL.

## Components

### 1. Zookeeper

Service: `zookeeper`

Zookeeper is used by this practice because the Kafka image is configured in the older ZooKeeper-based mode rather than KRaft mode.

Responsibilities:

- provides coordination for Kafka
- allows the Kafka broker to start with the current image/configuration choice

### 2. Kafka

Service: `kafka`

Kafka is the message broker in the middle of the pipeline.

Responsibilities:

- receives weather events from the Python producer
- stores them in the `weather` topic
- lets Flink consume the stream independently from the producer

Why Kafka matters here:

- the producer and consumer do not need to run at the same speed
- Kafka decouples event generation from event processing
- Flink can start reading from the earliest offset and process existing messages

### 3. Python Producer

Service: `kafka-producer`

Source file: [kafka-producer/python-producer.py](/d:/STUDY/PRACTICE/data-streaming-kafka-flink-postgres/kafka-producer/python-producer.py)

The producer creates fake weather records using `Faker` and a random temperature.

Example event:

```json
{
  "city": "Ho Chi Minh City",
  "temperature": 82.41
}
```

Responsibilities:

- connects to Kafka at `kafka:9092`
- creates a JSON event
- publishes the event to topic `weather`
- repeats every 10 seconds

Important note:

The compose file currently defines `PRODUCER_INTERVAL`, but the Python script does not read that environment variable yet. The interval is hardcoded to 10 seconds in the script.

### 4. Flink Processor

Service: `flink-processor`

Main class: [flink-processor/src/main/java/Main.java](/d:/STUDY/PRACTICE/data-streaming-kafka-flink-postgres/flink-processor/src/main/java/Main.java)

Flink is the stream processing engine in this practice.

Responsibilities:

- consumes JSON messages from Kafka topic `weather`
- deserializes each message into a `Weather` object
- groups records by `city`
- calculates average temperature over a 60-second tumbling processing-time window
- writes the result into PostgreSQL with JDBC

Related classes:

- [flink-processor/src/main/java/Weather.java](/d:/STUDY/PRACTICE/data-streaming-kafka-flink-postgres/flink-processor/src/main/java/Weather.java)
- [flink-processor/src/main/java/WeatherDeserializationSchema.java](/d:/STUDY/PRACTICE/data-streaming-kafka-flink-postgres/flink-processor/src/main/java/WeatherDeserializationSchema.java)

### 5. PostgreSQL

Service: `postgres`

Schema file: [postgres/create_table.sql](/d:/STUDY/PRACTICE/data-streaming-kafka-flink-postgres/postgres/create_table.sql)

PostgreSQL stores the processed output from Flink.

Table:

```sql
CREATE TABLE weather (
  id SERIAL PRIMARY KEY,
  city VARCHAR (255) NOT NULL,
  average_temperature DOUBLE PRECISION
);
```

Responsibilities:

- persists aggregated temperature results
- lets you inspect the final output of the streaming pipeline

## How The Components Interact

The interaction is sequential, but each component has a clear role:

1. `zookeeper` starts first.
2. `kafka` starts and registers with Zookeeper.
3. `kafka-producer` waits until Zookeeper and Kafka are reachable, then starts sending messages.
4. `flink-processor` waits until Zookeeper and Kafka are reachable, then starts the Flink job.
5. `postgres` starts and initializes the `weather` table automatically from `create_table.sql`.
6. Flink reads messages from Kafka, aggregates them, and inserts the result into PostgreSQL.

This separation is the key architecture idea:

- the producer only knows how to publish events
- Kafka only knows how to store and deliver events
- Flink only knows how to process streams
- PostgreSQL only knows how to persist results

Each component is focused on one job, which makes the pipeline easier to reason about and modify.

## Data Flow

### Logical flow

```text
Python Producer
  -> Kafka topic: weather
  -> Flink consumer
  -> City-based windowed aggregation
  -> PostgreSQL table: weather
```

### Detailed flow

1. The Python producer generates a fake weather record.
2. The record is serialized to JSON.
3. Kafka stores the JSON message in the `weather` topic.
4. Flink consumes the message from Kafka.
5. Flink deserializes the JSON into a `Weather` object.
6. Flink keys the stream by `city`.
7. Flink collects records for each city inside a 60-second tumbling window.
8. At the end of the window, Flink computes the average temperature for that city.
9. Flink inserts one row into PostgreSQL with:
   - `city`
   - `average_temperature`

### Example

If the producer emits these events during one 60-second window:

```json
{"city":"Berlin","temperature":20.0}
{"city":"Berlin","temperature":22.0}
{"city":"Berlin","temperature":24.0}
```

Flink will produce one aggregated output:

```text
city = Berlin
average_temperature = 22.0
```

That aggregated result is then inserted into PostgreSQL.

## Docker Setup

Compose file: [docker-compose.yml](/d:/STUDY/PRACTICE/data-streaming-kafka-flink-postgres/docker-compose.yml)

This repository is set up so that:

- Kafka and Zookeeper use pinned Confluent `7.3.0` images
- `kafka-producer` is built locally from its Dockerfile
- `flink-processor` is built locally from its Dockerfile
- the Flink image builds the Maven JAR inside Docker
- PostgreSQL is exposed on host port `5438`

## Run The Project

From the repository root:

```powershell
docker compose down
docker compose up --build
```

## Check The Data

Because PostgreSQL is exposed as `5438:5432`, you can connect from your host machine using:

- host: `localhost`
- port: `5438`
- database: `postgres`
- user: `postgres`
- password: `postgres`

Example with `psql`:

```powershell
psql -h localhost -p 5438 -U postgres -d postgres
```

Query:

```sql
SELECT * FROM weather;
```

## Useful Files

- [docker-compose.yml](/d:/STUDY/PRACTICE/data-streaming-kafka-flink-postgres/docker-compose.yml)
- [kafka-producer/python-producer.py](/d:/STUDY/PRACTICE/data-streaming-kafka-flink-postgres/kafka-producer/python-producer.py)
- [kafka-producer/Dockerfile](/d:/STUDY/PRACTICE/data-streaming-kafka-flink-postgres/kafka-producer/Dockerfile)
- [flink-processor/src/main/java/Main.java](/d:/STUDY/PRACTICE/data-streaming-kafka-flink-postgres/flink-processor/src/main/java/Main.java)
- [flink-processor/src/main/java/Weather.java](/d:/STUDY/PRACTICE/data-streaming-kafka-flink-postgres/flink-processor/src/main/java/Weather.java)
- [flink-processor/src/main/java/WeatherDeserializationSchema.java](/d:/STUDY/PRACTICE/data-streaming-kafka-flink-postgres/flink-processor/src/main/java/WeatherDeserializationSchema.java)
- [flink-processor/Dockerfile](/d:/STUDY/PRACTICE/data-streaming-kafka-flink-postgres/flink-processor/Dockerfile)
- [postgres/create_table.sql](/d:/STUDY/PRACTICE/data-streaming-kafka-flink-postgres/postgres/create_table.sql)

## Current Notes

- The Compose `version` field is obsolete in modern Docker Compose. It still works, but can be removed.
- The producer sends one event every 10 seconds because that value is hardcoded in Python.
- Flink uses processing-time windows, not event-time windows.
- The PostgreSQL table stores aggregated outputs, not the raw incoming weather events.
