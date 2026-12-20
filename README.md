# Kafka Streams Word Count

A real-time word counting application built with **Java** and **Kafka Streams**, fully containerized with **Docker Compose**.

The app reads text sentences from a Kafka input topic (`sentences`), splits them into lowercase words, maintains running counts in a RocksDB state store, and streams the updated counts to an output topic (`word-count`).

## Architecture & Topology

1. **Source (`sentences`):** Reads `(String, String)` records from the `sentences` topic.
2. **FlatMap:** Splits each sentence into words (case-insensitive) so one sentence becomes multiple word records.
3. **GroupBy:** Groups records by the word itself as the new key (triggers repartitioning).
4. **Count:** Aggregates the running count per word in a state store (`word-count-app`).
5. **Sink (`word-count`):** Streams the latest `(String, Long)` count updates to the `word-count` topic.

Because `statestore.cache.max.bytes` is set to `0`, count updates are emitted immediately rather than buffered.

## Tech Stack

- **Java** (using `try-with-resources`, `CountDownLatch` graceful shutdown, and unnamed lambda parameters `_`)
- **Apache Kafka & Kafka Streams**
- **SLF4J Simple** (for console logging)
- **Docker & Docker Compose**

## Configuration

| Environment Variable | Default | Description |
| :--- | :--- | :--- |
| `BOOTSTRAP_SERVERS` | `localhost:29092` | Kafka broker address. Inside Docker Compose, this is set to `kafka:9092`. |

> **Note on Docker base image:** Kafka Streams uses RocksDB (a native C++ library). If running on an Alpine-based JRE image, ensure `libstdc++` is installed (`RUN apk add --no-cache libstdc++`), or use a standard Debian/Ubuntu-based JRE image (e.g., `eclipse-temurin:25-jre`).

## How to Run

### 1. Start the stack
Build and start ZooKeeper, Kafka, topic creation, and the `word-count-app` container:

```bash
docker compose up --build -d
```

Verify that `kafka` is `(healthy)` and `word-count-app` is `Up`:

```bash
docker compose ps
```

Check the application logs to confirm Kafka Streams reached `RUNNING`:

```bash
docker compose logs -f word-count-app
```

### 2. Start a console consumer (`word-count`)
In a new terminal, listen to the output topic with `LongDeserializer` so counts print as readable numbers:

```bash
docker compose exec kafka kafka-console-consumer \
  --bootstrap-server localhost:9092 \
  --topic word-count \
  --from-beginning \
  --property print.key=true \
  --property key.separator=": " \
  --key-deserializer "org.apache.kafka.common.serialization.StringDeserializer" \
  --value-deserializer org.apache.kafka.common.serialization.LongDeserializer
```

### 3. Produce test messages (`sentences`)
In a third terminal, start a console producer:

```bash
docker compose exec kafka kafka-console-producer \
  --bootstrap-server localhost:9092 \
  --topic sentences
```

Type a few sentences and press **Enter**:

```text
Hello kafka streams
Hello world
```

### 4. Expected output
In your consumer terminal, you should see:

```text
hello: 1
kafka: 1
streams: 1
hello: 2
world: 1
```

## Stopping & Resetting

Stop the containers:

```bash
docker compose down
```

To wipe all topics and start completely fresh:

```bash
docker compose down -v
```

## Acknowledgments

This project was built from scratch for learning purposes following the structure and topology of [kafka-streams-word-count](https://github.com/Programming-with-Mati/kafka-streams-word-count) by [Mati Salerno (Programming with Mati)](https://github.com/Programming-with-Mati).

Key differences in this implementation include:
- Containerized the Kafka Streams application directly inside Docker Compose with a broker health check.
- Made `BOOTSTRAP_SERVERS` configurable via environment variable for seamless Docker vs. local IDE execution.
- Added graceful shutdown handling using `try-with-resources` and `CountDownLatch`.
