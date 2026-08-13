# KillrVideo — Kafka to OpenSearch

Reads `Video` JSON messages from a Kafka topic and indexes each one into an
OpenSearch index, using the video's `videoid` as the document ID.

## Project layout

```
killrvideo-kafka-to-opensearch/
├── pom.xml
└── src/main/java/killrvideo/kafka/
    ├── VideoKafkaConsumer.java        # main entry point + poll loop
    ├── OpenSearchClientFactory.java   # builds the OpenSearch client
    └── models/
        └── Video.java
```

## Prerequisites

| Tool | Version |
|------|---------|
| Java | 21+ |
| Maven | 3.9+ |
| Apache Kafka | 3.x |
| OpenSearch | 2.x |

## Build

```bash
mvn clean package -q
```

This produces a fat JAR at `target/kafka-to-opensearch-1.0-SNAPSHOT.jar`.

## Configuration

All settings are supplied via **environment variables**. There are no required
config files at runtime.

| Variable | Default | Description |
|----------|---------|-------------|
| `KAFKA_BOOTSTRAP_SERVERS` | `localhost:9092` | Kafka broker list |
| `KAFKA_TOPIC` | `videos` | Topic to consume |
| `KAFKA_TYPE` | `confluent` or `apache` | Type of Kafka deployment |
| `CONFLUENT_API_KEY` | API key, if using Confluent Kafka |
| `CONFLUENT_API_SECRET` | API secret, if using Confluent Kafka |
| `OPENSEARCH_HOST` | *(required)* | OpenSearch hostname or IP |
| `OPENSEARCH_PORT` | `9200` | OpenSearch port |
| `OPENSEARCH_USERNAME` | *(required)* | Basic-auth username |
| `OPENSEARCH_PASSWORD` | *(required)* | Basic-auth password |
| `OPENSEARCH_INDEX` | `videos` | Index to write documents into |

## Run

```bash
export OPENSEARCH_HOST=localhost
export OPENSEARCH_USERNAME=admin
export OPENSEARCH_PASSWORD=admin

java -jar target/kafka-to-opensearch-1.0-SNAPSHOT.jar
```

Press **Ctrl-C** to stop; the consumer commits its offsets and closes cleanly.

## Kafka message format

Each message value must be a JSON object matching the `Video` schema. Example:

```json
{
  "videoid": "a6b4f6e0-0001-11ee-be56-0242ac120002",
  "userid":  "11111111-1111-1111-1111-111111111111",
  "name": "Introduction to Apache Kafka",
  "description": "A beginner-friendly overview of Kafka concepts.",
  "tags": ["kafka", "streaming", "tutorial"],
  "location": "https://youtu.be/abc123",
  "locationType": "youtube",
  "preview_image_location": "https://img.youtube.com/vi/abc123/0.jpg",
  "added_date": "2024-01-15T10:30:00Z",
  "youtube_id": "abc123",
  "content_rating": "G",
  "category": "Education",
  "language": "en"
}
```

The message **key** is not used. The `videoid` field is used as the OpenSearch
document ID, so re-sending the same `videoid` will overwrite the existing
document (upsert behaviour).

## Producing test messages

With a local Kafka cluster running:

```bash
# Start a console producer
kafka-console-producer.sh \
  --bootstrap-server localhost:9092 \
  --topic videos

# Paste a JSON message and press Enter
{"videoid":"test-001","userid":"user-1","name":"Test Video","added_date":"2024-06-01T00:00:00Z"}
```

## Notes

- TLS hostname verification is disabled to support self-signed certificates
  commonly used in local / dev OpenSearch clusters.
- `FAIL_ON_UNKNOWN_PROPERTIES` is disabled on the JSON deserialiser, so
  extra fields in Kafka messages are silently ignored.
- Offset commits use Kafka's default auto-commit (`enable.auto.commit=true`).
  For exactly-once semantics, switch to manual commits.
