package killrvideo.kafka;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import killrvideo.kafka.models.Video;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.config.SaslConfigs;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.opensearch.client.opensearch.OpenSearchClient;
import org.opensearch.client.opensearch.core.IndexRequest;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.List;
import java.util.Properties;

/**
 * Reads {@link Video} records from a Kafka topic and indexes each one into OpenSearch.
 *
 * <h2>Environment variables</h2>
 * <ul>
 *   <li>{@code KAFKA_BOOTSTRAP_SERVERS} – broker list (default: {@code localhost:9092})</li>
 *   <li>{@code KAFKA_TOPIC}             – topic to consume (default: {@code videos})</li>
 *   <li>{@code KAFKA_GROUP_ID}          – consumer group (default: {@code killrvideo-opensearch})</li>
 *   <li>{@code KAFKA_API_KEY}           – Confluent Cloud API key (SASL username); when set together
 *                                         with {@code KAFKA_API_SECRET}, SASL/PLAIN over TLS is
 *                                         enabled automatically</li>
 *   <li>{@code KAFKA_API_SECRET}        – Confluent Cloud API secret (SASL password)</li>
 *   <li>{@code OPENSEARCH_HOST}         – OpenSearch hostname</li>
 *   <li>{@code OPENSEARCH_PORT}         – OpenSearch port (default: 9200)</li>
 *   <li>{@code OPENSEARCH_USERNAME}     – basic-auth username</li>
 *   <li>{@code OPENSEARCH_PASSWORD}     – basic-auth password</li>
 *   <li>{@code OPENSEARCH_INDEX}        – index name (default: {@code videos})</li>
 * </ul>
 *
 * <h2>Message format</h2>
 * Each Kafka message value must be a JSON object matching the {@link Video} schema.
 * The message key (if present) is ignored; the document ID used in OpenSearch is
 * the video's {@code videoid} field.
 */
public class VideoKafkaConsumer {

    private static final Logger log = LoggerFactory.getLogger(VideoKafkaConsumer.class);

    // Kafka defaults
    private static final String DEFAULT_BOOTSTRAP_SERVERS = "localhost:9092";
    private static final String DEFAULT_TOPIC             = "videos";
    private static final String DEFAULT_GROUP_ID          = "killrvideo-opensearch";

    // OpenSearch defaults
    private static final String DEFAULT_INDEX             = "videos";

    private final KafkaConsumer<String, String> consumer;
    private final OpenSearchClient              openSearchClient;
    private final ObjectMapper                  objectMapper;
    private final String                        indexName;

    public VideoKafkaConsumer(KafkaConsumer<String, String> consumer,
                              OpenSearchClient openSearchClient,
                              String indexName) {
        this.consumer         = consumer;
        this.openSearchClient = openSearchClient;
        this.indexName        = indexName;
        this.objectMapper     = new ObjectMapper()
                .registerModule(new JavaTimeModule())
                .configure(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES, false);
    }

    /**
     * Polls Kafka indefinitely and indexes each consumed {@link Video} into OpenSearch.
     * Blocks until the calling thread is interrupted.
     */
    public void run() {
        log.info("Starting consumer loop on index '{}'", indexName);
        try {
            while (!Thread.currentThread().isInterrupted()) {
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(500));
                for (ConsumerRecord<String, String> record : records) {
                    processRecord(record);
                }
            }
        } finally {
            consumer.close();
            log.info("Kafka consumer closed.");
        }
    }

    private void processRecord(ConsumerRecord<String, String> record) {
        String json = record.value();
        if (json == null || json.isBlank()) {
            log.warn("Skipping empty message at offset {}", record.offset());
            return;
        }

        Video video;
        try {
            video = objectMapper.readValue(json, Video.class);
        } catch (Exception e) {
            log.error("Failed to deserialize message at offset {}: {}", record.offset(), e.getMessage());
            return;
        }

        if (video.getVideoid() == null || video.getVideoid().isBlank()) {
            log.warn("Skipping video with missing videoid at offset {}", record.offset());
            return;
        }

        try {
            IndexRequest<Video> request = new IndexRequest.Builder<Video>()
                    .index(indexName)
                    .id(video.getVideoid())
                    .document(video)
                    .build();

            openSearchClient.index(request);
            log.info("Indexed video '{}' (offset={})", video.getVideoid(), record.offset());
        } catch (Exception e) {
            log.error("Failed to index video '{}': {}", video.getVideoid(), e.getMessage());
        }
    }

    // -------------------------------------------------------------------------
    // Entry point
    // -------------------------------------------------------------------------

    public static void main(String[] args) throws Exception {

        String bootstrapServers = envOrDefault("KAFKA_BOOTSTRAP_SERVERS", DEFAULT_BOOTSTRAP_SERVERS);
        String topic            = envOrDefault("KAFKA_TOPIC",             DEFAULT_TOPIC);
        String groupId          = envOrDefault("KAFKA_GROUP_ID",          DEFAULT_GROUP_ID);
        String indexName        = envOrDefault("OPENSEARCH_INDEX",        DEFAULT_INDEX);

        log.info("Connecting to Kafka at {} | topic='{}' | group='{}'",
                bootstrapServers, topic, groupId);

        String kafkaApiKey    = System.getenv("KAFKA_API_KEY");
        String kafkaApiSecret = System.getenv("KAFKA_API_SECRET");

        Properties kafkaProps = new Properties();
        kafkaProps.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG,  bootstrapServers);
        kafkaProps.put(ConsumerConfig.GROUP_ID_CONFIG,            groupId);
        kafkaProps.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG,
                StringDeserializer.class.getName());
        kafkaProps.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG,
                StringDeserializer.class.getName());
        // Start from the earliest unread offset on first run.
        kafkaProps.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG,   "earliest");
        // Commit offsets automatically after each poll.
        kafkaProps.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG,  "true");

        // Confluent Cloud: enable SASL/PLAIN over TLS when API credentials are provided.
        if (kafkaApiKey != null && !kafkaApiKey.isBlank()
                && kafkaApiSecret != null && !kafkaApiSecret.isBlank()) {
            log.info("Confluent Cloud credentials detected — enabling SASL_SSL/PLAIN");
            kafkaProps.put("security.protocol", "SASL_SSL");
            kafkaProps.put(SaslConfigs.SASL_MECHANISM, "PLAIN");
            kafkaProps.put(SaslConfigs.SASL_JAAS_CONFIG,
                    "org.apache.kafka.common.security.plain.PlainLoginModule required"
                    + " username=\"" + kafkaApiKey + "\""
                    + " password=\"" + kafkaApiSecret + "\";");
        }

        KafkaConsumer<String, String> kafkaConsumer = new KafkaConsumer<>(kafkaProps);
        kafkaConsumer.subscribe(List.of(topic));

        OpenSearchClient osClient = OpenSearchClientFactory.create();

        // Graceful shutdown on Ctrl-C / SIGTERM
        VideoKafkaConsumer app = new VideoKafkaConsumer(kafkaConsumer, osClient, indexName);
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            log.info("Shutdown signal received — stopping consumer.");
            Thread.currentThread().interrupt();
        }));

        app.run();
    }

    private static String envOrDefault(String name, String defaultValue) {
        String value = System.getenv(name);
        return (value != null && !value.isBlank()) ? value : defaultValue;
    }
}
