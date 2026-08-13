package killrvideo.kafka;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import killrvideo.kafka.models.Video;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.opensearch.client.opensearch.OpenSearchClient;
import org.opensearch.client.opensearch.core.IndexRequest;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.List;

/**
 * Reads {@link Video} records from a Kafka topic and indexes each one into OpenSearch.
 *
 * <h2>Environment variables</h2>
 * <ul>
 *   <li>{@code KAFKA_BOOTSTRAP_SERVERS} – broker list (default: {@code localhost:9092})</li>
 *   <li>{@code KAFKA_TOPIC}             – topic to consume (default: {@code videos})</li>
 *   <li>{@code KAFKA_TYPE}              – broker type: {@code apache} (plain TCP) or
 *                                         {@code confluent} (SASL_SSL/PLAIN); omit to auto-detect
 *                                         from the presence of Confluent credentials</li>
 *   <li>{@code CONFLUENT_API_KEY}       – Confluent Cloud API key (SASL username)</li>
 *   <li>{@code CONFLUENT_API_SECRET}    – Confluent Cloud API secret (SASL password)</li>
 *   <li>{@code OPENSEARCH_HOST}         – OpenSearch hostname</li>
 *   <li>{@code OPENSEARCH_PORT}         – OpenSearch port (default: 9200)</li>
 *   <li>{@code OPENSEARCH_USERNAME}     – basic-auth username</li>
 *   <li>{@code OPENSEARCH_PASSWORD}     – basic-auth password</li>
 *   <li>{@code OPENSEARCH_INDEX}        – index name (default: {@code videos})</li>
 * </ul>
 *
 * <h2>Message format</h2>
 * Each Kafka message value is a JSON envelope with a nested {@code "video"} object:
 * <pre>
 * {"video": {...}, "event_type": "VIDEO_SUBMITTED", "event_time": 1786634003.172}
 * </pre>
 * The consumer unwraps the {@code "video"} field and maps it to {@link Video}.
 * If no {@code "video"} key is present the whole message is treated as a bare Video.
 * The message key (if present) is ignored; the document ID used in OpenSearch is
 * the video's {@code videoid} field.
 */
public class VideoKafkaConsumer {

    private static final Logger log = LoggerFactory.getLogger(VideoKafkaConsumer.class);

    // Kafka defaults
    private static final String DEFAULT_BOOTSTRAP_SERVERS = "localhost:9092";
    private static final String DEFAULT_TOPIC             = "videos";
    private static final String DEFAULT_GROUP_ID          = "killrvideo-opensearch";
    private static final String DEFAULT_OFFSET_RESET      = "earliest";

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
                .configure(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES, false)
                .configure(DeserializationFeature.READ_DATE_TIMESTAMPS_AS_NANOSECONDS, true);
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
            JsonNode root = objectMapper.readTree(json);
            JsonNode videoNode = root.path("video");
            if (videoNode.isMissingNode()) {
                // fall back to treating the whole message as a Video
                video = objectMapper.treeToValue(root, Video.class);
            } else {
                video = objectMapper.treeToValue(videoNode, Video.class);
            }
        } catch (Exception e) {
            log.error("Failed to deserialize message at offset {}: {}", record.offset(), e.getMessage());
            return;
        }

        if (video.getVideoId() == null || video.getVideoId().isBlank()) {
            log.warn("Skipping video with missing videoId at offset {}", record.offset());
            log.info("JSON=" + json);
            return;
        }

        // write into OpenSearch
        try {
            log.info("Read video '{}' (offset={})", video.getVideoId(), record.offset());

            IndexRequest<Video> request = new IndexRequest.Builder<Video>()
                    .index(indexName)
                    .id(video.getVideoId())
                    .document(video)
                    .build();

            openSearchClient.index(request);
            log.info("Indexed video '{}' (offset={})", video.getVideoId(), record.offset());
        } catch (Exception e) {
            log.error("Failed to index video '{}': {}", video.getVideoId(), e.getMessage());
        }
    }

    // -------------------------------------------------------------------------
    // Entry point
    // -------------------------------------------------------------------------

    public static void main(String[] args) throws Exception {

        EnvLoader.load();

        String bootstrapServers = envOrDefault("KAFKA_BOOTSTRAP_SERVERS", DEFAULT_BOOTSTRAP_SERVERS);
        String topic            = envOrDefault("KAFKA_TOPIC",             DEFAULT_TOPIC);
        String groupId          = envOrDefault("KAFKA_GROUP_ID",          DEFAULT_GROUP_ID);
        String offsetReset      = envOrDefault("KAFKA_AUTO_OFFSET_RESET", DEFAULT_OFFSET_RESET);
        String indexName        = envOrDefault("OPENSEARCH_INDEX",        DEFAULT_INDEX);

        log.info("Connecting to Kafka at {} | topic='{}' | group='{}' | offset-reset='{}'",
                bootstrapServers, topic, groupId, offsetReset);

        String kafkaType  = EnvLoader.get("KAFKA_TYPE");
        String apiKey     = EnvLoader.get("CONFLUENT_API_KEY");
        String apiSecret  = EnvLoader.get("CONFLUENT_API_SECRET");

        KafkaConsumer<String, String> kafkaConsumer = KafkaConsumerFactory.create(
                bootstrapServers, groupId, offsetReset, topic, apiKey, apiSecret, kafkaType);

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
        return EnvLoader.getOrDefault(name, defaultValue);
    }
}
