package killrvideo.kafka;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.config.SaslConfigs;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.List;
import java.util.Properties;

/**
 * Builds a {@link KafkaConsumer} configured for either a plain Apache Kafka broker
 * or Confluent Cloud (SASL_SSL/PLAIN).
 *
 * <h2>Broker type selection</h2>
 * <p>Set {@code KAFKA_TYPE} to one of:
 * <ul>
 *   <li>{@code apache}    – plain TCP, no authentication (default)</li>
 *   <li>{@code confluent} – SASL_SSL/PLAIN; requires {@code CONFLUENT_API_KEY}
 *                           and {@code CONFLUENT_API_SECRET}</li>
 * </ul>
 * <p>If {@code KAFKA_TYPE} is absent but both Confluent credentials are present,
 * the factory automatically upgrades to Confluent mode.
 */
public class KafkaConsumerFactory {

    private static final Logger log = LoggerFactory.getLogger(KafkaConsumerFactory.class);

    /** Explicit broker-type values recognised by this factory. */
    public enum BrokerType { APACHE, CONFLUENT }

    private KafkaConsumerFactory() {}

    /**
     * Creates and subscribes a {@link KafkaConsumer} based on the supplied configuration.
     *
     * @param bootstrapServers comma-separated broker addresses
     * @param groupId          consumer group ID
     * @param offsetReset      {@code earliest} or {@code latest}
     * @param topic            topic to subscribe to
     * @param apiKey           Confluent API key (may be {@code null} for Apache Kafka)
     * @param apiSecret        Confluent API secret (may be {@code null} for Apache Kafka)
     * @param kafkaType        explicit broker type, or {@code null} to auto-detect
     * @return a subscribed {@link KafkaConsumer}
     */
    public static KafkaConsumer<String, String> create(
            String bootstrapServers,
            String groupId,
            String offsetReset,
            String topic,
            String apiKey,
            String apiSecret,
            String kafkaType) {

        BrokerType brokerType = resolve(kafkaType, apiKey, apiSecret);
        log.info("Kafka broker type: {}", brokerType);

        Properties props = baseProperties(bootstrapServers, groupId, offsetReset);

        if (brokerType == BrokerType.CONFLUENT) {
            applyConfluentAuth(props, apiKey, apiSecret);
        }

        KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props);
        consumer.subscribe(List.of(topic));
        log.info("Subscribed to topic '{}' as group '{}' on {}", topic, groupId, bootstrapServers);
        return consumer;
    }

    // -------------------------------------------------------------------------
    // Helpers
    // -------------------------------------------------------------------------

    private static BrokerType resolve(String kafkaType, String apiKey, String apiSecret) {
        if (kafkaType != null && !kafkaType.isBlank()) {
            return switch (kafkaType.trim().toLowerCase()) {
                case "confluent" -> BrokerType.CONFLUENT;
                case "apache"    -> BrokerType.APACHE;
                default -> throw new IllegalArgumentException(
                        "Unknown KAFKA_TYPE '" + kafkaType + "'. Expected 'apache' or 'confluent'.");
            };
        }
        // Auto-detect: if both credentials are present, assume Confluent Cloud.
        if (apiKey != null && !apiKey.isBlank() && apiSecret != null && !apiSecret.isBlank()) {
            log.info("KAFKA_TYPE not set but Confluent credentials found — defaulting to confluent mode");
            return BrokerType.CONFLUENT;
        }
        return BrokerType.APACHE;
    }

    private static Properties baseProperties(String bootstrapServers, String groupId, String offsetReset) {
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG,          bootstrapServers);
        props.put(ConsumerConfig.GROUP_ID_CONFIG,                    groupId);
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG,      StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG,    StringDeserializer.class.getName());
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG,           offsetReset);
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG,          "true");
        return props;
    }

    private static void applyConfluentAuth(Properties props, String apiKey, String apiSecret) {
        if (apiKey == null || apiKey.isBlank() || apiSecret == null || apiSecret.isBlank()) {
            throw new IllegalStateException(
                    "KAFKA_TYPE=confluent requires CONFLUENT_API_KEY and CONFLUENT_API_SECRET to be set.");
        }
        props.put("security.protocol", "SASL_SSL");
        props.put(SaslConfigs.SASL_MECHANISM, "PLAIN");
        props.put(SaslConfigs.SASL_JAAS_CONFIG,
                "org.apache.kafka.common.security.plain.PlainLoginModule required"
                + " username=\"" + apiKey + "\""
                + " password=\"" + apiSecret + "\";");
        log.info("SASL_SSL/PLAIN authentication configured for Confluent Cloud");
    }
}
