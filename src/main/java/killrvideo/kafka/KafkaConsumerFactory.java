package killrvideo.kafka;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.StringDeserializer;

import java.util.List;
import java.util.Properties;

/**
 * Builds and returns a configured {@link KafkaConsumer}.
 *
 * <p>Broker type is selected by {@code kafkaType}:
 * <ul>
 *   <li>{@code "confluent"} – SASL_SSL/PLAIN using {@code apiKey} / {@code apiSecret}</li>
 *   <li>{@code "apache"} (or any other value) – plain TCP, no authentication</li>
 * </ul>
 *
 * <p>If {@code kafkaType} is blank/null the factory auto-detects: if {@code apiKey}
 * is present it falls back to Confluent mode, otherwise Apache mode.
 */
public class KafkaConsumerFactory {

    private KafkaConsumerFactory() {}

    public static KafkaConsumer<String, String> create(
            String bootstrapServers,
            String groupId,
            String offsetReset,
            String topic,
            String apiKey,
            String apiSecret,
            String kafkaType) {

        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, groupId);
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, offsetReset);
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());

        boolean useConfluent = "confluent".equalsIgnoreCase(kafkaType)
                || (kafkaType == null || kafkaType.isBlank()) && (apiKey != null && !apiKey.isBlank());

        if (useConfluent) {
            props.put("security.protocol", "SASL_SSL");
            props.put("sasl.mechanism", "PLAIN");
            props.put("sasl.jaas.config",
                    "org.apache.kafka.common.security.plain.PlainLoginModule required "
                    + "username=\"" + apiKey + "\" "
                    + "password=\"" + apiSecret + "\";");
        }

        KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props);
        consumer.subscribe(List.of(topic));
        return consumer;
    }
}
