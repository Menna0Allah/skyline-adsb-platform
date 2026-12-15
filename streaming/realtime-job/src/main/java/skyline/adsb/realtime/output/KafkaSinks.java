package skyline.adsb.realtime.output;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Properties;
import org.apache.flink.connector.base.DeliveryGuarantee;
import org.apache.flink.connector.kafka.sink.KafkaRecordSerializationSchema;
import org.apache.flink.connector.kafka.sink.KafkaSink;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import skyline.adsb.realtime.model.Alert;
import skyline.adsb.realtime.model.DlqMessage;

/**
 * Kafka sinks of the realtime job (task 3.5).
 *
 * <ul>
 *   <li>{@code adsb.alerts}: <b>exactly-once</b> (Kafka transactions committed on checkpoint).
 *       Consumers must read with {@code isolation.level=read_committed} to see each alert once;
 *       alerts become visible after the checkpoint that commits them (≤ 60 s).
 *   <li>{@code adsb.positions.dlq}: <b>at-least-once</b>; a duplicate DLQ record after a restart is
 *       harmless and it appears immediately.
 * </ul>
 *
 * Both use key = {@code hex} (null when unknown), lz4 compression and {@code acks=all}.
 */
public final class KafkaSinks {

    private KafkaSinks() {}

    public static KafkaSink<Alert> alerts(
            String bootstrap, String topic, String transactionalIdPrefix, Duration txTimeout) {
        Properties props = producerProps();
        props.setProperty(
                ProducerConfig.TRANSACTION_TIMEOUT_CONFIG, String.valueOf(txTimeout.toMillis()));
        return KafkaSink.<Alert>builder()
                .setBootstrapServers(bootstrap)
                .setKafkaProducerConfig(props)
                .setDeliveryGuarantee(DeliveryGuarantee.EXACTLY_ONCE)
                .setTransactionalIdPrefix(transactionalIdPrefix)
                .setRecordSerializer(new AlertSerializer(topic))
                .build();
    }

    public static KafkaSink<DlqMessage> dlq(String bootstrap, String topic) {
        return KafkaSink.<DlqMessage>builder()
                .setBootstrapServers(bootstrap)
                .setKafkaProducerConfig(producerProps())
                .setDeliveryGuarantee(DeliveryGuarantee.AT_LEAST_ONCE)
                .setRecordSerializer(new DlqSerializer(topic))
                .build();
    }

    private static Properties producerProps() {
        Properties p = new Properties();
        p.setProperty(ProducerConfig.ACKS_CONFIG, "all");
        p.setProperty(ProducerConfig.COMPRESSION_TYPE_CONFIG, "lz4");
        p.setProperty(ProducerConfig.LINGER_MS_CONFIG, "20");
        return p;
    }

    /** Alert → (key hex, value JSON). */
    public static final class AlertSerializer implements KafkaRecordSerializationSchema<Alert> {
        private static final long serialVersionUID = 1L;
        private final String topic;

        public AlertSerializer(String topic) {
            this.topic = topic;
        }

        @Override
        public ProducerRecord<byte[], byte[]> serialize(
                Alert a, KafkaSinkContext ctx, Long timestamp) {
            return new ProducerRecord<>(
                    topic,
                    null,
                    a.eventTs,
                    bytes(a.hex),
                    AlertJson.toJson(a).getBytes(StandardCharsets.UTF_8));
        }
    }

    /** DLQ record → (key hex or null, value JSON envelope). */
    public static final class DlqSerializer implements KafkaRecordSerializationSchema<DlqMessage> {
        private static final long serialVersionUID = 1L;
        private final String topic;

        public DlqSerializer(String topic) {
            this.topic = topic;
        }

        @Override
        public ProducerRecord<byte[], byte[]> serialize(
                DlqMessage m, KafkaSinkContext ctx, Long timestamp) {
            return new ProducerRecord<>(
                    topic, bytes(m.key), m.json.getBytes(StandardCharsets.UTF_8));
        }
    }

    private static byte[] bytes(String s) {
        return s == null ? null : s.getBytes(StandardCharsets.UTF_8);
    }
}
