package skyline.adsb.archive;

import java.nio.charset.StandardCharsets;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.connector.kafka.source.reader.deserializer.KafkaRecordDeserializationSchema;
import org.apache.flink.util.Collector;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import skyline.adsb.archive.model.RawRecord;

/** Kafka record → {@link RawRecord}: keeps partition, offset and timestamp next to the value. */
public final class RawRecordDeserializer implements KafkaRecordDeserializationSchema<RawRecord> {

    private static final long serialVersionUID = 1L;

    @Override
    public void deserialize(ConsumerRecord<byte[], byte[]> record, Collector<RawRecord> out) {
        out.collect(toRaw(record));
    }

    static RawRecord toRaw(ConsumerRecord<byte[], byte[]> record) {
        byte[] v = record.value();
        return new RawRecord(
                record.partition(),
                record.offset(),
                record.timestamp(),
                v == null ? null : new String(v, StandardCharsets.UTF_8));
    }

    @Override
    public TypeInformation<RawRecord> getProducedType() {
        return TypeInformation.of(RawRecord.class);
    }
}
