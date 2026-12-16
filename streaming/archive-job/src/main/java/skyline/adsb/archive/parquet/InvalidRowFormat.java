package skyline.adsb.archive.parquet;

import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.MessageTypeParser;
import skyline.adsb.archive.model.InvalidRecord;

/**
 * Parquet layout of {@code /data/raw/live_invalid} = Hive {@code raw_live_invalid} (DATA_CONTRACTS
 * §10): Kafka coordinates, why the record was rejected, and the original value unchanged.
 * Partitioned by the Kafka timestamp (an invalid record may have no usable {@code event_ts}).
 */
public final class InvalidRowFormat implements RowFormat<InvalidRecord> {

    private static final long serialVersionUID = 1L;

    public static final MessageType SCHEMA =
            MessageTypeParser.parseMessageType(
                    """
                    message raw_live_invalid_v1 {
                      required int32 kafka_partition;
                      required int64 kafka_offset;
                      required int64 kafka_ts;
                      required binary error_reason (STRING);
                      optional binary error_detail (STRING);
                      optional binary hex (STRING);
                      optional binary raw (STRING);
                    }
                    """);

    @Override
    public MessageType schema() {
        return SCHEMA;
    }

    @Override
    public void write(InvalidRecord row, RowWriter out) {
        out.int32("kafka_partition", row.kafkaPartition)
                .int64("kafka_offset", row.kafkaOffset)
                .int64("kafka_ts", row.kafkaTs)
                .string("error_reason", row.errorReason)
                .string("error_detail", row.errorDetail)
                .string("hex", row.hex)
                .string("raw", row.raw);
    }
}
