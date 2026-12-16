package skyline.adsb.archive.model;

/**
 * One Kafka record of {@code adsb.positions.raw} as it arrived: the value as text plus where it
 * came from. A Flink POJO.
 */
public class RawRecord {

    public int kafkaPartition;
    public long kafkaOffset;

    /** Kafka record timestamp (epoch ms, producer create time); -1 when the record has none. */
    public long kafkaTs;

    /** The record value (UTF-8 text); null for a record without a value. */
    public String value;

    public RawRecord() {}

    public RawRecord(int kafkaPartition, long kafkaOffset, long kafkaTs, String value) {
        this.kafkaPartition = kafkaPartition;
        this.kafkaOffset = kafkaOffset;
        this.kafkaTs = kafkaTs;
        this.value = value;
    }

    @Override
    public String toString() {
        return "RawRecord{" + kafkaPartition + '@' + kafkaOffset + ", ts=" + kafkaTs + '}';
    }
}
