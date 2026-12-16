package skyline.adsb.archive.model;

import skyline.adsb.common.model.PositionEvent;

/**
 * A valid position event plus its Kafka coordinates: one row of {@code raw_live_positions}. The
 * coordinates make every row traceable to exactly one Kafka record, so duplicates written by the
 * archiver (if any) are detectable: {@code (kafka_partition, kafka_offset)} must be unique. A Flink
 * POJO.
 */
public class ArchivedPosition {

    public PositionEvent event;
    public int kafkaPartition;
    public long kafkaOffset;
    public long kafkaTs;

    public ArchivedPosition() {}

    public ArchivedPosition(PositionEvent event, RawRecord from) {
        this.event = event;
        this.kafkaPartition = from.kafkaPartition;
        this.kafkaOffset = from.kafkaOffset;
        this.kafkaTs = from.kafkaTs;
    }

    @Override
    public String toString() {
        return "ArchivedPosition{" + kafkaPartition + '@' + kafkaOffset + ", " + event + '}';
    }
}
