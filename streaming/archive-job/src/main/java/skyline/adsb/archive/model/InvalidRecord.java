package skyline.adsb.archive.model;

import skyline.adsb.common.parse.ParseResult;

/**
 * A record the archiver rejected: one row of {@code raw_live_invalid}, kept so the archive stays
 * complete and auditable (ARCHITECTURE §3.4). A Flink POJO.
 */
public class InvalidRecord {

    public int kafkaPartition;
    public long kafkaOffset;
    public long kafkaTs;

    /** {@code error_reason} wire value, e.g. {@code schema_violation} (DATA_CONTRACTS §3.7). */
    public String errorReason;

    public String errorDetail;

    /** The aircraft address when it could be read, else null. */
    public String hex;

    /** The original record value, unchanged; null for a record without a value. */
    public String raw;

    public InvalidRecord() {}

    public InvalidRecord(ParseResult result, RawRecord from) {
        if (result.isValid()) {
            throw new IllegalArgumentException("A valid event is not an invalid record");
        }
        this.kafkaPartition = from.kafkaPartition;
        this.kafkaOffset = from.kafkaOffset;
        this.kafkaTs = from.kafkaTs;
        this.errorReason = result.reason().wire();
        this.errorDetail = result.detail();
        this.hex = result.hex();
        this.raw = from.value;
    }

    @Override
    public String toString() {
        return "InvalidRecord{" + kafkaPartition + '@' + kafkaOffset + ", " + errorReason + '}';
    }
}
