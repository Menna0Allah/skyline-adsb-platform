package skyline.adsb.archive;

import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import org.apache.flink.core.io.SimpleVersionedSerializer;
import org.apache.flink.streaming.api.functions.sink.filesystem.BucketAssigner;
import org.apache.flink.streaming.api.functions.sink.filesystem.bucketassigners.SimpleVersionedStringSerializer;
import org.apache.flink.util.function.SerializableFunction;

/**
 * Puts each row into the Hive-style folder of the UTC hour of its own timestamp: {@code
 * dt=YYYY-MM-DD/hour=HH}. The timestamp is a field of the row (event time), never the time of
 * writing, so a late or re-read record always lands in the same folder.
 */
public final class HourBucketAssigner<T> implements BucketAssigner<T, String> {

    private static final long serialVersionUID = 1L;

    private static final DateTimeFormatter FORMAT =
            DateTimeFormatter.ofPattern("'dt='yyyy-MM-dd'/hour='HH").withZone(ZoneOffset.UTC);

    private final SerializableFunction<T, Long> timestampMs;

    /**
     * @param timestampMs the row's timestamp in epoch milliseconds
     */
    public HourBucketAssigner(SerializableFunction<T, Long> timestampMs) {
        this.timestampMs = timestampMs;
    }

    @Override
    public String getBucketId(T element, Context context) {
        return bucketOf(timestampMs.apply(element));
    }

    /** {@code dt=YYYY-MM-DD/hour=HH} (UTC) of an epoch-millisecond timestamp. */
    public static String bucketOf(long epochMs) {
        return FORMAT.format(Instant.ofEpochMilli(epochMs));
    }

    @Override
    public SimpleVersionedSerializer<String> getSerializer() {
        return SimpleVersionedStringSerializer.INSTANCE;
    }

    @Override
    public String toString() {
        return "HourBucketAssigner{dt=/hour= UTC}";
    }
}
