package skyline.adsb.archive;

import java.io.Serializable;
import java.time.Duration;
import java.util.HashMap;
import java.util.Map;
import java.util.TreeMap;
import skyline.adsb.common.config.JobArgs;

/**
 * Settings of the archive job, resolved by {@link JobArgs}: program argument, else environment
 * variable, else default. {@code make submit-archive} passes them as arguments.
 */
public final class ArchiveConfig implements Serializable {

    private static final long serialVersionUID = 1L;

    /** Values of {@code starting-offsets}: where a job with no committed offsets starts. */
    public static final String EARLIEST = "earliest";

    public static final String LATEST = "latest";

    /** Argument name → environment variable name. */
    private static final Map<String, String> ENV =
            Map.ofEntries(
                    Map.entry("kafka-bootstrap", "KAFKA_BOOTSTRAP_SERVERS"),
                    Map.entry("topic-raw", "KAFKA_TOPIC_RAW"),
                    Map.entry("output-path", "ARCHIVE_OUTPUT_PATH"),
                    Map.entry("invalid-path", "ARCHIVE_INVALID_PATH"),
                    Map.entry("checkpoint-interval-s", "ARCHIVE_CHECKPOINT_INTERVAL_S"),
                    Map.entry("starting-offsets", "ARCHIVE_STARTING_OFFSETS"));

    private static final Map<String, String> DEFAULTS =
            Map.ofEntries(
                    Map.entry("kafka-bootstrap", "kafka:9092"),
                    Map.entry("topic-raw", "adsb.positions.raw"),
                    Map.entry("group-id", ArchiveJob.JOB_NAME),
                    Map.entry("output-path", "hdfs://namenode:8020/data/raw/live"),
                    Map.entry("invalid-path", "hdfs://namenode:8020/data/raw/live_invalid"),
                    // Parquet files are finished on every checkpoint: this is the file roll
                    // interval.
                    Map.entry("checkpoint-interval-s", "300"),
                    Map.entry("starting-offsets", EARLIEST));

    private final Map<String, String> values;

    private ArchiveConfig(Map<String, String> values) {
        this.values = values;
    }

    public static ArchiveConfig from(String[] args, Map<String, String> env) {
        return new ArchiveConfig(JobArgs.resolve(args, env, ENV, DEFAULTS));
    }

    /** For tests: defaults plus the given overrides. */
    public static ArchiveConfig of(Map<String, String> overrides) {
        Map<String, String> v = new HashMap<>(DEFAULTS);
        v.putAll(overrides);
        return new ArchiveConfig(v);
    }

    public String get(String name) {
        String value = values.get(name);
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException(
                    "Missing setting --"
                            + name
                            + (ENV.containsKey(name) ? " / " + ENV.get(name) : ""));
        }
        return value;
    }

    public Duration checkpointInterval() {
        long s = Long.parseLong(get("checkpoint-interval-s").trim());
        if (s < 10) {
            throw new IllegalArgumentException("checkpoint-interval-s must be >= 10, got " + s);
        }
        return Duration.ofSeconds(s);
    }

    /** True: start at the oldest retained record when the group has no committed offsets. */
    public boolean startAtEarliest() {
        String v = get("starting-offsets").trim();
        if (EARLIEST.equals(v)) {
            return true;
        }
        if (LATEST.equals(v)) {
            return false;
        }
        throw new IllegalArgumentException(
                "starting-offsets must be " + EARLIEST + " or " + LATEST + ", got " + v);
    }

    @Override
    public String toString() {
        return "ArchiveConfig" + new TreeMap<>(values);
    }
}
