package skyline.adsb.realtime;

import java.io.Serializable;
import java.time.Duration;
import java.util.HashMap;
import java.util.Map;

/**
 * Settings of the realtime job. Each value comes from a program argument ({@code --name value} or
 * {@code --name=value}), else from an environment variable, else a default. On YARN the job runs in
 * a container without the client's environment, so {@code make submit-realtime} passes them as
 * arguments (task 3.6). {@link #toString()} hides the InfluxDB token.
 */
public final class JobConfig implements Serializable {

    private static final long serialVersionUID = 1L;

    private final Map<String, String> values;

    private JobConfig(Map<String, String> values) {
        this.values = values;
    }

    /** Argument name → environment variable name. */
    private static final Map<String, String> ENV =
            Map.ofEntries(
                    Map.entry("kafka-bootstrap", "KAFKA_BOOTSTRAP_SERVERS"),
                    Map.entry("topic-raw", "KAFKA_TOPIC_RAW"),
                    Map.entry("topic-dlq", "KAFKA_TOPIC_DLQ"),
                    Map.entry("topic-alerts", "KAFKA_TOPIC_ALERTS"),
                    Map.entry("influx-url", "INFLUXDB_URL"),
                    Map.entry("influx-org", "INFLUXDB_ORG"),
                    Map.entry("influx-bucket", "INFLUXDB_BUCKET_LIVE"),
                    Map.entry("influx-token", "INFLUXDB_TOKEN"),
                    Map.entry("reference-data-dir", "REFERENCE_DATA_DIR"),
                    Map.entry("window-size-s", "WINDOW_SIZE_S"),
                    Map.entry("window-slide-s", "WINDOW_SLIDE_S"),
                    Map.entry("watermark-ooo-s", "WATERMARK_OUT_OF_ORDERNESS_S"),
                    Map.entry("hbase-bootstrap", "HBASE_BOOTSTRAP_SERVERS"),
                    Map.entry("hbase-table-aircraft", "HBASE_TABLE_AIRCRAFT"),
                    Map.entry("hbase-table-flights", "HBASE_TABLE_FLIGHTS"));

    private static final Map<String, String> DEFAULTS =
            Map.ofEntries(
                    Map.entry("kafka-bootstrap", "kafka:9092"),
                    Map.entry("topic-raw", "adsb.positions.raw"),
                    Map.entry("topic-dlq", "adsb.positions.dlq"),
                    Map.entry("topic-alerts", "adsb.alerts"),
                    Map.entry("group-id", "realtime-metrics"),
                    Map.entry("influx-url", "http://influxdb:8086"),
                    Map.entry("influx-org", "adsb"),
                    Map.entry("influx-bucket", "adsb_live"),
                    Map.entry("reference-data-dir", "reference-data"),
                    Map.entry("window-size-s", "60"),
                    Map.entry("window-slide-s", "15"),
                    Map.entry("watermark-ooo-s", "60"),
                    Map.entry("idleness-s", "30"),
                    Map.entry("checkpoint-interval-s", "60"),
                    Map.entry("dedupe-ttl-min", "30"),
                    Map.entry("near-duplicate-ms", "2000"),
                    Map.entry("position-interval-s", "5"),
                    Map.entry("airport-radius-km", "15"),
                    Map.entry("ingest-window-s", "15"),
                    Map.entry("alerts-transaction-timeout-min", "15"),
                    Map.entry("hbase-bootstrap", "hbase-master:16000"),
                    Map.entry("hbase-table-aircraft", "adsb:aircraft"),
                    Map.entry("hbase-table-flights", "adsb:flights"),
                    Map.entry("hbase-state-interval-s", "10"),
                    Map.entry("hbase-state-ttl-h", "26"),
                    Map.entry("hbase-flush-interval-ms", "1000"),
                    Map.entry("flight-gap-min", "20"),
                    Map.entry("flight-update-interval-s", "60"));

    public static JobConfig from(String[] args, Map<String, String> env) {
        Map<String, String> v = new HashMap<>(DEFAULTS);
        ENV.forEach(
                (name, var) -> {
                    String value = env.get(var);
                    if (value != null && !value.isBlank()) {
                        v.put(name, value);
                    }
                });
        for (int i = 0; i < args.length; i++) {
            String a = args[i];
            if (!a.startsWith("--")) {
                throw new IllegalArgumentException("Unexpected argument: " + a);
            }
            String name = a.substring(2);
            int eq = name.indexOf('=');
            if (eq >= 0) {
                v.put(name.substring(0, eq), name.substring(eq + 1));
            } else if (i + 1 < args.length) {
                v.put(name, args[++i]);
            } else {
                throw new IllegalArgumentException("Missing value for --" + name);
            }
        }
        return new JobConfig(v);
    }

    /** For tests: defaults plus the given overrides. */
    public static JobConfig of(Map<String, String> overrides) {
        Map<String, String> v = new HashMap<>(DEFAULTS);
        v.putAll(overrides);
        return new JobConfig(v);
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

    public long getLong(String name) {
        return Long.parseLong(get(name).trim());
    }

    public double getDouble(String name) {
        return Double.parseDouble(get(name).trim());
    }

    public Duration seconds(String name) {
        return Duration.ofSeconds(getLong(name));
    }

    public Duration windowSize() {
        return seconds("window-size-s");
    }

    public Duration windowSlide() {
        return seconds("window-slide-s");
    }

    @Override
    public String toString() {
        Map<String, String> shown = new java.util.TreeMap<>(values);
        shown.computeIfPresent("influx-token", (k, t) -> "***");
        return "JobConfig" + shown;
    }
}
