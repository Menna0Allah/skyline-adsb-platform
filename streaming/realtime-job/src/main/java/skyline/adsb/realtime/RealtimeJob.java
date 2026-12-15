package skyline.adsb.realtime;

/**
 * Flink job 1 "realtime-metrics": Kafka {@code adsb.positions.raw} → validate, dedupe, enrich,
 * windows, alerts → InfluxDB, Kafka {@code adsb.alerts} / {@code adsb.positions.dlq}.
 *
 * <p>Skeleton from task 3.1; the pipeline is wired in task 3.3 (ARCHITECTURE §3.3).
 */
public final class RealtimeJob {

    /** Job name shown in the Flink and YARN UIs; also the Kafka consumer group. */
    public static final String JOB_NAME = "realtime-metrics";

    private RealtimeJob() {}

    public static void main(String[] args) {
        throw new UnsupportedOperationException(JOB_NAME + ": pipeline is wired in task 3.3");
    }
}
