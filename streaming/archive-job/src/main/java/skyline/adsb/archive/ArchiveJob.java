package skyline.adsb.archive;

/**
 * Flink job 2 "hdfs-archiver": Kafka {@code adsb.positions.raw} → Parquet on HDFS, partitioned
 * {@code dt=/hour=} (ARCHITECTURE §3.4).
 *
 * <p>Skeleton from task 3.1; implemented in Phase 5 (task 5.1).
 */
public final class ArchiveJob {

    /** Job name shown in the Flink and YARN UIs; also the Kafka consumer group. */
    public static final String JOB_NAME = "hdfs-archiver";

    private ArchiveJob() {}

    public static void main(String[] args) {
        throw new UnsupportedOperationException(JOB_NAME + ": implemented in Phase 5");
    }
}
