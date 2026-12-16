package skyline.adsb.archive;

import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.core.execution.CheckpointingMode;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.kafka.clients.consumer.OffsetResetStrategy;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import skyline.adsb.archive.model.RawRecord;

/**
 * Flink job 2 "hdfs-archiver" (ARCHITECTURE §3.4): Kafka {@code adsb.positions.raw} → validate →
 * Parquet on HDFS, {@code /data/raw/live/dt=YYYY-MM-DD/hour=HH/} by {@code event_ts}; rejected
 * records to {@code /data/raw/live_invalid/}. Exactly-once (see {@link ArchivePipeline}).
 *
 * <p>Settings: see {@link ArchiveConfig}. Memory and parallelism come from {@code make
 * submit-archive}.
 */
public final class ArchiveJob {

    /** Job name shown in the Flink and YARN UIs; also the Kafka consumer group. */
    public static final String JOB_NAME = "hdfs-archiver";

    private static final Logger LOG = LoggerFactory.getLogger(ArchiveJob.class);

    private ArchiveJob() {}

    // OffsetResetStrategy is deprecated in kafka-clients 4.x, but the connector's
    // OffsetsInitializer.committedOffsets(...) still takes it (connector 5.1.0-2.2).
    @SuppressWarnings("deprecation")
    public static void main(String[] args) throws Exception {
        ArchiveConfig cfg = ArchiveConfig.from(args, System.getenv());
        LOG.info("Starting {} with {}", JOB_NAME, cfg);

        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.enableCheckpointing(
                cfg.checkpointInterval().toMillis(), CheckpointingMode.EXACTLY_ONCE);
        env.getCheckpointConfig().setMinPauseBetweenCheckpoints(30_000);

        KafkaSource<RawRecord> source =
                KafkaSource.<RawRecord>builder()
                        .setBootstrapServers(cfg.get("kafka-bootstrap"))
                        .setTopics(cfg.get("topic-raw"))
                        .setGroupId(cfg.get("group-id"))
                        // First start: the whole retained topic by default (the archive should be
                        // complete). Afterwards: the offsets of the last checkpoint.
                        .setStartingOffsets(
                                OffsetsInitializer.committedOffsets(
                                        cfg.startAtEarliest()
                                                ? OffsetResetStrategy.EARLIEST
                                                : OffsetResetStrategy.LATEST))
                        .setDeserializer(new RawRecordDeserializer())
                        .setProperty("partition.discovery.interval.ms", "60000")
                        .build();

        DataStream<RawRecord> raw =
                env.fromSource(source, WatermarkStrategy.noWatermarks(), "kafka-positions-raw")
                        .uid("kafka-positions-raw");

        ArchivePipeline.sinkTo(
                ArchivePipeline.build(raw), cfg.get("output-path"), cfg.get("invalid-path"));

        env.execute(JOB_NAME);
    }
}
