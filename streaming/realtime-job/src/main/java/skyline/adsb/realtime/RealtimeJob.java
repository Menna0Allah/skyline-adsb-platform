package skyline.adsb.realtime;

import java.time.Duration;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.core.execution.CheckpointingMode;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.kafka.clients.consumer.OffsetResetStrategy;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import skyline.adsb.realtime.output.KafkaSinks;
import skyline.adsb.sinks.hbase.HBaseSink;
import skyline.adsb.sinks.hbase.HBaseSinkConfig;
import skyline.adsb.sinks.influx.InfluxSink;
import skyline.adsb.sinks.influx.InfluxSinkConfig;

/**
 * Flink job 1 "realtime-metrics" (ARCHITECTURE §3.3): Kafka {@code adsb.positions.raw} → {@link
 * Pipeline} → InfluxDB {@code adsb_live}, Kafka {@code adsb.alerts} (exactly-once), {@code
 * adsb.positions.dlq} and HBase {@code adsb:aircraft} / {@code adsb:flights} (ADR-0011).
 *
 * <p>Settings: see {@link JobConfig}. State backend, checkpoint storage and retention come from the
 * Flink configuration used at submit time (task 3.6); the checkpoint interval and mode are set here
 * because exactly-once alerts depend on them.
 */
public final class RealtimeJob {

    /** Job name shown in the Flink and YARN UIs; also the Kafka consumer group. */
    public static final String JOB_NAME = "realtime-metrics";

    private static final Logger LOG = LoggerFactory.getLogger(RealtimeJob.class);

    private RealtimeJob() {}

    // OffsetResetStrategy is deprecated in kafka-clients 4.x, but the connector's
    // OffsetsInitializer.committedOffsets(...) still takes it (connector 5.1.0-2.2).
    @SuppressWarnings("deprecation")
    public static void main(String[] args) throws Exception {
        JobConfig cfg = JobConfig.from(args, System.getenv());
        LOG.info("Starting {} with {}", JOB_NAME, cfg);

        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.enableCheckpointing(
                cfg.seconds("checkpoint-interval-s").toMillis(), CheckpointingMode.EXACTLY_ONCE);
        env.getCheckpointConfig().setMinPauseBetweenCheckpoints(10_000);

        String bootstrap = cfg.get("kafka-bootstrap");
        KafkaSource<String> source =
                KafkaSource.<String>builder()
                        .setBootstrapServers(bootstrap)
                        .setTopics(cfg.get("topic-raw"))
                        .setGroupId(cfg.get("group-id"))
                        // First start: begin at the end of the topic (older events would only be
                        // rejected as out_of_time_window). Afterwards: committed offsets.
                        .setStartingOffsets(
                                OffsetsInitializer.committedOffsets(OffsetResetStrategy.LATEST))
                        .setValueOnlyDeserializer(new SimpleStringSchema())
                        .setProperty("partition.discovery.interval.ms", "60000")
                        .build();

        DataStream<String> raw =
                env.fromSource(source, WatermarkStrategy.noWatermarks(), "kafka-positions-raw")
                        .uid("kafka-positions-raw");

        Pipeline.Outputs out = Pipeline.build(raw, cfg);

        out.alerts()
                .sinkTo(
                        KafkaSinks.alerts(
                                bootstrap,
                                cfg.get("topic-alerts"),
                                JOB_NAME + "-alerts",
                                Duration.ofMinutes(cfg.getLong("alerts-transaction-timeout-min"))))
                .name("kafka-alerts")
                .uid("kafka-alerts");
        out.dlq()
                .sinkTo(KafkaSinks.dlq(bootstrap, cfg.get("topic-dlq")))
                .name("kafka-dlq")
                .uid("kafka-dlq");

        InfluxSinkConfig influx =
                InfluxSinkConfig.builder()
                        .url(cfg.get("influx-url"))
                        .org(cfg.get("influx-org"))
                        .bucket(cfg.get("influx-bucket"))
                        .token(cfg.get("influx-token"))
                        .build();
        out.influxLines()
                .sinkTo(new InfluxSink<String>(influx, line -> line))
                .name("influxdb-" + influx.bucket())
                .uid("influxdb-live");

        HBaseSinkConfig hbase =
                HBaseSinkConfig.builder()
                        .bootstrapServers(cfg.get("hbase-bootstrap"))
                        .flushInterval(Duration.ofMillis(cfg.getLong("hbase-flush-interval-ms")))
                        .build();
        out.hbaseRows().sinkTo(new HBaseSink(hbase)).name("hbase").uid("hbase");

        env.execute(JOB_NAME);
    }
}
