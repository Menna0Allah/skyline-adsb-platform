package skyline.adsb.archive;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.TreeSet;
import java.util.stream.Stream;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.core.execution.CheckpointingMode;
import org.apache.flink.runtime.testutils.MiniClusterResourceConfiguration;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.test.junit5.MiniClusterExtension;
import org.apache.parquet.example.data.Group;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.api.io.TempDir;
import skyline.adsb.archive.model.RawRecord;

/**
 * The whole archive graph on a Flink MiniCluster with checkpoints: fixture records in, Parquet
 * files out. Checks folders, counts, that nothing stays "in progress", that every Kafka record is
 * written exactly once, and that a second run writes exactly the same rows.
 */
class ArchiveMiniClusterTest {

    @RegisterExtension
    static final MiniClusterExtension MINI_CLUSTER =
            new MiniClusterExtension(
                    new MiniClusterResourceConfiguration.Builder()
                            .setNumberTaskManagers(1)
                            .setNumberSlotsPerTaskManager(2)
                            .build());

    @TempDir Path dir;

    /** 4 valid fixtures + 1 exact duplicate (other offset) + 8 schema violations + 2 broken. */
    private static List<RawRecord> input() {
        List<RawRecord> in = new ArrayList<>();
        long offset = 0;
        List<String> valid = TestRecords.validLines();
        for (String line : valid) {
            in.add(TestRecords.record((int) (offset % 6), offset++, line));
        }
        // Same event delivered twice by Kafka: the raw zone keeps both (Spark clean dedupes).
        in.add(TestRecords.record(5, offset++, valid.get(0)));
        long kafkaTs = TestRecords.eventTs(valid.get(0)) + 1_000;
        for (String line : TestRecords.invalidLines()) {
            in.add(new RawRecord((int) (offset % 6), offset++, kafkaTs, line));
        }
        in.add(new RawRecord(0, offset++, kafkaTs, "not json {"));
        in.add(new RawRecord(1, offset, kafkaTs, null));
        return in;
    }

    private static void run(Path out) throws Exception {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(2);
        env.enableCheckpointing(100, CheckpointingMode.EXACTLY_ONCE);
        DataStream<RawRecord> raw =
                env.fromData(TypeInformation.of(RawRecord.class), input().toArray(RawRecord[]::new))
                        .assignTimestampsAndWatermarks(WatermarkStrategy.noWatermarks());
        ArchivePipeline.sinkTo(
                ArchivePipeline.build(raw),
                out.resolve("live").toUri().toString(),
                out.resolve("live_invalid").toUri().toString());
        env.execute("archive-test");
    }

    @Test
    void writesPartitionedParquetExactlyOnce() throws Exception {
        run(dir);

        List<Path> liveFiles = files(dir.resolve("live"));
        List<Path> invalidFiles = files(dir.resolve("live_invalid"));

        // Only finished files: no hidden in-progress or pending files left behind.
        assertThat(hidden(dir)).isEmpty();
        assertThat(liveFiles)
                .isNotEmpty()
                .allSatisfy(
                        p -> assertThat(p.getFileName().toString()).matches("part-.*\\.parquet"));

        // Folders are the UTC hours of event_ts.
        Set<String> expectedBuckets = new TreeSet<>();
        for (String line : TestRecords.validLines()) {
            expectedBuckets.add(HourBucketAssigner.bucketOf(TestRecords.eventTs(line)));
        }
        assertThat(buckets(dir.resolve("live"), liveFiles)).isEqualTo(expectedBuckets);

        // Every row sits in the folder of its own event_ts.
        List<Group> live = new ArrayList<>();
        for (Path f : liveFiles) {
            String bucket =
                    dir.resolve("live").relativize(f.getParent()).toString().replace('\\', '/');
            for (Group g : ParquetFiles.rows(f)) {
                assertThat(HourBucketAssigner.bucketOf(g.getLong("event_ts", 0))).isEqualTo(bucket);
                live.add(g);
            }
        }
        List<Group> invalid = new ArrayList<>();
        for (Path f : invalidFiles) {
            invalid.addAll(ParquetFiles.rows(f));
        }

        // 4 valid + 1 duplicate delivery; 8 schema violations + 2 parse errors.
        assertThat(live).hasSize(5);
        assertThat(invalid).hasSize(10);
        assertThat(invalid.stream().map(g -> g.getString("error_reason", 0)))
                .containsOnly("schema_violation", "parse_error");

        // Exactly once: each Kafka record (partition, offset) appears once over both outputs.
        Set<String> coordinates = new HashSet<>();
        for (Group g : live) {
            coordinates.add(
                    g.getInteger("kafka_partition", 0) + "@" + g.getLong("kafka_offset", 0));
        }
        for (Group g : invalid) {
            coordinates.add(
                    g.getInteger("kafka_partition", 0) + "@" + g.getLong("kafka_offset", 0));
        }
        assertThat(coordinates).hasSize(input().size());
    }

    @Test
    void secondRunWritesTheSameRows() throws Exception {
        run(dir.resolve("a"));
        run(dir.resolve("b"));
        assertThat(allRows(dir.resolve("b"))).isEqualTo(allRows(dir.resolve("a")));
    }

    // --- helpers ---

    private static List<Path> files(Path root) throws IOException {
        if (!Files.exists(root)) {
            return List.of();
        }
        try (Stream<Path> s = Files.walk(root)) {
            return s.filter(Files::isRegularFile)
                    .filter(p -> !p.getFileName().toString().startsWith("."))
                    .filter(p -> !p.getFileName().toString().endsWith(".crc"))
                    .sorted()
                    .toList();
        }
    }

    private static List<Path> hidden(Path root) throws IOException {
        try (Stream<Path> s = Files.walk(root)) {
            return s.filter(Files::isRegularFile)
                    .filter(p -> p.getFileName().toString().startsWith("."))
                    .toList();
        }
    }

    private static Set<String> buckets(Path root, List<Path> files) {
        Set<String> out = new TreeSet<>();
        for (Path f : files) {
            out.add(root.relativize(f.getParent()).toString().replace('\\', '/'));
        }
        return out;
    }

    /** Every row as text with its folder, sorted: comparable across runs. */
    private static List<String> allRows(Path root) throws IOException {
        List<String> out = new ArrayList<>();
        for (Path f : files(root)) {
            String folder = root.relativize(f.getParent()).toString().replace('\\', '/');
            for (Group g : ParquetFiles.rows(f)) {
                out.add(folder + " " + g.toString().replace('\n', ' '));
            }
        }
        out.sort(null);
        return out;
    }
}
