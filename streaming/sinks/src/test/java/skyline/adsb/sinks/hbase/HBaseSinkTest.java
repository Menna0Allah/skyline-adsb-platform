package skyline.adsb.sinks.hbase;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.stream.IntStream;
import org.apache.flink.metrics.groups.UnregisteredMetricsGroup;
import org.apache.flink.runtime.testutils.MiniClusterResourceConfiguration;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.test.junit5.MiniClusterExtension;
import org.apache.hadoop.hbase.Cell;
import org.apache.hadoop.hbase.CellUtil;
import org.apache.hadoop.hbase.client.Mutation;
import org.apache.hadoop.hbase.client.Put;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

/** HBase sink: row → Put conversion, config, and the writer with an in-memory client. */
class HBaseSinkTest {

    @RegisterExtension
    static final MiniClusterExtension MINI_CLUSTER =
            new MiniClusterExtension(
                    new MiniClusterResourceConfiguration.Builder()
                            .setNumberTaskManagers(1)
                            .setNumberSlotsPerTaskManager(2)
                            .build());

    private static final long TS = 1_797_300_000_000L;

    /** Writes and flushes seen by every {@link FakeClient} (same JVM as the MiniCluster). */
    static final List<String> MUTATIONS = Collections.synchronizedList(new ArrayList<>());

    static final List<String> FLUSHES = Collections.synchronizedList(new ArrayList<>());

    static final class FakeClient implements HBaseClient {
        private final List<String> buffered = new ArrayList<>();
        IOException failOnFlush;

        @Override
        public void mutate(String table, Mutation mutation) {
            buffered.add(table + "/" + new String(mutation.getRow(), StandardCharsets.UTF_8));
        }

        @Override
        public void flush() throws IOException {
            if (failOnFlush != null) {
                throw failOnFlush;
            }
            MUTATIONS.addAll(buffered);
            FLUSHES.add("flush:" + buffered.size());
            buffered.clear();
        }

        @Override
        public void close() {}
    }

    @BeforeEach
    void reset() {
        MUTATIONS.clear();
        FLUSHES.clear();
    }

    static HBaseSinkConfig config() {
        return HBaseSinkConfig.builder().bootstrapServers("hbase-master:16000").build();
    }

    static HBaseRow row(String key) {
        return new HBaseRow("adsb:aircraft", key, TS)
                .cell("s", "lat", 30.05)
                .cell("s", "callsign", "MSR777")
                .cell("s", "squawk", null);
    }

    // --- Puts ------------------------------------------------------------------------------------

    @Test
    void putHasEveryCellAtTheRowTimestamp() {
        Put put = Puts.toPut(row("4b1814"));

        assertThat(new String(put.getRow(), StandardCharsets.UTF_8)).isEqualTo("4b1814");
        assertThat(put.getTimestamp()).isEqualTo(TS);
        List<Cell> cells = put.getFamilyCellMap().values().stream().flatMap(List::stream).toList();
        assertThat(cells).hasSize(2); // the null squawk was skipped
        assertThat(cells).allSatisfy(c -> assertThat(c.getTimestamp()).isEqualTo(TS));
        assertThat(
                        cells.stream()
                                .map(
                                        c ->
                                                new String(CellUtil.cloneFamily(c))
                                                        + ":"
                                                        + new String(CellUtil.cloneQualifier(c))
                                                        + "="
                                                        + new String(CellUtil.cloneValue(c))))
                .containsExactlyInAnyOrder("s:lat=30.05", "s:callsign=MSR777");
    }

    @Test
    void invalidRowsAreRejected() {
        assertThatThrownBy(() -> Puts.toPut(new HBaseRow("adsb:aircraft", "x", TS)))
                .hasMessageContaining("without cells");
        assertThatThrownBy(() -> Puts.toPut(new HBaseRow(null, "x", TS).cell("s", "a", 1)))
                .hasMessageContaining("without table");
        HBaseRow bad = new HBaseRow("adsb:aircraft", "x", TS);
        bad.cells.put("nofamily", "1");
        assertThatThrownBy(() -> Puts.toPut(bad)).hasMessageContaining("family:qualifier");
    }

    @Test
    void sameRowSameEquality() {
        assertThat(row("a")).isEqualTo(row("a")).hasSameHashCodeAs(row("a"));
        assertThat(row("a")).isNotEqualTo(row("b"));
    }

    // --- config ----------------------------------------------------------------------------------

    @Test
    void configUsesTheRpcRegistryAndShortTimeouts() {
        HBaseSinkConfig c =
                HBaseSinkConfig.builder()
                        .bootstrapServers(" hbase-master:16000 ")
                        .operationTimeout(Duration.ofSeconds(30))
                        .build();

        assertThat(c.clientProperties())
                .containsEntry(
                        "hbase.client.registry.impl",
                        "org.apache.hadoop.hbase.client.RpcConnectionRegistry")
                .containsEntry("hbase.client.bootstrap.servers", "hbase-master:16000")
                .containsEntry("hbase.client.operation.timeout", "30000")
                .containsEntry("hbase.rpc.timeout", "10000")
                .containsEntry("hbase.client.retries.number", "5");
        assertThat(c.flushIntervalMs()).isEqualTo(1000);
        assertThat(c.writeBufferBytes()).isEqualTo(2L * 1024 * 1024);
    }

    @Test
    void configRejectsMissingOrBadValues() {
        assertThatThrownBy(() -> HBaseSinkConfig.builder().build())
                .hasMessageContaining("bootstrapServers");
        assertThatThrownBy(
                        () ->
                                HBaseSinkConfig.builder()
                                        .bootstrapServers("h:1")
                                        .flushInterval(Duration.ZERO)
                                        .build())
                .hasMessageContaining("flushInterval");
    }

    // --- writer ----------------------------------------------------------------------------------

    @Test
    void writerSendsRowsOnFlushAndFailsLoudly() throws Exception {
        FakeClient client = new FakeClient();
        HBaseSink.Writer w =
                new HBaseSink.Writer(
                        client, UnregisteredMetricsGroup.createSinkWriterMetricGroup());

        w.write(row("aaa111"), null);
        w.write(row("bbb222"), null);
        assertThat(MUTATIONS).isEmpty(); // buffered until a flush
        w.flush(false); // = before a checkpoint
        assertThat(MUTATIONS).containsExactly("adsb:aircraft/aaa111", "adsb:aircraft/bbb222");

        assertThatThrownBy(() -> w.write(new HBaseRow("adsb:aircraft", "x", TS), null))
                .isInstanceOf(IOException.class)
                .hasMessageContaining("Invalid HBase row");

        client.failOnFlush = new IOException("region server down");
        w.write(row("ccc333"), null);
        assertThatThrownBy(() -> w.flush(false)).hasMessage("region server down");
    }

    @Test
    void insideAJobEveryRowIsWrittenAndFlushedAtTheEnd() throws Exception {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(2);

        List<HBaseRow> rows =
                IntStream.range(0, 20).mapToObj(i -> row(String.format("%06x", i))).toList();
        env.fromData(rows)
                .sinkTo(new HBaseSink(config(), cfg -> new FakeClient()))
                .name("hbase-test");
        env.execute("hbase-sink-test");

        assertThat(MUTATIONS).hasSize(20).doesNotHaveDuplicates();
        assertThat(MUTATIONS).contains("adsb:aircraft/000013");
        assertThat(FLUSHES).isNotEmpty(); // end of input flushes what is buffered
    }
}
