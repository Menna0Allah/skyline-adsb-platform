package skyline.adsb.sinks.influx;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.stream.IntStream;
import org.apache.flink.runtime.testutils.MiniClusterResourceConfiguration;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.test.junit5.MiniClusterExtension;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

/** The whole sink inside a real Flink job, with an in-memory client instead of HTTP. */
class InfluxSinkMiniClusterTest {

    @RegisterExtension
    static final MiniClusterExtension MINI_CLUSTER =
            new MiniClusterExtension(
                    new MiniClusterResourceConfiguration.Builder()
                            .setNumberTaskManagers(1)
                            .setNumberSlotsPerTaskManager(2)
                            .build());

    /** Shared by the sink instances that run inside the MiniCluster (same JVM). */
    static final List<String> WRITTEN = Collections.synchronizedList(new ArrayList<>());

    static final class CollectingClient implements InfluxWriteClient {
        @Override
        public void write(List<String> lines) {
            WRITTEN.addAll(lines);
        }

        @Override
        public void close() {}
    }

    @BeforeEach
    void reset() {
        WRITTEN.clear();
    }

    @Test
    void writesEveryPointOnceAndSkipsNulls() throws Exception {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(2);

        List<Integer> input = IntStream.range(0, 23).boxed().toList();
        InfluxSinkConfig config = InfluxSinkConfigTest.base().batchSize(5).build();

        env.fromData(input)
                .sinkTo(
                        new InfluxSink<Integer>(
                                config,
                                i ->
                                        i % 10 == 9
                                                ? null // skipped by the converter
                                                : LineProtocol.measurement("test")
                                                        .tag("parity", i % 2 == 0 ? "even" : "odd")
                                                        .field("value", i)
                                                        .timestampMs(1_797_300_000_000L + i)
                                                        .build(),
                                cfg -> new CollectingClient()))
                .name("influx-test");
        env.execute("influx-sink-test");

        assertThat(WRITTEN).hasSize(21).doesNotHaveDuplicates();
        assertThat(WRITTEN).contains("test,parity=even value=0i 1797300000000");
        assertThat(WRITTEN).noneMatch(l -> l.contains("value=9i") || l.contains("value=19i"));
    }
}
