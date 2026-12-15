package skyline.adsb.realtime;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.ArrayList;
import java.util.List;
import org.apache.flink.runtime.testutils.MiniClusterResourceConfiguration;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.test.junit5.MiniClusterExtension;
import org.apache.flink.util.CloseableIterator;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

/**
 * Proves the test setup works: a real Flink MiniCluster starts on Java 17 and runs a pipeline. The
 * full job test (fixtures with duplicates, late and invalid events) comes in task 3.9.
 */
class MiniClusterSmokeTest {

    @RegisterExtension
    static final MiniClusterExtension MINI_CLUSTER =
            new MiniClusterExtension(
                    new MiniClusterResourceConfiguration.Builder()
                            .setNumberTaskManagers(1)
                            .setNumberSlotsPerTaskManager(2)
                            .build());

    @Test
    void runsASimplePipeline() throws Exception {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(2);

        List<Integer> out = new ArrayList<>();
        try (CloseableIterator<Integer> it =
                env.fromData(1, 2, 3).map(x -> x * 2).returns(Integer.class).executeAndCollect()) {
            it.forEachRemaining(out::add);
        }

        assertThat(out).containsExactlyInAnyOrder(2, 4, 6);
    }
}
