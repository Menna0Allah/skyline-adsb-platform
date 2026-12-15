package skyline.adsb.realtime;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.time.Duration;
import java.util.Map;
import org.junit.jupiter.api.Test;

class JobConfigTest {

    @Test
    void defaults() {
        JobConfig c = JobConfig.from(new String[0], Map.of());
        assertThat(c.get("kafka-bootstrap")).isEqualTo("kafka:9092");
        assertThat(c.get("group-id")).isEqualTo("realtime-metrics");
        assertThat(c.windowSize()).isEqualTo(Duration.ofSeconds(60));
        assertThat(c.windowSlide()).isEqualTo(Duration.ofSeconds(15));
        assertThat(c.seconds("watermark-ooo-s")).isEqualTo(Duration.ofSeconds(60));
        assertThat(c.getLong("near-duplicate-ms")).isEqualTo(2_000);
    }

    @Test
    void envOverridesDefaultsAndArgsOverrideEnv() {
        JobConfig c =
                JobConfig.from(
                        new String[] {"--window-slide-s", "10", "--influx-url=http://x:1"},
                        Map.of(
                                "WINDOW_SLIDE_S", "30",
                                "WATERMARK_OUT_OF_ORDERNESS_S", "20",
                                "INFLUXDB_URL", "http://env:8086"));
        assertThat(c.windowSlide()).isEqualTo(Duration.ofSeconds(10));
        assertThat(c.seconds("watermark-ooo-s")).isEqualTo(Duration.ofSeconds(20));
        assertThat(c.get("influx-url")).isEqualTo("http://x:1");
    }

    @Test
    void missingTokenNamesTheVariable() {
        JobConfig c = JobConfig.from(new String[0], Map.of());
        assertThatThrownBy(() -> c.get("influx-token"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("--influx-token")
                .hasMessageContaining("INFLUXDB_TOKEN");
    }

    @Test
    void tokenIsHidden() {
        JobConfig c = JobConfig.from(new String[] {"--influx-token", "s3cret"}, Map.of());
        assertThat(c.get("influx-token")).isEqualTo("s3cret");
        assertThat(c.toString()).doesNotContain("s3cret").contains("influx-token=***");
    }

    @Test
    void badArguments() {
        assertThatThrownBy(() -> JobConfig.from(new String[] {"oops"}, Map.of()))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> JobConfig.from(new String[] {"--parallelism"}, Map.of()))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("--parallelism");
    }
}
