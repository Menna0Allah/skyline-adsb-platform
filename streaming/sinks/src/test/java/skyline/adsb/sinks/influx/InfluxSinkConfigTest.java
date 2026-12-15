package skyline.adsb.sinks.influx;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.time.Duration;
import org.junit.jupiter.api.Test;

class InfluxSinkConfigTest {

    static InfluxSinkConfig.Builder base() {
        return InfluxSinkConfig.builder()
                .url("http://influxdb:8086")
                .org("adsb")
                .bucket("adsb_live")
                .token("secret-token");
    }

    @Test
    void defaultsFollowTheArchitecture() {
        InfluxSinkConfig c = base().build();
        assertThat(c.batchSize()).isEqualTo(5_000);
        assertThat(c.flushIntervalMs()).isEqualTo(1_000);
        assertThat(c.maxInFlight()).isEqualTo(1);
        assertThat(c.maxRetries()).isEqualTo(5);
    }

    @Test
    void exponentialBackoffIsCapped() {
        InfluxSinkConfig c =
                base().initialBackoff(Duration.ofMillis(500))
                        .maxBackoff(Duration.ofSeconds(3))
                        .build();
        assertThat(c.backoffMs(1)).isEqualTo(500);
        assertThat(c.backoffMs(2)).isEqualTo(1_000);
        assertThat(c.backoffMs(3)).isEqualTo(2_000);
        assertThat(c.backoffMs(4)).isEqualTo(3_000);
        assertThat(c.backoffMs(60)).isEqualTo(3_000);
    }

    @Test
    void toStringHidesTheToken() {
        assertThat(base().build().toString()).doesNotContain("secret-token").contains("token=***");
    }

    @Test
    void validates() {
        assertThatThrownBy(() -> base().token(" ").build())
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("token");
        assertThatThrownBy(() -> base().batchSize(0).build())
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> base().maxRetries(-1).build())
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void errorClasses() {
        assertThat(new InfluxWriteException(0, "timeout", null).isRetryable()).isTrue();
        assertThat(new InfluxWriteException(429, "slow down", null).isRetryable()).isTrue();
        assertThat(new InfluxWriteException(503, "unavailable", null).isRetryable()).isTrue();
        assertThat(new InfluxWriteException(400, "bad line", null).isBadData()).isTrue();
        assertThat(new InfluxWriteException(422, "too old", null).isBadData()).isTrue();
        InfluxWriteException auth = new InfluxWriteException(401, "unauthorized", null);
        assertThat(auth.isRetryable() || auth.isBadData()).isFalse();
    }
}
