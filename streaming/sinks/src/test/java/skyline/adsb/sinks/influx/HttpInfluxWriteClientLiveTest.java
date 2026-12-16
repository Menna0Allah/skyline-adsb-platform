package skyline.adsb.sinks.influx;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowableOfType;

import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;

/**
 * {@link HttpInfluxWriteClient} against a REAL InfluxDB 2.7 (task 3.7). Skipped unless {@code
 * INFLUX_IT_URL} is set, so {@code make test} stays offline. Run it with {@code make test-influx}
 * after {@code make influx-setup}; it writes a few {@code it_check} points into {@code adsb_live}
 * (they expire with the bucket's 7 day retention).
 *
 * <p>Env: {@code INFLUX_IT_URL}, {@code INFLUX_IT_ORG}, {@code INFLUX_IT_BUCKET}, {@code
 * INFLUX_IT_TOKEN} (write token), {@code INFLUX_IT_READ_TOKEN} (read-only token).
 */
@EnabledIfEnvironmentVariable(named = "INFLUX_IT_URL", matches = ".+")
class HttpInfluxWriteClientLiveTest {

    private static final String URL = System.getenv("INFLUX_IT_URL");
    private static final String ORG = System.getenv("INFLUX_IT_ORG");
    private static final String BUCKET = System.getenv("INFLUX_IT_BUCKET");
    private static final String WRITE_TOKEN = System.getenv("INFLUX_IT_TOKEN");
    private static final String READ_TOKEN = System.getenv("INFLUX_IT_READ_TOKEN");

    private static InfluxSinkConfig config(String url, String token) {
        return InfluxSinkConfig.builder().url(url).org(ORG).bucket(BUCKET).token(token).build();
    }

    private static InfluxWriteException writeFails(InfluxSinkConfig cfg, List<String> lines) {
        try (HttpInfluxWriteClient client = new HttpInfluxWriteClient(cfg)) {
            return catchThrowableOfType(InfluxWriteException.class, () -> client.write(lines));
        }
    }

    /**
     * Points of this run, read back with the read-only token over the plain HTTP query API. (Not
     * the client library's query API: its CSV reader needs a newer commons-io than Flink's test
     * classpath has; the sink itself only writes.)
     */
    private static long countPoints(String run) throws Exception {
        String flux =
                "from(bucket: \""
                        + BUCKET
                        + "\") |> range(start: -1h)"
                        + " |> filter(fn: (r) => r._measurement == \"it_check\" and r.run == \""
                        + run
                        + "\" and r._field == \"value\") |> group() |> keep(columns: [\"_value\"])";
        HttpRequest request =
                HttpRequest.newBuilder(
                                URI.create(
                                        URL
                                                + "/api/v2/query?org="
                                                + URLEncoder.encode(ORG, StandardCharsets.UTF_8)))
                        .header("Authorization", "Token " + READ_TOKEN)
                        .header("Content-Type", "application/vnd.flux")
                        .header("Accept", "application/csv")
                        .POST(HttpRequest.BodyPublishers.ofString(flux))
                        .build();
        HttpResponse<String> response =
                HttpClient.newHttpClient().send(request, HttpResponse.BodyHandlers.ofString());
        assertThat(response.statusCode()).as(response.body()).isEqualTo(200);
        // CSV: one header line, then one line per point (blank lines separate tables)
        long lines = response.body().lines().filter(l -> !l.isBlank()).count();
        return Math.max(0, lines - 1);
    }

    @Test
    void writesAndReSendingOverwrites() throws Exception {
        String run = UUID.randomUUID().toString().substring(0, 8);
        long now = System.currentTimeMillis();
        List<String> lines =
                List.of(
                        "it_check,run=" + run + ",n=1 value=1i " + (now - 2_000),
                        "it_check,run=" + run + ",n=2 value=2i " + (now - 1_000),
                        "it_check,run=" + run + ",n=3 value=3i " + now);

        try (HttpInfluxWriteClient client = new HttpInfluxWriteClient(config(URL, WRITE_TOKEN))) {
            client.write(lines);
            assertThat(countPoints(run)).isEqualTo(3);

            client.write(lines); // a batch re-sent after a restart (at-least-once)
            assertThat(countPoints(run)).isEqualTo(3); // same series + timestamp → overwritten
        }
    }

    @Test
    void malformedLineIsBadData() {
        InfluxWriteException e =
                writeFails(config(URL, WRITE_TOKEN), List.of("it_check,run=bad value="));
        assertThat(e.status()).isEqualTo(400);
        assertThat(e.isBadData()).isTrue();
        assertThat(e.isRetryable()).isFalse();
    }

    @Test
    void wrongTokenIsFatal() {
        InfluxWriteException e =
                writeFails(config(URL, "not-a-token"), List.of("it_check,run=x value=1i"));
        assertThat(e.status()).isEqualTo(401);
        assertThat(e.isRetryable()).isFalse();
        assertThat(e.isBadData()).isFalse();
    }

    @Test
    void readOnlyTokenCannotWrite() {
        InfluxWriteException e =
                writeFails(config(URL, READ_TOKEN), List.of("it_check,run=x value=1i"));
        assertThat(e.status()).isIn(401, 403, 404);
        assertThat(e.isRetryable()).isFalse();
        assertThat(e.isBadData()).isFalse();
    }

    @Test
    void unreachableServerIsRetryable() {
        InfluxWriteException e =
                writeFails(
                        config("http://127.0.0.1:1", WRITE_TOKEN),
                        List.of("it_check,run=x value=1i"));
        assertThat(e.status()).isZero();
        assertThat(e.isRetryable()).isTrue();
    }
}
