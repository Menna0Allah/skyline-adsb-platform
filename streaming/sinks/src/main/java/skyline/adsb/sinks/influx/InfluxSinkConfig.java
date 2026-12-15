package skyline.adsb.sinks.influx;

import java.io.Serializable;
import java.time.Duration;
import java.util.Objects;

/**
 * Settings of the InfluxDB sink. Serializable (shipped with the job graph). The token is never
 * printed by {@link #toString()}.
 *
 * <p>Defaults follow ARCHITECTURE §3.3 step 8: batches of 5,000 points or every 1 s.
 */
public final class InfluxSinkConfig implements Serializable {

    private static final long serialVersionUID = 1L;

    private final String url;
    private final String org;
    private final String bucket;
    private final String token;
    private final int batchSize;
    private final long flushIntervalMs;
    private final int maxInFlight;
    private final int maxRetries;
    private final long initialBackoffMs;
    private final long maxBackoffMs;

    private InfluxSinkConfig(Builder b) {
        this.url = require(b.url, "url");
        this.org = require(b.org, "org");
        this.bucket = require(b.bucket, "bucket");
        this.token = require(b.token, "token");
        this.batchSize = positive(b.batchSize, "batchSize");
        this.flushIntervalMs = positive(b.flushInterval.toMillis(), "flushInterval");
        this.maxInFlight = positive(b.maxInFlight, "maxInFlight");
        if (b.maxRetries < 0) {
            throw new IllegalArgumentException("maxRetries must be >= 0");
        }
        this.maxRetries = b.maxRetries;
        this.initialBackoffMs = positive(b.initialBackoff.toMillis(), "initialBackoff");
        this.maxBackoffMs = Math.max(initialBackoffMs, b.maxBackoff.toMillis());
    }

    public static Builder builder() {
        return new Builder();
    }

    public String url() {
        return url;
    }

    public String org() {
        return org;
    }

    public String bucket() {
        return bucket;
    }

    public String token() {
        return token;
    }

    public int batchSize() {
        return batchSize;
    }

    public long flushIntervalMs() {
        return flushIntervalMs;
    }

    public int maxInFlight() {
        return maxInFlight;
    }

    public int maxRetries() {
        return maxRetries;
    }

    public long initialBackoffMs() {
        return initialBackoffMs;
    }

    public long maxBackoffMs() {
        return maxBackoffMs;
    }

    /** Backoff before retry number {@code attempt} (1-based): initial × 2^(attempt−1), capped. */
    public long backoffMs(int attempt) {
        long ms = initialBackoffMs << Math.min(30, Math.max(0, attempt - 1));
        return Math.min(maxBackoffMs, ms);
    }

    @Override
    public String toString() {
        return "InfluxSinkConfig{url="
                + url
                + ", org="
                + org
                + ", bucket="
                + bucket
                + ", token=***, batchSize="
                + batchSize
                + ", flushIntervalMs="
                + flushIntervalMs
                + ", maxInFlight="
                + maxInFlight
                + ", maxRetries="
                + maxRetries
                + ", backoffMs="
                + initialBackoffMs
                + ".."
                + maxBackoffMs
                + '}';
    }

    private static String require(String v, String name) {
        if (v == null || v.isBlank()) {
            throw new IllegalArgumentException(name + " is required");
        }
        return v;
    }

    private static int positive(int v, String name) {
        if (v <= 0) {
            throw new IllegalArgumentException(name + " must be > 0");
        }
        return v;
    }

    private static long positive(long v, String name) {
        if (v <= 0) {
            throw new IllegalArgumentException(name + " must be > 0");
        }
        return v;
    }

    /** Builder with the defaults above. */
    public static final class Builder {
        private String url;
        private String org;
        private String bucket;
        private String token;
        private int batchSize = 5_000;
        private Duration flushInterval = Duration.ofSeconds(1);
        private int maxInFlight = 1;
        private int maxRetries = 5;
        private Duration initialBackoff = Duration.ofMillis(500);
        private Duration maxBackoff = Duration.ofSeconds(30);

        private Builder() {}

        public Builder url(String v) {
            this.url = v;
            return this;
        }

        public Builder org(String v) {
            this.org = v;
            return this;
        }

        public Builder bucket(String v) {
            this.bucket = v;
            return this;
        }

        public Builder token(String v) {
            this.token = v;
            return this;
        }

        public Builder batchSize(int v) {
            this.batchSize = v;
            return this;
        }

        public Builder flushInterval(Duration v) {
            this.flushInterval = Objects.requireNonNull(v);
            return this;
        }

        public Builder maxInFlight(int v) {
            this.maxInFlight = v;
            return this;
        }

        public Builder maxRetries(int v) {
            this.maxRetries = v;
            return this;
        }

        public Builder initialBackoff(Duration v) {
            this.initialBackoff = Objects.requireNonNull(v);
            return this;
        }

        public Builder maxBackoff(Duration v) {
            this.maxBackoff = Objects.requireNonNull(v);
            return this;
        }

        public InfluxSinkConfig build() {
            return new InfluxSinkConfig(this);
        }
    }
}
