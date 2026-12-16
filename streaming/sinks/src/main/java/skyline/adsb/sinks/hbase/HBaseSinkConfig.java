package skyline.adsb.sinks.hbase;

import java.io.Serializable;
import java.time.Duration;
import java.util.Map;
import java.util.TreeMap;

/**
 * Settings of the {@link HBaseSink}. Serializable (shipped with the job graph).
 *
 * <p>The client finds the cluster through the <b>RPC connection registry</b>: it asks the HBase
 * Master(s) in {@link #bootstrapServers()} where {@code hbase:meta} is. Clients never talk to
 * ZooKeeper, and the ZooKeeper registry is deprecated since HBase 2.5 (ADR-0011).
 *
 * <p>Timeouts are much shorter than HBase's defaults (operation timeout 20 min): when HBase is
 * down, the write fails within about a minute, the Flink job restarts from its last checkpoint and
 * re-sends the rows, which is safe because every write is idempotent.
 */
public final class HBaseSinkConfig implements Serializable {

    private static final long serialVersionUID = 1L;

    private final String bootstrapServers;
    private final long writeBufferBytes;
    private final long flushIntervalMs;
    private final long operationTimeoutMs;
    private final long rpcTimeoutMs;
    private final int retries;

    private HBaseSinkConfig(Builder b) {
        if (b.bootstrapServers == null || b.bootstrapServers.isBlank()) {
            throw new IllegalArgumentException("bootstrapServers is required");
        }
        this.bootstrapServers = b.bootstrapServers.trim();
        this.writeBufferBytes = positive(b.writeBufferBytes, "writeBufferBytes");
        this.flushIntervalMs = positive(b.flushInterval.toMillis(), "flushInterval");
        this.operationTimeoutMs = positive(b.operationTimeout.toMillis(), "operationTimeout");
        this.rpcTimeoutMs = positive(b.rpcTimeout.toMillis(), "rpcTimeout");
        this.retries = (int) positive(b.retries, "retries");
    }

    public static Builder builder() {
        return new Builder();
    }

    /** {@code host:port[,host:port]} of the HBase Master(s), e.g. {@code hbase-master:16000}. */
    public String bootstrapServers() {
        return bootstrapServers;
    }

    /** Client-side write buffer per table; a full buffer is sent at once. */
    public long writeBufferBytes() {
        return writeBufferBytes;
    }

    /** Buffered rows are sent at least this often (so lookups are fresh), and on checkpoints. */
    public long flushIntervalMs() {
        return flushIntervalMs;
    }

    public long operationTimeoutMs() {
        return operationTimeoutMs;
    }

    public long rpcTimeoutMs() {
        return rpcTimeoutMs;
    }

    public int retries() {
        return retries;
    }

    /** The HBase client settings (applied on top of {@code HBaseConfiguration.create()}). */
    public Map<String, String> clientProperties() {
        Map<String, String> p = new TreeMap<>();
        p.put("hbase.client.registry.impl", "org.apache.hadoop.hbase.client.RpcConnectionRegistry");
        p.put("hbase.client.bootstrap.servers", bootstrapServers);
        p.put("hbase.client.retries.number", Integer.toString(retries));
        p.put("hbase.client.operation.timeout", Long.toString(operationTimeoutMs));
        p.put("hbase.rpc.timeout", Long.toString(rpcTimeoutMs));
        return p;
    }

    @Override
    public String toString() {
        return "HBaseSinkConfig{bootstrap="
                + bootstrapServers
                + ", writeBuffer="
                + writeBufferBytes
                + ", flushIntervalMs="
                + flushIntervalMs
                + ", operationTimeoutMs="
                + operationTimeoutMs
                + ", rpcTimeoutMs="
                + rpcTimeoutMs
                + ", retries="
                + retries
                + '}';
    }

    private static long positive(long v, String name) {
        if (v <= 0) {
            throw new IllegalArgumentException(name + " must be > 0, got " + v);
        }
        return v;
    }

    /** Defaults: 2 MiB buffer, flush every 1 s, 60 s per operation, 10 s per RPC, 5 retries. */
    public static final class Builder {
        private String bootstrapServers;
        private long writeBufferBytes = 2L * 1024 * 1024;
        private Duration flushInterval = Duration.ofSeconds(1);
        private Duration operationTimeout = Duration.ofSeconds(60);
        private Duration rpcTimeout = Duration.ofSeconds(10);
        private long retries = 5;

        private Builder() {}

        public Builder bootstrapServers(String v) {
            this.bootstrapServers = v;
            return this;
        }

        public Builder writeBufferBytes(long v) {
            this.writeBufferBytes = v;
            return this;
        }

        public Builder flushInterval(Duration v) {
            this.flushInterval = v;
            return this;
        }

        public Builder operationTimeout(Duration v) {
            this.operationTimeout = v;
            return this;
        }

        public Builder rpcTimeout(Duration v) {
            this.rpcTimeout = v;
            return this;
        }

        public Builder retries(int v) {
            this.retries = v;
            return this;
        }

        public HBaseSinkConfig build() {
            return new HBaseSinkConfig(this);
        }
    }
}
