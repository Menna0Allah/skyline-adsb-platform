package skyline.adsb.sinks.hbase;

import java.io.IOException;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hbase.HBaseConfiguration;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.client.BufferedMutator;
import org.apache.hadoop.hbase.client.BufferedMutatorParams;
import org.apache.hadoop.hbase.client.Connection;
import org.apache.hadoop.hbase.client.ConnectionFactory;
import org.apache.hadoop.hbase.client.Mutation;
import org.apache.hadoop.hbase.client.RetriesExhaustedWithDetailsException;

/**
 * {@link HBaseClient} on one HBase {@link Connection} with one {@link BufferedMutator} per table.
 *
 * <p>A BufferedMutator collects mutations and sends them in batches: when its buffer is full, every
 * {@link HBaseSinkConfig#flushIntervalMs()} (HBase's own periodic flush, in the background) and on
 * {@link #flush()}. Background failures (after the client's retries) are reported to a listener;
 * the first one is kept and thrown by the next {@link #mutate} or {@link #flush}, which fails the
 * Flink task, so no write is silently lost.
 */
public final class BufferedHBaseClient implements HBaseClient {

    private final Connection connection;
    private final HBaseSinkConfig config;
    private final Map<String, BufferedMutator> mutators = new HashMap<>();
    private final AtomicReference<RetriesExhaustedWithDetailsException> asyncError =
            new AtomicReference<>();

    private BufferedHBaseClient(Connection connection, HBaseSinkConfig config) {
        this.connection = connection;
        this.config = config;
    }

    /** Connects to the cluster named in the config (does not contact it until the first write). */
    public static BufferedHBaseClient open(HBaseSinkConfig config) throws IOException {
        Configuration conf = HBaseConfiguration.create();
        config.clientProperties().forEach(conf::set);
        return new BufferedHBaseClient(ConnectionFactory.createConnection(conf), config);
    }

    @Override
    public void mutate(String table, Mutation mutation) throws IOException {
        throwAsyncError();
        mutator(table).mutate(mutation);
    }

    @Override
    public void flush() throws IOException {
        for (BufferedMutator m : mutators.values()) {
            m.flush();
        }
        throwAsyncError();
    }

    @Override
    public void close() throws IOException {
        IOException first = null;
        for (BufferedMutator m : mutators.values()) {
            try {
                m.close(); // flushes what is left
            } catch (IOException e) {
                first = first == null ? e : first;
            }
        }
        mutators.clear();
        connection.close();
        if (first != null) {
            throw first;
        }
    }

    private BufferedMutator mutator(String table) throws IOException {
        BufferedMutator m = mutators.get(table);
        if (m == null) {
            BufferedMutatorParams params =
                    new BufferedMutatorParams(TableName.valueOf(table))
                            .writeBufferSize(config.writeBufferBytes())
                            .setWriteBufferPeriodicFlushTimeoutMs(config.flushIntervalMs())
                            .listener((e, mutator) -> asyncError.compareAndSet(null, e));
            m = connection.getBufferedMutator(params);
            mutators.put(table, m);
        }
        return m;
    }

    private void throwAsyncError() throws IOException {
        RetriesExhaustedWithDetailsException e = asyncError.get();
        if (e != null) {
            throw new IOException(
                    "HBase write failed after retries ("
                            + e.getNumExceptions()
                            + " mutations): "
                            + e.getMessage(),
                    e);
        }
    }
}
