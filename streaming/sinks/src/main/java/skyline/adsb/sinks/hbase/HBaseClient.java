package skyline.adsb.sinks.hbase;

import java.io.IOException;
import java.io.Serializable;
import org.apache.hadoop.hbase.client.Mutation;

/**
 * What the sink writer needs from HBase: buffered writes per table and a blocking flush. The real
 * one is {@link BufferedHBaseClient}; tests use a fake, so the writer is tested without a cluster.
 */
public interface HBaseClient extends AutoCloseable {

    /** Buffers one mutation for {@code table}. Throws if an earlier background write failed. */
    void mutate(String table, Mutation mutation) throws IOException;

    /** Sends everything buffered and waits; throws if any write failed. */
    void flush() throws IOException;

    @Override
    void close() throws IOException;

    /** Opens a client on the task manager (the factory itself is shipped with the job graph). */
    @FunctionalInterface
    interface Factory extends Serializable {
        HBaseClient open(HBaseSinkConfig config) throws IOException;
    }
}
