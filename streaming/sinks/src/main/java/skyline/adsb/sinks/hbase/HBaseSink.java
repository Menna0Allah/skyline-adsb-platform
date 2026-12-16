package skyline.adsb.sinks.hbase;

import java.io.IOException;
import org.apache.flink.api.connector.sink2.Sink;
import org.apache.flink.api.connector.sink2.SinkWriter;
import org.apache.flink.api.connector.sink2.WriterInitContext;
import org.apache.flink.metrics.Counter;
import org.apache.flink.metrics.Gauge;
import org.apache.flink.metrics.groups.SinkWriterMetricGroup;
import org.apache.hadoop.hbase.client.Put;

/**
 * Custom Flink sink for HBase 2.6 (Sink V2 API). The official Flink HBase connector has no Flink
 * 2.x release (ADR-0007), so this one is small and explicit.
 *
 * <p><b>Guarantee:</b> at-least-once. {@link Writer#flush(boolean)} runs before every checkpoint
 * and blocks until HBase has acknowledged every buffered row, so a completed checkpoint means all
 * rows before it are stored. After a failure the job replays from the checkpoint and writes some
 * rows again; that is harmless because every row is an idempotent Put with an event-time cell
 * timestamp (ADR-0011). In between, rows are sent at least every {@link
 * HBaseSinkConfig#flushIntervalMs()}.
 *
 * <p>Usage: {@code rows.sinkTo(new HBaseSink(config)).name("hbase")}.
 *
 * <p>Metrics (operator scope): {@code hbaseRowsWritten} (rows handed to the client), {@code
 * hbaseFlushes}, {@code hbaseLastFlushMs}, plus Flink's {@code numRecordsSend} and {@code
 * numRecordsOutErrors}.
 */
public final class HBaseSink implements Sink<HBaseRow> {

    private static final long serialVersionUID = 1L;

    private final HBaseSinkConfig config;
    private final HBaseClient.Factory clientFactory;

    public HBaseSink(HBaseSinkConfig config) {
        this(config, BufferedHBaseClient::open);
    }

    /** With a custom client (tests). */
    public HBaseSink(HBaseSinkConfig config, HBaseClient.Factory clientFactory) {
        this.config = config;
        this.clientFactory = clientFactory;
    }

    @Override
    public SinkWriter<HBaseRow> createWriter(WriterInitContext context) throws IOException {
        return new Writer(clientFactory.open(config), context.metricGroup());
    }

    static final class Writer implements SinkWriter<HBaseRow> {

        private final HBaseClient client;
        private final SinkWriterMetricGroup metrics;
        private final Counter rowsWritten;
        private final Counter flushes;
        private volatile long lastFlushMs;

        Writer(HBaseClient client, SinkWriterMetricGroup metrics) {
            this.client = client;
            this.metrics = metrics;
            this.rowsWritten = metrics.counter("hbaseRowsWritten");
            this.flushes = metrics.counter("hbaseFlushes");
            metrics.gauge("hbaseLastFlushMs", (Gauge<Long>) () -> lastFlushMs);
        }

        @Override
        public void write(HBaseRow row, Context context) throws IOException {
            Put put;
            try {
                put = Puts.toPut(row);
            } catch (IllegalArgumentException e) {
                metrics.getNumRecordsOutErrorsCounter().inc();
                throw new IOException("Invalid HBase row: " + e.getMessage(), e);
            }
            client.mutate(row.table, put);
            rowsWritten.inc();
            metrics.getNumRecordsSendCounter().inc();
        }

        /** Called before every checkpoint (and at the end of input): wait for HBase. */
        @Override
        public void flush(boolean endOfInput) throws IOException {
            long start = System.nanoTime();
            client.flush();
            lastFlushMs = (System.nanoTime() - start) / 1_000_000;
            flushes.inc();
        }

        @Override
        public void close() throws Exception {
            client.close();
        }
    }
}
