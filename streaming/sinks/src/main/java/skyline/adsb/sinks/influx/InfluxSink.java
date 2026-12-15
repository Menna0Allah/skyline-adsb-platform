package skyline.adsb.sinks.influx;

import java.io.IOException;
import java.io.Serializable;
import org.apache.flink.api.common.operators.ProcessingTimeService;
import org.apache.flink.api.connector.sink2.Sink;
import org.apache.flink.api.connector.sink2.SinkWriter;
import org.apache.flink.api.connector.sink2.WriterInitContext;
import org.apache.flink.metrics.Gauge;
import org.apache.flink.metrics.MetricGroup;
import org.apache.flink.metrics.groups.SinkWriterMetricGroup;

/**
 * Custom Flink sink for InfluxDB 2.x (Sink V2 API). There is no official Flink InfluxDB connector
 * (CLAUDE.md §2), so this one is small and explicit: see {@link BatchWriter} for batching, retries
 * and the at-least-once guarantee.
 *
 * <p>Usage: {@code stream.sinkTo(new InfluxSink<>(config, myConverter)).name("influx-airspace")}.
 *
 * <p>Metrics (operator scope): {@code influxPointsWritten}, {@code influxPointsDropped}, {@code
 * influxBatchesWritten}, {@code influxRetries}, {@code influxBufferedPoints}, {@code
 * influxLastWriteMs}, plus Flink's standard {@code numRecordsSend} and {@code numRecordsOutErrors}.
 *
 * @param <T> element type, turned into line protocol by the {@link PointConverter}
 */
public final class InfluxSink<T> implements Sink<T> {

    private static final long serialVersionUID = 1L;

    /** Turns an element into one line-protocol point, or {@code null} to skip it. */
    @FunctionalInterface
    public interface PointConverter<T> extends Serializable {
        String toLine(T element);
    }

    private final InfluxSinkConfig config;
    private final PointConverter<T> converter;
    private final InfluxWriteClient.Factory clientFactory;

    public InfluxSink(InfluxSinkConfig config, PointConverter<T> converter) {
        this(config, converter, HttpInfluxWriteClient::new);
    }

    /** With a custom client (tests). */
    public InfluxSink(
            InfluxSinkConfig config,
            PointConverter<T> converter,
            InfluxWriteClient.Factory clientFactory) {
        this.config = config;
        this.converter = converter;
        this.clientFactory = clientFactory;
    }

    @Override
    public SinkWriter<T> createWriter(WriterInitContext context) throws IOException {
        return new Writer<>(
                new BatchWriter(clientFactory.create(config), config),
                converter,
                config.flushIntervalMs(),
                context.getProcessingTimeService(),
                context.metricGroup());
    }

    static final class Writer<T> implements SinkWriter<T> {

        private final BatchWriter batches;
        private final PointConverter<T> converter;
        private final long flushIntervalMs;
        private final ProcessingTimeService timers;
        private final SinkWriterMetricGroup metrics;
        private volatile boolean closed;

        Writer(
                BatchWriter batches,
                PointConverter<T> converter,
                long flushIntervalMs,
                ProcessingTimeService timers,
                SinkWriterMetricGroup metrics) {
            this.batches = batches;
            this.converter = converter;
            this.flushIntervalMs = flushIntervalMs;
            this.timers = timers;
            this.metrics = metrics;
            registerMetrics(metrics);
            scheduleFlush();
        }

        @Override
        public void write(T element, Context context) throws IOException {
            String line;
            try {
                line = converter.toLine(element);
            } catch (RuntimeException e) {
                metrics.getNumRecordsOutErrorsCounter().inc();
                throw new IOException("Cannot convert element to line protocol: " + element, e);
            }
            if (line != null) {
                batches.add(line);
                metrics.getNumRecordsSendCounter().inc();
            }
        }

        @Override
        public void flush(boolean endOfInput) throws IOException {
            batches.flush();
        }

        @Override
        public void close() {
            closed = true;
            batches.close();
        }

        /** Every flush interval: send whatever is buffered (callbacks run on the task thread). */
        private void scheduleFlush() {
            timers.registerTimer(
                    timers.getCurrentProcessingTime() + flushIntervalMs,
                    time -> {
                        if (!closed) {
                            batches.sendBuffer();
                            scheduleFlush();
                        }
                    });
        }

        private void registerMetrics(MetricGroup g) {
            g.gauge("influxPointsWritten", (Gauge<Long>) batches::pointsWritten);
            g.gauge("influxPointsDropped", (Gauge<Long>) batches::pointsDropped);
            g.gauge("influxBatchesWritten", (Gauge<Long>) batches::batchesWritten);
            g.gauge("influxRetries", (Gauge<Long>) batches::retries);
            g.gauge("influxBufferedPoints", (Gauge<Integer>) batches::bufferedPoints);
            g.gauge("influxLastWriteMs", (Gauge<Long>) batches::lastWriteDurationMs);
        }
    }
}
