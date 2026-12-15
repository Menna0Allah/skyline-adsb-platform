package skyline.adsb.sinks.influx;

import java.io.IOException;
import java.io.InterruptedIOException;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.List;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * The InfluxDB sink's engine, free of Flink so it can be unit-tested.
 *
 * <ul>
 *   <li><b>Batching:</b> points are buffered; a full buffer ({@code batchSize}) or {@link
 *       #sendBuffer()} (called by the 1 s timer) hands the batch to a background thread.
 *   <li><b>Async with backpressure:</b> at most {@code maxInFlight} batches are queued or being
 *       written; the caller waits when that limit is reached.
 *   <li><b>Retries:</b> network errors, 429 and 5xx are retried with exponential backoff. Rejected
 *       data (400/413/422) is dropped and counted. Anything else (401, 403, 404 bucket missing,
 *       retries used up) is remembered and thrown on the next call, which fails the Flink task so
 *       it restarts from the last checkpoint.
 *   <li><b>At-least-once:</b> {@link #flush()} (called on every checkpoint) returns only when all
 *       buffered points are written. Points with the same measurement, tags and timestamp overwrite
 *       each other in InfluxDB, so a replay after a restart does not double-count.
 * </ul>
 *
 * <p>All public methods are called from one thread (the Flink task thread).
 */
public final class BatchWriter implements AutoCloseable {

    private static final Logger LOG = LoggerFactory.getLogger(BatchWriter.class);

    /** Pauses between retries; replaced in tests. */
    @FunctionalInterface
    public interface Sleeper {
        void sleep(long ms) throws InterruptedException;
    }

    private final InfluxWriteClient client;
    private final InfluxSinkConfig config;
    private final Sleeper sleeper;
    private final ExecutorService executor;
    private final Deque<Future<?>> inFlight = new ArrayDeque<>();
    private final AtomicReference<Exception> failure = new AtomicReference<>();

    private List<String> buffer;

    // Metrics, updated from the background thread and read by Flink gauges.
    private final AtomicLong pointsWritten = new AtomicLong();
    private final AtomicLong pointsDropped = new AtomicLong();
    private final AtomicLong batchesWritten = new AtomicLong();
    private final AtomicLong retries = new AtomicLong();
    private final AtomicLong lastWriteDurationMs = new AtomicLong();

    public BatchWriter(InfluxWriteClient client, InfluxSinkConfig config) {
        this(client, config, Thread::sleep);
    }

    public BatchWriter(InfluxWriteClient client, InfluxSinkConfig config, Sleeper sleeper) {
        this.client = client;
        this.config = config;
        this.sleeper = sleeper;
        this.buffer = new ArrayList<>(config.batchSize());
        this.executor =
                Executors.newSingleThreadExecutor(
                        r -> {
                            Thread t = new Thread(r, "influx-sink-" + config.bucket());
                            t.setDaemon(true);
                            return t;
                        });
    }

    /** Buffers one point; sends the batch when it is full. */
    public void add(String line) throws IOException {
        throwIfFailed();
        buffer.add(line);
        if (buffer.size() >= config.batchSize()) {
            sendBuffer();
        }
    }

    /** Hands the current buffer (if any) to the background thread. */
    public void sendBuffer() throws IOException {
        throwIfFailed();
        if (buffer.isEmpty()) {
            return;
        }
        waitUntilInFlightBelow(config.maxInFlight());
        List<String> batch = buffer;
        buffer = new ArrayList<>(config.batchSize());
        inFlight.addLast(executor.submit(() -> writeWithRetries(batch)));
    }

    /** Sends the buffer and waits until every batch is written (checkpoint / end of input). */
    public void flush() throws IOException {
        sendBuffer();
        waitUntilInFlightBelow(1);
        throwIfFailed();
    }

    public int bufferedPoints() {
        return buffer.size();
    }

    public long pointsWritten() {
        return pointsWritten.get();
    }

    public long pointsDropped() {
        return pointsDropped.get();
    }

    public long batchesWritten() {
        return batchesWritten.get();
    }

    public long retries() {
        return retries.get();
    }

    public long lastWriteDurationMs() {
        return lastWriteDurationMs.get();
    }

    @Override
    public void close() {
        executor.shutdownNow();
        client.close();
    }

    private void writeWithRetries(List<String> batch) {
        for (int attempt = 0; ; attempt++) {
            long start = System.nanoTime();
            try {
                client.write(batch);
                lastWriteDurationMs.set((System.nanoTime() - start) / 1_000_000);
                pointsWritten.addAndGet(batch.size());
                batchesWritten.incrementAndGet();
                return;
            } catch (InfluxWriteException e) {
                if (e.isRetryable() && attempt < config.maxRetries()) {
                    long pause = config.backoffMs(attempt + 1);
                    retries.incrementAndGet();
                    LOG.warn(
                            "Retry {}/{} in {} ms for {} points: {}",
                            attempt + 1,
                            config.maxRetries(),
                            pause,
                            batch.size(),
                            e.getMessage());
                    try {
                        sleeper.sleep(pause);
                    } catch (InterruptedException ie) {
                        Thread.currentThread().interrupt();
                        failure.compareAndSet(null, ie);
                        return;
                    }
                } else if (e.isBadData()) {
                    pointsDropped.addAndGet(batch.size());
                    LOG.error(
                            "Dropped {} points rejected by InfluxDB: {}",
                            batch.size(),
                            e.getMessage());
                    return;
                } else {
                    failure.compareAndSet(null, e);
                    return;
                }
            } catch (RuntimeException e) {
                failure.compareAndSet(null, e);
                return;
            }
        }
    }

    private void waitUntilInFlightBelow(int limit) throws IOException {
        while (inFlight.size() >= limit && !inFlight.isEmpty()) {
            Future<?> oldest = inFlight.removeFirst();
            try {
                oldest.get();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new InterruptedIOException("Interrupted while waiting for InfluxDB");
            } catch (ExecutionException e) {
                failure.compareAndSet(null, (Exception) e.getCause());
            }
        }
    }

    private void throwIfFailed() throws IOException {
        Exception e = failure.get();
        if (e == null) {
            return;
        }
        if (e instanceof IOException io) {
            throw io;
        }
        throw new IOException("InfluxDB sink failed", e);
    }
}
