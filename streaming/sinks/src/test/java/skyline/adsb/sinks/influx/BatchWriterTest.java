package skyline.adsb.sinks.influx;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.io.IOException;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Deque;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;

class BatchWriterTest {

    /** Scripted client: each write takes the next outcome (null = success), then succeeds. */
    static final class FakeClient implements InfluxWriteClient {
        final List<List<String>> written = Collections.synchronizedList(new ArrayList<>());
        final Deque<RuntimeException> runtime = new ArrayDeque<>();
        final Deque<InfluxWriteException> outcomes = new ArrayDeque<>();
        final AtomicInteger calls = new AtomicInteger();
        volatile CountDownLatch gate;
        boolean closed;

        FakeClient fail(int... statuses) {
            for (int s : statuses) {
                outcomes.add(new InfluxWriteException(s, "scripted", null));
            }
            return this;
        }

        @Override
        public void write(List<String> lines) throws InfluxWriteException {
            calls.incrementAndGet();
            if (gate != null) {
                try {
                    gate.await(10, TimeUnit.SECONDS);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }
            if (!runtime.isEmpty()) {
                throw runtime.poll();
            }
            InfluxWriteException next = outcomes.poll();
            if (next != null) {
                throw next;
            }
            written.add(new ArrayList<>(lines));
        }

        @Override
        public void close() {
            closed = true;
        }
    }

    private final List<Long> sleeps = Collections.synchronizedList(new ArrayList<>());

    private BatchWriter writer(FakeClient client, int batchSize) {
        InfluxSinkConfig config =
                InfluxSinkConfigTest.base().batchSize(batchSize).maxRetries(3).build();
        return new BatchWriter(client, config, sleeps::add);
    }

    private static List<Integer> sizes(FakeClient c) {
        return c.written.stream().map(List::size).toList();
    }

    @Test
    void batchesBySizeAndFlushSendsTheRest() throws Exception {
        FakeClient client = new FakeClient();
        try (BatchWriter w = writer(client, 3)) {
            for (int i = 0; i < 7; i++) {
                w.add("m v=" + i + "i");
            }
            assertThat(w.bufferedPoints()).isEqualTo(1);
            w.flush();

            assertThat(sizes(client)).containsExactly(3, 3, 1);
            assertThat(client.written.get(0)).containsExactly("m v=0i", "m v=1i", "m v=2i");
            assertThat(w.pointsWritten()).isEqualTo(7);
            assertThat(w.batchesWritten()).isEqualTo(3);
            assertThat(w.bufferedPoints()).isZero();
        }
        assertThat(client.closed).isTrue();
    }

    @Test
    void nothingIsSentBeforeTheBatchIsFullOrTheTimerFires() throws Exception {
        FakeClient client = new FakeClient();
        try (BatchWriter w = writer(client, 100)) {
            w.add("m v=1i");
            w.add("m v=2i");
            assertThat(client.calls.get()).isZero();
            w.sendBuffer(); // what the 1 s timer does
            w.flush();
            assertThat(sizes(client)).containsExactly(2);
        }
    }

    @Test
    void emptyFlushDoesNothing() throws Exception {
        FakeClient client = new FakeClient();
        try (BatchWriter w = writer(client, 10)) {
            w.flush();
            assertThat(client.calls.get()).isZero();
        }
    }

    @Test
    void retriesTransientErrorsWithBackoff() throws Exception {
        FakeClient client = new FakeClient().fail(503, 0, 429);
        try (BatchWriter w = writer(client, 10)) {
            w.add("m v=1i");
            w.flush();

            assertThat(sizes(client)).containsExactly(1);
            assertThat(w.retries()).isEqualTo(3);
            assertThat(sleeps).containsExactly(500L, 1_000L, 2_000L);
        }
    }

    @Test
    void failsWhenRetriesAreUsedUp() throws Exception {
        FakeClient client = new FakeClient().fail(503, 503, 503, 503);
        try (BatchWriter w = writer(client, 10)) {
            w.add("m v=1i");
            assertThatThrownBy(w::flush)
                    .isInstanceOf(InfluxWriteException.class)
                    .satisfies(e -> assertThat(((InfluxWriteException) e).status()).isEqualTo(503));
            assertThat(client.calls.get()).isEqualTo(4); // 1 try + 3 retries
        }
    }

    @Test
    void badDataIsDroppedAndCountedWithoutFailing() throws Exception {
        FakeClient client = new FakeClient().fail(400);
        try (BatchWriter w = writer(client, 2)) {
            w.add("bad");
            w.add("bad too");
            w.add("m v=1i");
            w.flush();

            assertThat(w.pointsDropped()).isEqualTo(2);
            assertThat(w.pointsWritten()).isEqualTo(1);
            assertThat(w.retries()).isZero();
        }
    }

    @Test
    void authErrorFailsTheNextCall() throws Exception {
        FakeClient client = new FakeClient().fail(401);
        try (BatchWriter w = writer(client, 1)) {
            w.add("m v=1i"); // full batch -> sent in the background
            assertThatThrownBy(w::flush).isInstanceOf(InfluxWriteException.class);
            assertThatThrownBy(() -> w.add("m v=2i")).isInstanceOf(InfluxWriteException.class);
            assertThat(client.calls.get()).isEqualTo(1);
        }
    }

    @Test
    void unexpectedClientErrorFails() throws Exception {
        FakeClient client = new FakeClient();
        client.runtime.add(new IllegalStateException("boom"));
        try (BatchWriter w = writer(client, 10)) {
            w.add("m v=1i");
            assertThatThrownBy(w::flush)
                    .isInstanceOf(IOException.class)
                    .hasRootCauseMessage("boom");
        }
    }

    @Test
    void waitsWhenTheInFlightLimitIsReached() throws Exception {
        FakeClient client = new FakeClient();
        client.gate = new CountDownLatch(1); // the first write hangs until released
        try (BatchWriter w = writer(client, 1)) {
            w.add("m v=1i"); // batch 1 in flight (stuck)

            AtomicBoolean secondDone = new AtomicBoolean();
            Thread t =
                    new Thread(
                            () -> {
                                try {
                                    w.add("m v=2i"); // must wait for batch 1
                                    secondDone.set(true);
                                } catch (IOException e) {
                                    throw new RuntimeException(e);
                                }
                            });
            t.start();
            t.join(300);
            assertThat(secondDone).isFalse();

            client.gate.countDown();
            t.join(5_000);
            assertThat(secondDone).isTrue();
            w.flush();
            assertThat(sizes(client)).containsExactly(1, 1);
        }
    }
}
