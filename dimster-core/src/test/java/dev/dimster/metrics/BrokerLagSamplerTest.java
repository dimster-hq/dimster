package dev.dimster.metrics;

import org.junit.After;
import org.junit.Test;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.LongSupplier;

import static org.junit.Assert.*;

/**
 * The lag column waits a bounded time for each fetch: a quick fetch is shown
 * as of the sample, a slow one shows the previous value with its age, one
 * fetch runs at a time, and a failed or missing fetch is shown as such.
 * The clock that dates fetches and bounds waits is fake (millis), but the
 * wait itself is real: with the fake clock standing still, awaitFetch waits
 * the whole {@link #MAX_WAIT_MS} for a fetch that doesn't complete.
 */
public class BrokerLagSamplerTest {

    private static final long MAX_WAIT_MS = 200;

    private final AtomicLong clock = new AtomicLong();
    private final AtomicInteger fetches = new AtomicInteger();
    // Fetches block on this until a test releases them.
    private volatile CountDownLatch gate = new CountDownLatch(0);
    private volatile long nextLag = 0;
    private volatile boolean failNext = false;
    private BrokerLagSampler sampler;

    private final LongSupplier fetch = () -> {
        fetches.incrementAndGet();
        try {
            gate.await();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new RuntimeException("interrupted", e);
        }
        if (failNext) throw new RuntimeException("request timed out");
        return nextLag;
    };

    private BrokerLagSampler sampler(long minRefreshIntervalMs) {
        sampler = new BrokerLagSampler(fetch, minRefreshIntervalMs, MAX_WAIT_MS, clock::get);
        return sampler;
    }

    @After
    public void close() {
        if (sampler != null) sampler.close();
    }

    /** Polls format() until it shows {@code expected} (trimmed), i.e. a background fetch has completed. */
    private static void awaitShown(BrokerLagSampler s, String expected) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (!s.format().trim().equals(expected)) {
            if (System.nanoTime() > deadline) fail("Never showed '" + expected + "', last: '" + s.format() + "'");
            Thread.sleep(5);
        }
    }

    /** Runs awaitFetch and returns how long it blocked, in real millis. */
    private static long timedAwait(BrokerLagSampler s) {
        long start = System.nanoTime();
        s.awaitFetch();
        return TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);
    }

    @Test
    public void shows_a_quick_fetch_as_of_the_sample() {
        BrokerLagSampler s = sampler(0);
        nextLag = 1_234_567;
        s.refresh();
        s.awaitFetch();
        assertEquals("Right-aligned to the 14-wide lag column", "     1,234,567", s.format());

        nextLag = 7;
        s.refresh();
        s.awaitFetch();
        assertEquals("7", s.format().trim());
    }

    @Test
    public void shows_the_previous_value_with_its_age_once_the_wait_runs_out() throws Exception {
        BrokerLagSampler s = sampler(0);
        nextLag = 100;
        s.refresh(); // at 0s
        s.awaitFetch();

        gate = new CountDownLatch(1);
        clock.set(10_000);
        s.refresh();
        long waited = timedAwait(s);
        assertTrue("Waited " + waited + "ms", waited >= MAX_WAIT_MS - 20 && waited < 2_000);
        clock.set(12_000);
        assertEquals("100 (12s)", s.format().trim());

        // The slow fetch completes in the background and is shown at a later sample.
        nextLag = 50;
        gate.countDown();
        awaitShown(s, "50");
    }

    @Test
    public void does_not_wait_again_for_a_slow_fetch_from_an_earlier_sample() {
        BrokerLagSampler s = sampler(0);
        gate = new CountDownLatch(1);
        s.refresh(); // at 0s
        s.awaitFetch();

        clock.set(MAX_WAIT_MS);
        s.refresh(); // in flight: no new fetch
        long waited = timedAwait(s);
        assertTrue("Waited " + waited + "ms", waited < MAX_WAIT_MS / 2);
        assertEquals(1, fetches.get());
        assertEquals("No value yet", "---", s.format().trim());
        gate.countDown();
    }

    @Test
    public void starts_no_fetch_while_one_is_in_flight() throws Exception {
        BrokerLagSampler s = sampler(0);
        gate = new CountDownLatch(1);
        nextLag = 5;
        for (int i = 0; i < 10; i++) {
            s.refresh();
            clock.addAndGet(10_000);
        }
        Thread.sleep(50);
        assertEquals(1, fetches.get());

        gate.countDown();
        awaitShown(s, "5");
        nextLag = 6;
        s.refresh();
        s.awaitFetch();
        assertEquals("6", s.format().trim());
        assertEquals("Refreshes once the fetch completes", 2, fetches.get());
    }

    @Test
    public void shows_a_question_mark_after_a_failed_fetch_until_one_succeeds() {
        BrokerLagSampler s = sampler(0);
        nextLag = 100;
        s.refresh();
        s.awaitFetch();
        assertEquals("100", s.format().trim());

        failNext = true;
        s.refresh();
        s.awaitFetch();
        assertEquals("?", s.format().trim());

        failNext = false;
        nextLag = 200;
        s.refresh();
        s.awaitFetch();
        assertEquals("200", s.format().trim());
    }

    @Test
    public void waits_the_minimum_interval_between_fetch_starts() {
        BrokerLagSampler s = sampler(30_000);
        nextLag = 1;
        s.refresh(); // at 0s
        s.awaitFetch();

        nextLag = 2;
        clock.set(29_999);
        s.refresh();
        s.awaitFetch();
        assertEquals(1, fetches.get());
        assertEquals("1", s.format().trim());

        clock.set(30_000);
        s.refresh();
        s.awaitFetch();
        assertEquals(2, fetches.get());
        assertEquals("2", s.format().trim());
    }

    @Test
    public void close_abandons_a_stuck_fetch_and_later_refreshes_do_nothing() throws Exception {
        BrokerLagSampler s = sampler(0);
        gate = new CountDownLatch(1); // never released
        s.refresh();
        Thread.sleep(50);
        s.close();
        awaitShown(s, "?"); // the interrupted fetch gave up
        s.refresh(); // must not throw
        s.awaitFetch();
        assertEquals(1, fetches.get());
    }
}
