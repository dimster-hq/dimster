package dev.dimster.metrics;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.concurrent.CancellationException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.LongSupplier;

/**
 * Fetches broker-reported group lag for the 'lag' column of an engine's
 * progress table (drain-backlog, correctness drains), waiting a bounded time
 * for each fetch.
 *
 * <p>Lag is an admin call to the brokers: usually quick, but tens of seconds
 * when their network threads are saturated. Fetched inline, a slow call
 * delayed the engine's loop: its samples, and the polls that detect a
 * drain's end. Here each sample starts a fetch on the sampler's thread
 * ({@link #refresh}), does its other work, then waits for the fetch, but no
 * longer than {@code maxWaitMs} after it started ({@link #awaitFetch}). A
 * quick fetch so shows the lag as of the sample; a slow one shows the
 * previous value, marked with its age, and keeps running in the background.
 * At most one fetch is in flight, so a slow broker gets fewer requests
 * rather than a queue of them.
 *
 * <p>The lag is only displayed: nothing decides anything from it. Used from
 * one engine thread; the fetch runs on the sampler's own thread.
 */
public final class BrokerLagSampler implements AutoCloseable {

    private static final Logger log = LoggerFactory.getLogger(BrokerLagSampler.class);

    /**
     * How long the engines wait for a fetch before showing the previous
     * value: long enough for a healthy broker, short enough that a slow one
     * barely delays a sample.
     */
    public static final long DEFAULT_MAX_WAIT_MS = 2_000;

    /** The column width of the progress tables' lag column. */
    private static final int WIDTH = 14;

    /** A fetched lag and when its fetch started (epoch millis). */
    private record Sample(long lag, long fetchedAtMs) {}

    private final LongSupplier fetch;
    private final long minRefreshIntervalMs;
    private final long maxWaitMs;
    private final LongSupplier clock;
    private final ExecutorService executor;
    private final AtomicBoolean inFlight = new AtomicBoolean();

    // Written by the fetch thread, read by the engine's thread.
    private volatile Sample latest;          // null until a fetch succeeds
    private volatile boolean lastFetchFailed;
    // Set by close(): a fetch it interrupts fails without a warning.
    private volatile boolean closed;

    // Engine thread only.
    private Future<?> lastFetch;             // null until a fetch starts
    private long lastFetchStartMs;

    /**
     * @param fetch                total lag across the groups; throws on failure
     * @param minRefreshIntervalMs the minimum time between fetch starts, 0 to
     *                             start one on every {@link #refresh} that has none in flight
     * @param maxWaitMs            how long after a fetch starts {@link #awaitFetch} stops waiting for it
     */
    public BrokerLagSampler(LongSupplier fetch, long minRefreshIntervalMs, long maxWaitMs) {
        this(fetch, minRefreshIntervalMs, maxWaitMs, System::currentTimeMillis);
    }

    BrokerLagSampler(LongSupplier fetch, long minRefreshIntervalMs, long maxWaitMs, LongSupplier clock) {
        this.fetch = fetch;
        this.minRefreshIntervalMs = minRefreshIntervalMs;
        this.maxWaitMs = maxWaitMs;
        this.clock = clock;
        this.executor = Executors.newSingleThreadExecutor(r -> {
            Thread t = new Thread(r, "broker-lag-sampler");
            t.setDaemon(true);
            return t;
        });
    }

    /**
     * Starts a fetch unless one is in flight or the last one started less
     * than the minimum refresh interval ago. Never blocks.
     */
    public void refresh() {
        long now = clock.getAsLong();
        boolean tooSoon = lastFetch != null && now - lastFetchStartMs < minRefreshIntervalMs;
        if (tooSoon || !inFlight.compareAndSet(false, true)) {
            return;
        }
        try {
            lastFetch = executor.submit(() -> runFetch(now));
        } catch (RejectedExecutionException e) {
            inFlight.set(false); // closed
            return;
        }
        lastFetchStartMs = now;
    }

    private void runFetch(long startedAtMs) {
        try {
            latest = new Sample(fetch.getAsLong(), startedAtMs);
            lastFetchFailed = false;
        } catch (RuntimeException e) {
            lastFetchFailed = true;
            if (!closed) log.warn("Failed to fetch broker lag: {}", e.getMessage());
        } finally {
            inFlight.set(false);
        }
    }

    /**
     * Waits for the last fetch started to complete, but no later than
     * {@code maxWaitMs} after it started: returns at once for a fetch already
     * past that, such as a slow one from an earlier sample.
     */
    public void awaitFetch() {
        Future<?> f = lastFetch;
        if (f == null || f.isDone()) return;
        long remainingMs = lastFetchStartMs + maxWaitMs - clock.getAsLong();
        if (remainingMs <= 0) return;
        try {
            f.get(remainingMs, TimeUnit.MILLISECONDS);
        } catch (TimeoutException | ExecutionException | CancellationException e) {
            // Slow (format() shows the previous value), failed (runFetch
            // recorded it) or abandoned by close().
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    /**
     * The latest lag, right-aligned to the lag column: {@code ---} before any
     * fetch completes and {@code ?} when the last fetch failed. While a fetch
     * is still in flight (after {@link #awaitFetch} gave up on it), the value
     * shown predates it, so its age is appended (e.g. {@code 1,234 (45s)}).
     */
    public String format() {
        boolean slow = inFlight.get();
        Sample s = latest;
        if (lastFetchFailed) return pad("?");
        if (s == null) return pad("---");
        if (slow) {
            long ageSeconds = (clock.getAsLong() - s.fetchedAtMs()) / 1000;
            return pad(String.format("%,d (%ds)", s.lag(), ageSeconds));
        }
        return pad(String.format("%,d", s.lag()));
    }

    private static String pad(String s) {
        return String.format("%" + WIDTH + "s", s);
    }

    /** Abandons any in-flight fetch: its thread is interrupted and is a daemon. */
    @Override
    public void close() {
        closed = true;
        executor.shutdownNow();
    }
}
