package dev.dimster.utils;

import dev.dimster.ProducerRateSchedule;

import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLongFieldUpdater;
import java.util.concurrent.locks.LockSupport;

/**
 * Rate limiter for workload-defined variable producer rates.
 *
 * It has the same shared-limiter role as {@link UniformRateLimiter}: all
 * producer threads on a worker acquire slots from one virtual timeline. The
 * difference is that each interval is calculated from the schedule at the
 * current intended send time, so ramps and oscillations remain smooth even
 * when several producer threads share the limiter.
 */
public final class ScheduledRateLimiter {

    private static final AtomicLongFieldUpdater<ScheduledRateLimiter> START_UPDATER =
            AtomicLongFieldUpdater.newUpdater(ScheduledRateLimiter.class, "start");
    private static final AtomicLongFieldUpdater<ScheduledRateLimiter> NEXT_TIME_UPDATER =
            AtomicLongFieldUpdater.newUpdater(ScheduledRateLimiter.class, "nextTime");
    private static final double ONE_SEC_IN_NS = TimeUnit.SECONDS.toNanos(1);
    private static final long MAX_FUTURE_RESERVATION_NS = TimeUnit.SECONDS.toNanos(1);
    private static final long RATE_RECHECK_NS = TimeUnit.MILLISECONDS.toNanos(100);

    private final ProducerRateSchedule schedule;
    // Immutable precompiled evaluator so acquire() runs in O(log S) with zero allocations.
    private final ProducerRateSchedule.Compiled compiled;
    private final boolean hasStartEpochMillis;
    private final long startEpochMillis;
    private volatile long start = Long.MIN_VALUE;
    private volatile long nextTime = Long.MIN_VALUE;

    public ScheduledRateLimiter(ProducerRateSchedule schedule) {
        this(schedule, null);
    }

    public ScheduledRateLimiter(ProducerRateSchedule schedule, Long startEpochMillis) {
        if (schedule == null) {
            throw new IllegalArgumentException("schedule cannot be null");
        }
        this.compiled = schedule.compile();
        this.schedule = schedule;
        this.hasStartEpochMillis = startEpochMillis != null;
        this.startEpochMillis = startEpochMillis != null ? startEpochMillis : 0L;
    }

    public ProducerRateSchedule schedule() {
        return schedule;
    }

    /**
     * Reserve and return the next intended send time. The CAS loop lets many
     * producer threads share the same limiter without serializing on a lock.
     */
    public long acquire() {
        long startNanos = ensureStarted();
        while (true) {
            long current = nextTime;
            if (current == Long.MIN_VALUE) {
                if (NEXT_TIME_UPDATER.compareAndSet(this, Long.MIN_VALUE, startNanos)) {
                    current = startNanos;
                } else {
                    continue;
                }
            }

            long now = System.nanoTime();
            long base = Math.max(current, now);
            double elapsedSeconds = elapsedSecondsAt(base, startNanos);
            double rate = compiled.rateAtSeconds(elapsedSeconds);
            if (rate <= 0.0) {
                parkBeforeRecheck(compiled.nanosUntilNextPositiveRate(elapsedSeconds));
                continue;
            }
            long intervalNs = Math.max(1L, Math.round(ONE_SEC_IN_NS / rate));
            if (intervalNs > MAX_FUTURE_RESERVATION_NS) {
                // Near-zero ramps can otherwise reserve a send time minutes
                // into the future. Recheck shortly so the limiter follows the
                // ramp as the wall-clock rate becomes materially positive.
                parkBeforeRecheck(intervalNs);
                continue;
            }

            long next = base + intervalNs;
            if (NEXT_TIME_UPDATER.compareAndSet(this, current, next)) {
                return base;
            }
        }
    }

    private long ensureStarted() {
        long existing = start;
        if (existing != Long.MIN_VALUE) {
            return existing;
        }
        long now = System.nanoTime();
        if (START_UPDATER.compareAndSet(this, Long.MIN_VALUE, now)) {
            return now;
        }
        return start;
    }

    private double elapsedSecondsAt(long intendedSendTimeNanos, long localStartNanos) {
        if (hasStartEpochMillis) {
            long elapsedMillis = System.currentTimeMillis() - startEpochMillis;
            return elapsedMillis <= 0L ? 0.0 : elapsedMillis / 1_000.0;
        }
        long elapsedNanos = intendedSendTimeNanos - localStartNanos;
        return elapsedNanos <= 0L ? 0.0 : elapsedNanos / ONE_SEC_IN_NS;
    }

    private static void parkBeforeRecheck(long requestedWaitNs) {
        long waitNs = Math.max(1L, Math.min(requestedWaitNs, RATE_RECHECK_NS));
        LockSupport.parkNanos(waitNs);
    }
}
