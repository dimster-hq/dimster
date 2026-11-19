package dev.dimster.engines.drainbacklog;

import java.util.Optional;

/**
 * Decides when a drain is over, and when it ended, from the consumers'
 * cumulative counters that {@link DrainBacklogEngine} polls during the drain.
 * Kept apart from the engine, which owns the polling and sampling, so the
 * rules can be tested without a cluster.
 *
 * <p>A drain ends on the first of:
 * <ul>
 *   <li>{@link EndedBy#RECORDS}: the consumers have received all but a few
 *       of the records they expect (one per record sent, per group). Ends
 *       when observed.</li>
 *   <li>{@link EndedBy#IDLE} (with {@code drainIdleSeconds}): no record has
 *       arrived for that long. For drains whose consumers receive fewer
 *       records than were sent, e.g. through a filtering Flink query or a
 *       broker-side filter, so the count is never reached. Ends, after the
 *       fact, at the last observed receive (or the drain start if none).</li>
 *   <li>{@link EndedBy#TIMEOUT} (with {@code drainTimeoutMinutes}): ends when
 *       observed, with the backlog not drained.</li>
 * </ul>
 * Receives are seen at the engine's polling resolution, so the idle end is
 * that precise. The engine fetches broker lag off its polling thread, so a
 * slow admin call doesn't coarsen it.
 */
public final class DrainCompletion {

    /** What ended a drain, as the results record it. */
    public enum EndedBy { RECORDS, IDLE, TIMEOUT }

    /** The end of a drain: why, and when (epoch millis). */
    record End(EndedBy endedBy, long atMs) {}

    private final long drainStartMs;
    private final long drainedThreshold;
    private final long idleMs;
    private final long timeoutMs;

    // The receive count last seen, and when it was first seen at that value.
    private long lastReceived;
    private long lastReceiveAtMs;

    /**
     * @param drainStartMs     when the drain clock started
     * @param receivedAtStart  the consumers' receive count then
     * @param drainedThreshold expected records still missing at or below which the drain is over
     * @param idleSeconds      drainIdleSeconds, 0 for no idle end
     * @param timeoutMinutes   drainTimeoutMinutes, 0 for no timeout
     */
    DrainCompletion(long drainStartMs, long receivedAtStart, long drainedThreshold,
                    int idleSeconds, int timeoutMinutes) {
        this.drainStartMs = drainStartMs;
        this.drainedThreshold = drainedThreshold;
        this.idleMs = idleSeconds * 1000L;
        this.timeoutMs = timeoutMinutes * 60_000L;
        this.lastReceived = receivedAtStart;
        this.lastReceiveAtMs = drainStartMs;
    }

    /**
     * Records one poll of the counters and returns the drain's end if it is over.
     *
     * @param nowMs     when the counters were read
     * @param remaining expected records not yet received (across groups)
     * @param received  the consumers' cumulative receive count
     */
    Optional<End> observe(long nowMs, long remaining, long received) {
        if (received != lastReceived) {
            lastReceived = received;
            lastReceiveAtMs = nowMs;
        }
        if (remaining <= drainedThreshold) {
            return Optional.of(new End(EndedBy.RECORDS, nowMs));
        }
        if (idleMs > 0 && nowMs - lastReceiveAtMs >= idleMs) {
            return Optional.of(new End(EndedBy.IDLE, lastReceiveAtMs));
        }
        if (timeoutMs > 0 && nowMs - drainStartMs >= timeoutMs) {
            return Optional.of(new End(EndedBy.TIMEOUT, nowMs));
        }
        return Optional.empty();
    }
}
