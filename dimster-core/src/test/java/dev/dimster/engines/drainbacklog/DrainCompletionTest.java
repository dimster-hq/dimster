package dev.dimster.engines.drainbacklog;

import dev.dimster.engines.drainbacklog.DrainCompletion.End;
import dev.dimster.engines.drainbacklog.DrainCompletion.EndedBy;
import org.junit.Test;

import java.util.Optional;

import static org.junit.Assert.*;

/**
 * When a drain ends, and the end time it records. Times are millis after a
 * drain start of 0; the backlog is far above the threshold unless a test
 * says otherwise, as in a filtered drain that never reaches its count.
 */
public class DrainCompletionTest {

    private static final long THRESHOLD = 1000;
    private static final long FAR = 1_000_000;

    private static DrainCompletion completion(int idleSeconds, int timeoutMinutes) {
        return new DrainCompletion(0, 0, THRESHOLD, idleSeconds, timeoutMinutes);
    }

    @Test
    public void ends_on_the_record_count_when_it_is_observed() {
        DrainCompletion c = completion(30, 0);
        assertEquals(Optional.empty(), c.observe(500, FAR, 10));
        assertEquals(Optional.of(new End(EndedBy.RECORDS, 1000)), c.observe(1000, THRESHOLD, 20));
    }

    @Test
    public void the_record_count_wins_over_an_idle_period() {
        // An unfiltered drain that went quiet with its last few records received.
        DrainCompletion c = completion(5, 0);
        c.observe(1000, FAR, 10);
        assertEquals(EndedBy.RECORDS, c.observe(9000, 0, 10).orElseThrow().endedBy());
    }

    @Test
    public void an_idle_end_is_dated_back_to_the_last_receive() {
        DrainCompletion c = completion(5, 0);
        c.observe(1000, FAR, 10);
        c.observe(2000, FAR, 20); // the last receive
        assertEquals(Optional.empty(), c.observe(6500, FAR, 20));
        assertEquals(Optional.of(new End(EndedBy.IDLE, 2000)), c.observe(7000, FAR, 20));
    }

    @Test
    public void each_receive_restarts_the_idle_period() {
        // Gaps shorter than the idle period, e.g. runs of filtered-out records, don't end the drain.
        DrainCompletion c = completion(5, 0);
        for (long t = 4000; t <= 40_000; t += 4000) {
            assertEquals(Optional.empty(), c.observe(t, FAR, t));
        }
    }

    @Test
    public void with_no_receive_the_idle_end_is_the_drain_start() {
        // A Flink drain whose query kept nothing: the drain has nothing to time.
        DrainCompletion c = new DrainCompletion(100, 7, THRESHOLD, 5, 0);
        assertEquals(Optional.empty(), c.observe(5000, FAR, 7));
        assertEquals(Optional.of(new End(EndedBy.IDLE, 100)), c.observe(5100, FAR, 7));
    }

    @Test
    public void without_an_idle_period_a_quiet_drain_runs_to_the_timeout() {
        DrainCompletion c = completion(0, 1);
        c.observe(1000, FAR, 10);
        assertEquals(Optional.empty(), c.observe(59_999, FAR, 10));
        assertEquals(Optional.of(new End(EndedBy.TIMEOUT, 60_000)), c.observe(60_000, FAR, 10));
    }

    @Test
    public void times_out_while_records_still_trickle_in() {
        DrainCompletion c = completion(5, 1);
        for (long t = 1000; t < 60_000; t += 1000) {
            assertEquals(Optional.empty(), c.observe(t, FAR, t));
        }
        assertEquals(EndedBy.TIMEOUT, c.observe(60_000, FAR, 60_000).orElseThrow().endedBy());
    }

    @Test
    public void with_neither_a_quiet_drain_never_ends_but_on_its_count() {
        DrainCompletion c = completion(0, 0);
        assertEquals(Optional.empty(), c.observe(3_600_000, FAR, 0));
    }
}
