package dev.dimster;

import dev.dimster.engines.drainbacklog.DrainBacklogResult;
import dev.dimster.engines.drainbacklog.DrainCompletion.EndedBy;
import org.junit.Test;

import java.util.Arrays;

import static org.junit.Assert.*;

/** A merged drain-backlog repeat averages its runs' drains and reports the worst way one ended. */
public class RepeatMergerDrainTest {

    private static DrainBacklogResult.ScenarioResult run(int n, long drainMs, EndedBy endedBy) {
        var sr = new DrainBacklogResult.ScenarioResult();
        sr.name = "s (run " + n + ")";
        var outcome = new DrainBacklogResult.TestOutcome();
        outcome.label = "p";
        outcome.drain.drainDurationMs = drainMs;
        outcome.drain.endedBy = endedBy;
        outcome.drain.drainIdleSeconds = 30;
        sr.tests.add(outcome);
        return sr;
    }

    private static DrainBacklogResult.DrainData merged(DrainBacklogResult.ScenarioResult... runs) {
        var result = new DrainBacklogResult();
        result.scenarioResults.addAll(Arrays.asList(runs));
        RepeatMerger.mergeDrainBacklogRepeats(result);
        var merged = result.scenarioResults.getLast();
        assertEquals("s (merged)", merged.name);
        return merged.tests.getFirst().drain;
    }

    @Test
    public void runs_that_ended_alike_keep_their_end() {
        var drain = merged(run(1, 1000, EndedBy.IDLE), run(2, 3000, EndedBy.IDLE));
        assertEquals(2000, drain.drainDurationMs);
        assertEquals(EndedBy.IDLE, drain.endedBy);
        assertEquals(30, drain.drainIdleSeconds);
    }

    @Test
    public void one_timed_out_run_marks_the_merge_timed_out() {
        // Its average is then only a lower bound.
        assertEquals(EndedBy.TIMEOUT,
                merged(run(1, 1000, EndedBy.RECORDS), run(2, 3000, EndedBy.TIMEOUT)).endedBy);
    }

    @Test
    public void results_from_before_endedBy_merge_without_one() {
        assertNull(merged(run(1, 1000, null), run(2, 3000, null)).endedBy);
    }
}
