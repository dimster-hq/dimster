package dev.dimster;

import dev.dimster.engines.correctness.CorrectnessResult;
import dev.dimster.engines.drainbacklog.DrainBacklogResult;
import dev.dimster.engines.drainbacklog.DrainCompletion;
import dev.dimster.engines.explore.ExploreResult;
import dev.dimster.engines.run.RunResult;
import org.junit.Test;

import java.util.List;

import static org.junit.Assert.*;

public class WorkloadSummaryFormatterTest {

    @Test
    public void formatsDrainBacklogSummaryIncludingReuseAndTimeout() {
        var result = new DrainBacklogResult();
        var sr = new DrainBacklogResult.ScenarioResult();
        sr.name = "default";

        var t1 = new DrainBacklogResult.TestOutcome();
        t1.label = "No projection";
        t1.drain.backlogSizeBytes = 50_185_000_000L;
        t1.drain.buildDurationMs = 120_000L;
        t1.drain.drainDurationMs = 98_000L;
        t1.drain.endedBy = DrainCompletion.EndedBy.RECORDS;

        var t2 = new DrainBacklogResult.TestOutcome();
        t2.label = "1 narrow";
        t2.drain.backlogSizeBytes = 50_185_000_000L;
        t2.drain.reusedBacklogFrom = 0;
        t2.drain.drainDurationMs = 6_000L;
        t2.drain.endedBy = DrainCompletion.EndedBy.RECORDS;

        var t3 = new DrainBacklogResult.TestOutcome();
        t3.label = "Slow";
        t3.drain.backlogSizeBytes = 50_185_000_000L;
        t3.drain.reusedTopic = Boolean.TRUE;
        t3.drain.drainTimeoutMinutes = 20;
        t3.drain.endedBy = DrainCompletion.EndedBy.TIMEOUT;

        sr.tests.addAll(List.of(t1, t2, t3));
        result.scenarioResults.add(sr);

        List<String> lines = WorkloadSummaryFormatter.forDrainBacklog(result);
        assertEquals(3, lines.size());
        assertTrue(lines.get(0).contains("1/3"));
        assertTrue(lines.get(0).contains("No projection"));
        assertTrue(lines.get(0).contains("50,185 MB"));
        assertTrue(lines.get(0).contains("drained in  98s"));
        assertTrue(lines.get(0).contains("(built in 2m 00s)"));

        assertTrue(lines.get(1).contains("2/3"));
        assertTrue(lines.get(1).contains("drained in   6s"));
        assertTrue(lines.get(1).contains("(reused)"));

        assertTrue(lines.get(2).contains("TIMED OUT (20m)"));
        assertTrue(lines.get(2).contains("(kept topics)"));
    }

    @Test
    public void formatsRunSummaryAndSeparatesMergedRepeats() {
        var result = new RunResult();

        var s1 = new RunResult.ScenarioResult();
        s1.name = "proj (run 1)";
        var e1 = new RunResult.TestEntry();
        e1.label = "All fields";
        e1.results.publishRate.addAll(List.of(100_000.0, 100_000.0));
        e1.results.consumeRate.addAll(List.of(99_900.0, 100_100.0));
        e1.results.publishBytesRate.addAll(List.of(59.5, 59.5));
        e1.results.aggregatedPublishLatency99pct = 110.9;
        e1.results.aggregatedEndToEndLatency99pct = 114.7;
        s1.tests.add(e1);

        var merged = new RunResult.ScenarioResult();
        merged.name = "proj (merged)";
        merged.tests.add(e1);

        result.scenarioResults.addAll(List.of(s1, merged));

        List<String> lines = WorkloadSummaryFormatter.forRun(result);
        assertEquals(3, lines.size());
        assertTrue(lines.get(0).contains("1/1"));
        assertTrue(lines.get(0).contains("100,000 msg/s"));
        assertTrue(lines.get(0).contains("59.5 MB/s"));
        assertTrue(lines.get(0).contains("pub p99= 110.9ms"));
        assertTrue(lines.get(0).contains("e2e p99= 114.7ms"));
        assertEquals("Merged averages:", lines.get(1));
        assertTrue(lines.get(2).contains("avg"));
    }

    @Test
    public void formatsExploreSummary() {
        var result = new ExploreResult();
        var sr = new ExploreResult.ScenarioResult();
        sr.name = "classic";
        var o = new ExploreResult.TestOutcome();
        o.label = "1 topic";
        o.peakSustainableRate = 125_000.0;
        o.peakSustainableThroughputMBs = 125.0;
        o.publishLatency.p99 = 12.3;
        o.endToEndLatency.p99 = 24.5;
        o.converged = true;
        o.reason = "converged";
        sr.tests.add(o);
        result.scenarioResults.add(sr);

        List<String> lines = WorkloadSummaryFormatter.forExplore(result);
        assertEquals(1, lines.size());
        assertTrue(lines.get(0).contains("peak   125,000 msg/s (125.0 MB/s)"));
        assertTrue(lines.get(0).contains("[converged]"));
    }

    @Test
    public void formatsCorrectnessSummary() {
        var result = new CorrectnessResult();
        var sr = new CorrectnessResult.ScenarioResult();
        sr.name = "default";
        var ok = new CorrectnessResult.TestOutcome();
        ok.label = "cg-test";
        ok.correctness.passed = true;
        ok.correctness.totalSent = 1_200_000L;
        ok.correctness.totalReceived = 1_200_000L;
        sr.tests.add(ok);

        var bad = new CorrectnessResult.TestOutcome();
        bad.label = "share-test";
        bad.correctness.passed = false;
        bad.correctness.totalSent = 500_000L;
        bad.correctness.totalReceived = 499_990L;
        bad.correctness.lostMessages = 10L;
        bad.correctness.duplicateCount = 3L;
        sr.tests.add(bad);
        result.scenarioResults.add(sr);

        List<String> lines = WorkloadSummaryFormatter.forCorrectness(result);
        assertEquals(2, lines.size());
        assertTrue(lines.get(0).contains("PASSED"));
        assertTrue(lines.get(0).contains("sent=1,200,000"));
        assertTrue(lines.get(1).contains("FAILED"));
        assertTrue(lines.get(1).contains("lost=10"));
        assertTrue(lines.get(1).contains("dup=3"));
    }
}
