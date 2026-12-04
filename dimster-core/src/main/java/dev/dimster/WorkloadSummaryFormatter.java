package dev.dimster;

import dev.dimster.engines.correctness.CorrectnessResult;
import dev.dimster.engines.drainbacklog.DrainBacklogResult;
import dev.dimster.engines.drainbacklog.DrainCompletion;
import dev.dimster.engines.explore.ExploreResult;
import dev.dimster.engines.run.RunResult;
import dev.dimster.utils.CoordinatorLog;

import java.util.ArrayList;
import java.util.List;
import java.util.Locale;

/**
 * Formats end-of-workload summary rows for the coordinator log's closing banner.
 *
 * <p>Lives alongside {@link BenchmarkRunner} so result-type knowledge stays out of
 * the engine-agnostic {@link CoordinatorLog} helper while remaining pure and unit-testable.
 */
final class WorkloadSummaryFormatter {

    private static final String MERGED_SUFFIX = " (merged)";

    private WorkloadSummaryFormatter() {}

    /** Formats summary lines for a completed drain-backlog result. */
    static List<String> forDrainBacklog(DrainBacklogResult result) {
        if (result == null || result.scenarioResults == null) return List.of();
        List<Row<DrainBacklogResult.TestOutcome>> rows = new ArrayList<>();
        List<Row<DrainBacklogResult.TestOutcome>> mergedRows = new ArrayList<>();
        boolean multiScenario = countExecutedScenarios(result.scenarioResults, s -> s.name) > 1;
        for (var sr : result.scenarioResults) {
            var target = isMerged(sr.name) ? mergedRows : rows;
            for (var t : sr.tests) {
                target.add(new Row<>(sr.name, t));
            }
        }
        return renderDrainBacklogRows(rows, mergedRows, multiScenario);
    }

    /** Formats summary lines for a completed run-mode result. */
    static List<String> forRun(RunResult result) {
        if (result == null || result.scenarioResults == null) return List.of();
        List<Row<RunResult.TestEntry>> rows = new ArrayList<>();
        List<Row<RunResult.TestEntry>> mergedRows = new ArrayList<>();
        boolean multiScenario = countExecutedScenarios(result.scenarioResults, s -> s.name) > 1;
        for (var sr : result.scenarioResults) {
            var target = isMerged(sr.name) ? mergedRows : rows;
            for (var t : sr.tests) {
                target.add(new Row<>(sr.name, t));
            }
        }
        return renderRunRows(rows, mergedRows, multiScenario);
    }

    /** Formats summary lines for a completed explore-limits result. */
    static List<String> forExplore(ExploreResult result) {
        if (result == null || result.scenarioResults == null) return List.of();
        List<Row<ExploreResult.TestOutcome>> rows = new ArrayList<>();
        List<Row<ExploreResult.TestOutcome>> mergedRows = new ArrayList<>();
        boolean multiScenario = countExecutedScenarios(result.scenarioResults, s -> s.name) > 1;
        for (var sr : result.scenarioResults) {
            var target = isMerged(sr.name) ? mergedRows : rows;
            for (var t : sr.tests) {
                target.add(new Row<>(sr.name, t));
            }
        }
        return renderExploreRows(rows, mergedRows, multiScenario);
    }

    /** Formats summary lines for a completed correctness result. */
    static List<String> forCorrectness(CorrectnessResult result) {
        if (result == null || result.scenarioResults == null) return List.of();
        List<Row<CorrectnessResult.TestOutcome>> rows = new ArrayList<>();
        List<Row<CorrectnessResult.TestOutcome>> mergedRows = new ArrayList<>();
        boolean multiScenario = countExecutedScenarios(result.scenarioResults, s -> s.name) > 1;
        for (var sr : result.scenarioResults) {
            var target = isMerged(sr.name) ? mergedRows : rows;
            for (var t : sr.tests) {
                target.add(new Row<>(sr.name, t));
            }
        }
        return renderCorrectnessRows(rows, mergedRows, multiScenario);
    }

    // ─── Drain-backlog rendering ───────────────────────────────────────

    private static List<String> renderDrainBacklogRows(
            List<Row<DrainBacklogResult.TestOutcome>> rows,
            List<Row<DrainBacklogResult.TestOutcome>> mergedRows,
            boolean multiScenario) {
        int labelWidth = maxLabelWidth(rows, mergedRows, r -> formatLabel(r.scenario, r.item.label, multiScenario));
        List<String> out = new ArrayList<>();
        int total = rows.size();
        for (int i = 0; i < total; i++) {
            var r = rows.get(i);
            String label = formatLabel(r.scenario, r.item.label, multiScenario);
            out.add(formatDrainLine(indexTag(i + 1, total), label, labelWidth, r.item.drain));
        }
        if (!mergedRows.isEmpty()) {
            out.add("Merged averages:");
            for (var r : mergedRows) {
                String label = formatLabel(r.scenario, r.item.label, true);
                out.add(formatDrainLine("  avg", label, labelWidth, r.item.drain));
            }
        }
        return out;
    }

    private static String formatDrainLine(String prefix, String label, int labelWidth,
                                          DrainBacklogResult.DrainData d) {
        long mb = d.backlogSizeBytes / 1_000_000L;
        long drainSecs = d.drainDurationMs / 1_000L;
        String outcome = d.endedBy == DrainCompletion.EndedBy.TIMEOUT
                ? String.format(Locale.US, "TIMED OUT (%dm)", d.drainTimeoutMinutes)
                : String.format(Locale.US, "drained in %3ds", drainSecs);
        String origin = drainOriginTag(d);
        String suffix = origin.isEmpty() ? "" : "  (" + origin + ")";
        return String.format(Locale.US, "%s  %-" + labelWidth + "s  %,7d MB  %s%s",
                prefix, label, mb, outcome, suffix);
    }

    private static String drainOriginTag(DrainBacklogResult.DrainData d) {
        if (d.reusedBacklogFrom != null) {
            return "reused";
        }
        if (Boolean.TRUE.equals(d.reusedTopic)) {
            return "kept topics";
        }
        if (d.buildDurationMs > 0) {
            return "built in " + CoordinatorLog.formatDuration(d.buildDurationMs);
        }
        return "";
    }

    // ─── Run-mode rendering ────────────────────────────────────────────

    private static List<String> renderRunRows(
            List<Row<RunResult.TestEntry>> rows,
            List<Row<RunResult.TestEntry>> mergedRows,
            boolean multiScenario) {
        int labelWidth = maxLabelWidth(rows, mergedRows, r -> formatLabel(r.scenario, r.item.label, multiScenario));
        List<String> out = new ArrayList<>();
        int total = rows.size();
        for (int i = 0; i < total; i++) {
            var r = rows.get(i);
            String label = formatLabel(r.scenario, r.item.label, multiScenario);
            out.add(formatRunLine(indexTag(i + 1, total), label, labelWidth, r.item.results));
        }
        if (!mergedRows.isEmpty()) {
            out.add("Merged averages:");
            for (var r : mergedRows) {
                String label = formatLabel(r.scenario, r.item.label, true);
                out.add(formatRunLine("  avg", label, labelWidth, r.item.results));
            }
        }
        return out;
    }

    private static String formatRunLine(String prefix, String label, int labelWidth,
                                        TestResult.PerformanceResults r) {
        double avgPubRate = mean(r.publishRate);
        double avgConsRate = mean(r.consumeRate);
        double avgPubMBs = mean(r.publishBytesRate);
        return String.format(Locale.US,
                "%s  %-" + labelWidth + "s  pub %,9.0f msg/s (%5.1f MB/s)  cons %,9.0f msg/s  pub p99=%6.1fms  e2e p99=%6.1fms",
                prefix, label, avgPubRate, avgPubMBs, avgConsRate,
                r.aggregatedPublishLatency99pct, r.aggregatedEndToEndLatency99pct);
    }

    // ─── Explore rendering ─────────────────────────────────────────────

    private static List<String> renderExploreRows(
            List<Row<ExploreResult.TestOutcome>> rows,
            List<Row<ExploreResult.TestOutcome>> mergedRows,
            boolean multiScenario) {
        int labelWidth = maxLabelWidth(rows, mergedRows, r -> formatLabel(r.scenario, r.item.label, multiScenario));
        List<String> out = new ArrayList<>();
        int total = rows.size();
        for (int i = 0; i < total; i++) {
            var r = rows.get(i);
            String label = formatLabel(r.scenario, r.item.label, multiScenario);
            out.add(formatExploreLine(indexTag(i + 1, total), label, labelWidth, r.item));
        }
        if (!mergedRows.isEmpty()) {
            out.add("Merged averages:");
            for (var r : mergedRows) {
                String label = formatLabel(r.scenario, r.item.label, true);
                out.add(formatExploreLine("  avg", label, labelWidth, r.item));
            }
        }
        return out;
    }

    private static String formatExploreLine(String prefix, String label, int labelWidth,
                                            ExploreResult.TestOutcome o) {
        String reason = o.reason != null ? o.reason : (o.converged ? "converged" : "failed");
        return String.format(Locale.US,
                "%s  %-" + labelWidth + "s  peak %,9.0f msg/s (%5.1f MB/s)  pub p99=%5.1fms  e2e p99=%5.1fms  [%s]",
                prefix, label, o.peakSustainableRate, o.peakSustainableThroughputMBs,
                o.publishLatency.p99, o.endToEndLatency.p99, reason);
    }

    // ─── Correctness rendering ─────────────────────────────────────────

    private static List<String> renderCorrectnessRows(
            List<Row<CorrectnessResult.TestOutcome>> rows,
            List<Row<CorrectnessResult.TestOutcome>> mergedRows,
            boolean multiScenario) {
        int labelWidth = maxLabelWidth(rows, mergedRows, r -> formatLabel(r.scenario, r.item.label, multiScenario));
        List<String> out = new ArrayList<>();
        int total = rows.size();
        for (int i = 0; i < total; i++) {
            var r = rows.get(i);
            String label = formatLabel(r.scenario, r.item.label, multiScenario);
            out.add(formatCorrectnessLine(indexTag(i + 1, total), label, labelWidth, r.item.correctness));
        }
        if (!mergedRows.isEmpty()) {
            out.add("Merged averages:");
            for (var r : mergedRows) {
                String label = formatLabel(r.scenario, r.item.label, true);
                out.add(formatCorrectnessLine("  avg", label, labelWidth, r.item.correctness));
            }
        }
        return out;
    }

    private static String formatCorrectnessLine(String prefix, String label, int labelWidth,
                                                CorrectnessResult.CorrectnessData c) {
        String status = c.passed ? "PASSED" : "FAILED";
        return String.format(Locale.US,
                "%s  %-" + labelWidth + "s  %-6s  sent=%,d  recv=%,d  lost=%,d  dup=%,d  ooo=%,d  crc=%,d",
                prefix, label, status, c.totalSent, c.totalReceived,
                c.lostMessages, c.duplicateCount, c.outOfOrderCount, c.crcFailureCount);
    }

    // ─── Shared helpers ────────────────────────────────────────────────

    private record Row<T>(String scenario, T item) {}

    private static boolean isMerged(String scenarioName) {
        return scenarioName != null && scenarioName.endsWith(MERGED_SUFFIX);
    }

    private static <S> int countExecutedScenarios(List<S> scenarios, java.util.function.Function<S, String> nameOf) {
        int count = 0;
        for (S s : scenarios) {
            if (!isMerged(nameOf.apply(s))) count++;
        }
        return count;
    }

    private static String formatLabel(String scenario, String label, boolean includeScenario) {
        String safeLabel = label != null ? label : "(unnamed)";
        if (includeScenario && scenario != null && !scenario.isBlank() && !"default".equals(scenario)) {
            return scenario + " / " + safeLabel;
        }
        return safeLabel;
    }

    private static String indexTag(int oneBased, int total) {
        int digits = String.valueOf(total).length();
        return String.format("%" + digits + "d/%d", oneBased, total);
    }

    private static <T> int maxLabelWidth(List<Row<T>> rows, List<Row<T>> mergedRows,
                                         java.util.function.Function<Row<T>, String> labelFn) {
        int max = 12;
        for (var r : rows) max = Math.max(max, labelFn.apply(r).length());
        for (var r : mergedRows) max = Math.max(max, labelFn.apply(r).length());
        return Math.min(max, 40);
    }

    private static double mean(List<Double> values) {
        if (values == null || values.isEmpty()) return 0.0;
        double sum = 0.0;
        for (Double v : values) {
            if (v != null) sum += v;
        }
        return sum / values.size();
    }
}
