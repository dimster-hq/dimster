package dev.dimster.utils;

import org.slf4j.Logger;

import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Locale;

/**
 * Pure formatting and logging helpers for coordinator lifecycle output.
 *
 * <p>Provides a uniform three-tier visual hierarchy across {@code BenchmarkRunner},
 * {@code BaseEngine}, all four benchmark engines, hooks, and cluster helpers:
 * <ul>
 *   <li>Tier 1 ({@code ═}): workload start and completion banners</li>
 *   <li>Tier 2 ({@code ━}): pre-build, warm-up, and test-point START/END envelopes</li>
 *   <li>Tier 3 ({@code ──}): indented sub-phases ({@code Config}, {@code Setup},
 *       {@code Hooks}, {@code Drain}, {@code Teardown}, {@code Cooldown}) with
 *       4-space detail indentation matching build/drain tables</li>
 * </ul>
 * Kept stateless and engine-agnostic so every package can depend on it without cycles.
 */
public final class CoordinatorLog {

    public static final int BANNER_WIDTH = 74;
    public static final String PHASE_INDENT = "  ";
    public static final String DETAIL_INDENT = "    ";
    public static final String HOOK_OUTPUT_PREFIX = "      | ";

    private CoordinatorLog() {}

    /** Full-width horizontal rule of {@code ch}. */
    public static String bannerRule(char ch) {
        return String.valueOf(ch).repeat(BANNER_WIDTH);
    }

    /** Tier-2 section banner padded to {@link #BANNER_WIDTH} with {@code ━}. */
    public static String sectionBanner(String title) {
        String prefix = "━━━ " + title + " ";
        int pad = Math.max(3, BANNER_WIDTH - prefix.length());
        return prefix + "━".repeat(pad);
    }

    /** Tier-3 sub-phase heading indented under a section banner. */
    public static String subPhase(String title) {
        return PHASE_INDENT + "── " + title + " ──";
    }

    /** Detail line indented beneath a sub-phase heading. */
    public static String detail(String message) {
        return DETAIL_INDENT + message;
    }

    /** Builds the title text for a test-point START banner. */
    public static String testPointStartTitle(int index, int total, String label,
                                             String scenarioName, int scenarioIndex, int totalScenarios) {
        if (totalScenarios > 1 && scenarioName != null && !scenarioName.isBlank()) {
            return String.format("TEST POINT %d/%d START [Scenario %d/%d: %s]: %s",
                    index + 1, total, scenarioIndex + 1, totalScenarios, scenarioName, label);
        }
        return String.format("TEST POINT %d/%d START: %s", index + 1, total, label);
    }

    /** Builds the title text for a test-point END banner, with optional headline summary. */
    public static String testPointEndTitle(int index, int total, String label,
                                           String summary, long durationMs) {
        String dur = formatDuration(durationMs);
        if (summary != null && !summary.isBlank()) {
            return String.format("TEST POINT %d/%d END: %s | %s (%s)",
                    index + 1, total, label, summary, dur);
        }
        return String.format("TEST POINT %d/%d END: %s (%s)",
                index + 1, total, label, dur);
    }

    /** Formats a millisecond duration into human-friendly units ({@code 10ms}, {@code 4.4s}, {@code 2m 41s}, {@code 1h 05m 12s}). */
    public static String formatDuration(long millis) {
        long clamped = Math.max(0L, millis);
        if (clamped < 1_000L) {
            return clamped + "ms";
        }
        if (clamped < 60_000L) {
            double secs = clamped / 1000.0;
            // Guard against 59.96s rounding to "60.0s" instead of "1m 00s".
            if (secs >= 59.95) {
                return "1m 00s";
            }
            return String.format(Locale.US, "%.1fs", secs);
        }
        long totalSeconds = (clamped + 500L) / 1_000L;
        return formatWholeSeconds(totalSeconds);
    }

    /** Formats whole seconds into {@code 6s}, {@code 2m 00s}, or {@code 1h 05m 12s}. */
    public static String formatSeconds(long seconds) {
        long clamped = Math.max(0L, seconds);
        if (clamped < 60L) {
            return clamped + "s";
        }
        return formatWholeSeconds(clamped);
    }

    private static String formatWholeSeconds(long totalSeconds) {
        long hours = totalSeconds / 3_600L;
        long mins = (totalSeconds % 3_600L) / 60L;
        long secs = totalSeconds % 60L;
        if (hours > 0) {
            return String.format("%dh %02dm %02ds", hours, mins, secs);
        }
        return String.format("%dm %02ds", mins, secs);
    }

    /** Comma-separates integer counts using US grouping ({@code 85,495,041}). */
    public static String formatCount(long value) {
        return String.format(Locale.US, "%,d", value);
    }

    /** Simple singular/plural formatter ({@code "1 topic"}, {@code "6 topics"}). */
    public static String plural(long count, String singular) {
        return count == 1 ? "1 " + singular : formatCount(count) + " " + singular + "s";
    }

    /** Summarizes a topic collection with count and bounded names ({@code "1 topic: foo"} or {@code "50 topics (a .. z)"}). */
    public static String summarizeTopics(Collection<String> topics) {
        if (topics == null || topics.isEmpty()) {
            return "0 topics";
        }
        List<String> list = topics instanceof List<String> l ? l : new ArrayList<>(topics);
        int n = list.size();
        if (n == 1) {
            return "1 topic: " + list.get(0);
        }
        if (n <= 3) {
            return n + " topics: " + String.join(", ", list);
        }
        return formatCount(n) + " topics (" + list.get(0) + " .. " + list.get(n - 1) + ")";
    }

    /** Compact inline rendering of topic names without overflowing log lines on large topic counts. */
    public static String compactTopics(Collection<String> topics) {
        if (topics == null || topics.isEmpty()) {
            return "none";
        }
        List<String> list = topics instanceof List<String> l ? l : new ArrayList<>(topics);
        int n = list.size();
        if (n == 1) {
            return list.get(0);
        }
        if (n <= 3) {
            return String.join(", ", list);
        }
        return formatCount(n) + " topics (" + list.get(0) + " .. " + list.get(n - 1) + ")";
    }

    /**
     * Combines resource deletion and retention counts into a single human-readable
     * line for setup/teardown logs, or returns empty string when nothing happened.
     */
    public static String formatCleanupSummary(int deletedConsumerGroups, int deletedShareGroups,
                                              int deletedTopics, int keptTopics, boolean leftover) {
        List<String> deleted = new ArrayList<>();
        String adj = leftover ? "leftover " : "";
        if (deletedConsumerGroups > 0) {
            deleted.add(plural(deletedConsumerGroups, adj + "consumer group"));
        }
        if (deletedShareGroups > 0) {
            deleted.add(plural(deletedShareGroups, adj + "share group"));
        }
        if (deletedTopics > 0) {
            deleted.add(plural(deletedTopics, adj + "topic"));
        }
        if (deleted.isEmpty() && keptTopics <= 0) {
            return "";
        }
        if (deleted.isEmpty()) {
            return "Kept " + plural(keptTopics, "topic") + " for reuse";
        }
        String base = "Deleted " + String.join(", ", deleted);
        if (keptTopics > 0) {
            return base + " (keeping " + plural(keptTopics, "topic") + " for reuse)";
        }
        return base;
    }

    // ─── Logger emission helpers ───────────────────────────────────────

    /** Emits a Tier-1 workload start banner with a trailing blank separator line. */
    public static void logWorkloadStart(Logger log, String modeLabel, String workloadName,
                                        int testPointCount, int startTestPoint) {
        String countPart = "";
        if (testPointCount > 0) {
            String tests = plural(testPointCount, "test");
            countPart = startTestPoint > 0
                    ? " (" + tests + ", resuming from " + (startTestPoint + 1) + ")"
                    : " (" + tests + ")";
        }
        String rule = bannerRule('═');
        log.info(rule);
        log.info("{}: {}{}", modeLabel, workloadName, countPart);
        log.info("{}\n", rule);
    }

    /** Emits a Tier-1 workload completion banner with optional summary rows and saved path. */
    public static void logWorkloadComplete(Logger log, String modeLabel, String workloadName,
                                           long durationMs, List<String> summaryLines, String savedPath) {
        String rule = bannerRule('═');
        log.info(rule);
        log.info("{} COMPLETE: {} ({})", modeLabel, workloadName, formatDuration(durationMs));
        if (summaryLines != null) {
            for (String line : summaryLines) {
                log.info("  {}", line);
            }
        }
        if (savedPath != null && !savedPath.isBlank()) {
            log.info("  Saved: {}", savedPath);
        }
        log.info(rule);
    }

    /** Emits a Tier-2 section START banner. */
    public static void logSectionStart(Logger log, String title) {
        log.info(sectionBanner(title));
    }

    /** Emits a Tier-2 section END banner followed by a clean blank separator line. */
    public static void logSectionEnd(Logger log, String title) {
        log.info("{}\n", sectionBanner(title));
    }

    /** Emits a Tier-3 sub-phase header. */
    public static void logSubPhase(Logger log, String title) {
        log.info(subPhase(title));
    }

    /** Emits a full test-point config block under {@code ── Config ──}, aligned line-by-line. */
    public static void logConfig(Logger log, String toLogString) {
        logSubPhase(log, "Config");
        if (toLogString == null || toLogString.isEmpty()) {
            return;
        }
        for (String line : toLogString.split("\n")) {
            log.info("{}", line);
        }
    }
}
