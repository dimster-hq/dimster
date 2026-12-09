package dev.dimster.utils;

import org.junit.Test;

import java.util.List;
import java.util.stream.IntStream;

import static org.junit.Assert.*;

public class CoordinatorLogTest {

    @Test
    public void bannerRuleHasConfiguredWidth() {
        String rule = CoordinatorLog.bannerRule('═');
        assertEquals(CoordinatorLog.BANNER_WIDTH, rule.length());
        assertTrue(rule.chars().allMatch(c -> c == '═'));
    }

    @Test
    public void sectionBannerPadsShortTitlesAndKeepsMinTailForLongTitles() {
        String shortBanner = CoordinatorLog.sectionBanner("TEST POINT 1/4 START: No projection");
        assertEquals(CoordinatorLog.BANNER_WIDTH, shortBanner.length());
        assertTrue(shortBanner.startsWith("━━━ TEST POINT 1/4 START: No projection "));
        assertTrue(shortBanner.endsWith("━━━"));

        String longTitle = "TEST POINT 1/10 START [Scenario 1/3: very-long-scenario-name]: very-long-label";
        String longBanner = CoordinatorLog.sectionBanner(longTitle);
        assertEquals("━━━ " + longTitle + " ━━━", longBanner);
    }

    @Test
    public void testPointTitlesIncludeScenarioOnlyWhenMultiScenario() {
        assertEquals("TEST POINT 1/4 START: No projection",
                CoordinatorLog.testPointStartTitle(0, 4, "No projection", "default", 0, 1));
        assertEquals("TEST POINT 2/10 START [Scenario 1/3: wide50]: 1 narrow",
                CoordinatorLog.testPointStartTitle(1, 10, "1 narrow", "wide50", 0, 3));

        assertEquals("TEST POINT 1/4 END: No projection | drained in 98s (2m 41s)",
                CoordinatorLog.testPointEndTitle(0, 4, "No projection", "drained in 98s", 161_400));
        assertEquals("TEST POINT 1/10 END: All fields (7m 53s)",
                CoordinatorLog.testPointEndTitle(0, 10, "All fields", null, 473_000));
    }

    @Test
    public void formatDurationCoversAllRangesAndRoundingEdge() {
        assertEquals("0ms", CoordinatorLog.formatDuration(-5));
        assertEquals("10ms", CoordinatorLog.formatDuration(10));
        assertEquals("999ms", CoordinatorLog.formatDuration(999));
        assertEquals("1.0s", CoordinatorLog.formatDuration(1_000));
        assertEquals("4.4s", CoordinatorLog.formatDuration(4_445));
        assertEquals("32.0s", CoordinatorLog.formatDuration(32_012));
        // 59,960ms must not round to "60.0s"
        assertEquals("1m 00s", CoordinatorLog.formatDuration(59_960));
        assertEquals("2m 00s", CoordinatorLog.formatDuration(120_487));
        assertEquals("4m 09s", CoordinatorLog.formatDuration(248_598));
        assertEquals("11m 26s", CoordinatorLog.formatDuration(686_200));
        assertEquals("1h 00m 00s", CoordinatorLog.formatDuration(3_599_600));
        assertEquals("1h 05m 12s", CoordinatorLog.formatDuration(3_912_000));
    }

    @Test
    public void formatSecondsAndPluralAndCount() {
        assertEquals("0s", CoordinatorLog.formatSeconds(-1));
        assertEquals("6s", CoordinatorLog.formatSeconds(6));
        assertEquals("2m 00s", CoordinatorLog.formatSeconds(120));
        assertEquals("1h 01m 05s", CoordinatorLog.formatSeconds(3_665));

        assertEquals("85,495,041", CoordinatorLog.formatCount(85_495_041L));
        assertEquals("1 topic", CoordinatorLog.plural(1, "topic"));
        assertEquals("0 topics", CoordinatorLog.plural(0, "topic"));
        assertEquals("1,200 topics", CoordinatorLog.plural(1_200, "topic"));
    }

    @Test
    public void topicSummariesBoundWideLists() {
        assertEquals("0 topics", CoordinatorLog.summarizeTopics(List.of()));
        assertEquals("1 topic: alpha-0000", CoordinatorLog.summarizeTopics(List.of("alpha-0000")));
        assertEquals("2 topics: t-0000, t-0001", CoordinatorLog.summarizeTopics(List.of("t-0000", "t-0001")));

        List<String> fifty = IntStream.range(0, 50)
                .mapToObj(i -> String.format("dimst-no-delete-abc-%04d", i))
                .toList();
        assertEquals("50 topics (dimst-no-delete-abc-0000 .. dimst-no-delete-abc-0049)",
                CoordinatorLog.summarizeTopics(fifty));
        assertEquals("50 topics (dimst-no-delete-abc-0000 .. dimst-no-delete-abc-0049)",
                CoordinatorLog.compactTopics(fifty));
        assertEquals("alpha-0000", CoordinatorLog.compactTopics(List.of("alpha-0000")));
    }

    @Test
    public void formatCleanupSummaryCombinesDeletedAndKeptCleanly() {
        assertEquals("", CoordinatorLog.formatCleanupSummary(0, 0, 0, 0, false));
        assertEquals("Deleted 1 leftover consumer group",
                CoordinatorLog.formatCleanupSummary(1, 0, 0, 0, true));
        assertEquals("Deleted 1 consumer group, 1 topic",
                CoordinatorLog.formatCleanupSummary(1, 0, 1, 0, false));
        assertEquals("Deleted 1 consumer group (keeping 1 topic for reuse)",
                CoordinatorLog.formatCleanupSummary(1, 0, 0, 1, false));
        assertEquals("Deleted 2 consumer groups, 1 share group (keeping 50 topics for reuse)",
                CoordinatorLog.formatCleanupSummary(2, 1, 0, 50, false));
        assertEquals("Kept 1 topic for reuse",
                CoordinatorLog.formatCleanupSummary(0, 0, 0, 1, false));
    }
}
