package dev.dimster.engines.drainbacklog;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import com.fasterxml.jackson.annotation.JsonPropertyOrder;

import dev.dimster.ResultMetadata;
import dev.dimster.TestResult.PerformanceResults;
import dev.dimster.TestResult.WorkloadConfig;

/**
 * Result of a drain-backlog test run.
 */
@JsonPropertyOrder({"fileType", "mode", "metadata", "config", "scenarioResults"})
public class DrainBacklogResult {
    public String fileType = "dimster-result";
    public String mode = "drain-backlog";
    public ResultMetadata metadata = new ResultMetadata();
    public DrainBacklogWorkload config;
    public List<ScenarioResult> scenarioResults = new ArrayList<>();
    /**
     * With reuseBacklog or reuseTopic, the backlog the next test point may drain again.
     * Only present in the in-progress result, so a resumed run can reuse it.
     */
    @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
    public ReusableBacklog reusableBacklog;
    /**
     * With preBuildBacklogs, the pre-built backlogs still needed by remaining test points,
     * keyed by build identity. Only present in the in-progress result for resume.
     */
    @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_EMPTY)
    public Map<String, ReusableBacklog> preBuiltBacklogs;

    @JsonPropertyOrder({"name", "beginTime", "endTime", "tests"})
    public static class ScenarioResult {
        public String name;
        // Wall-clock timestamps bracketing this scenario's test points. The
        // dashboard exporter uses these to align HTML-window boundaries with
        // scenario boundaries so a scenario's test points stay co-located in
        // a single file. Null on the synthetic "(merged)" repeat-aggregate.
        public String beginTime;
        public String endTime;
        public List<TestOutcome> tests = new ArrayList<>();
    }

    @JsonPropertyOrder({"label", "workloadConfig", "drain", "performance"})
    public static class TestOutcome {
        public String label;
        public WorkloadConfig workloadConfig = new WorkloadConfig();
        public DrainData drain = new DrainData();
        public PerformanceResults performance = new PerformanceResults();
        /** The test point's Flink job; null without a Flink stage. */
        @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
        public dev.dimster.flink.FlinkResult flink;
    }

    @JsonPropertyOrder({"backlogSizeGB", "backlogSizeBytes", "backlogMessages",
            "buildRate", "buildDurationMs", "reusedBacklogFrom", "drainedByWarmUp", "reusedTopic", "backlogTopics",
            "drainStartTime", "drainEndTime",
            "drainDurationMs", "endedBy", "drainTimeoutMinutes", "drainIdleSeconds", "backlogProducerRate",
            "sampleRateMillis",
            "backlogMessagesOverTime", "backlogBytesOverTime"})
    public static class DrainData {
        /** Target backlog size from config (GB). Supports fractions, e.g. 0.05 = 50MB. */
        public double backlogSizeGB;
        public long backlogSizeBytes;
        public long backlogMessages;
        /** Producer rate used during build phase (from config). */
        public int buildRate;
        /**
         * How long the backlog took to build. With reuseBacklog the build is
         * outside every test point (whose time series cover the drain only),
         * and its time is reported on the backlog's first recorded drain, 0
         * on later ones, so each build appears once in the results.
         */
        public long buildDurationMs;
        /**
         * Index of the earlier test point that drained this backlog first
         * (reuseBacklog). Null on a backlog's first recorded drain.
         */
        @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
        public Integer reusedBacklogFrom;
        /**
         * True on a backlog's first recorded drain when the (unrecorded)
         * warm-up drained it before; absent otherwise.
         */
        @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
        public Boolean drainedByWarmUp;
        /**
         * True when the backlog was found complete on the cluster (reuseTopic)
         * rather than built for this drain: built by an earlier workload or
         * run, or for an earlier, non-adjacent test point of this workload.
         * Its build time is then not reported (buildDurationMs 0).
         */
        @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
        public Boolean reusedTopic;
        /** With reuseTopic, the kept topics holding the backlog, which Dimster never deletes. */
        @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
        public List<String> backlogTopics;
        /** ISO-8601 wall-clock bounds of the drain, for correlating with Prometheus. */
        public String drainStartTime;
        public String drainEndTime;
        public long drainDurationMs;
        /**
         * What ended the drain: all records received (RECORDS), drainIdleSeconds
         * without a message (IDLE, ending at the last one received) or
         * drainTimeoutMinutes (TIMEOUT, not drained). Null in results written
         * before it was recorded; on a merged repeat, the worst of its runs.
         */
        @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
        public DrainCompletion.EndedBy endedBy;
        /** Max drain duration from config (minutes). 0 means no limit. */
        public int drainTimeoutMinutes;
        /** Seconds without a message that end the drain, from config. 0 means off. */
        public int drainIdleSeconds;
        public int backlogProducerRate;
        /** Stats sampling interval from config (milliseconds). */
        public int sampleRateMillis;
        public List<Long> backlogMessagesOverTime = new ArrayList<>();
        public List<Long> backlogBytesOverTime = new ArrayList<>();
    }
}
