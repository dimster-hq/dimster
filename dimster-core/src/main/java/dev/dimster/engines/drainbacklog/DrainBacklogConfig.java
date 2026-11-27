package dev.dimster.engines.drainbacklog;

/**
 * Configuration for drain-backlog tests.
 */
public class DrainBacklogConfig {
    /** Size of backlog to build before draining (in GB). Supports fractions, e.g. 0.05 = 50MB. */
    public double backlogSizeGB = 1;

    /**
     * Target backlog size in messages (summed across consumer groups, as with
     * {@link #backlogSizeGB}). When {@code > 0}, takes precedence over
     * {@link #backlogSizeGB}. {@code 0} (default) sizes the backlog by {@link #backlogSizeGB}.
     */
    public long backlogMessages = 0;

    /** Producer rate during drain phase. 0 means producers are paused (pure consumer drain). */
    public int backlogProducerRate = 0;

    /** Producer rate while building backlog. -1 means use the baseWorkload producerRate. */
    public int buildRate = -1;

    /** Stats sampling interval in milliseconds. */
    public int sampleRateMillis = 10000;

    /** Maximum time to wait for drain to complete (minutes). 0 means no limit. */
    public int drainTimeoutMinutes = 0;

    /**
     * End the drain once no message has reached the consumers for this many
     * seconds, with the drain's end at the last message received. For drains
     * whose consumers receive fewer records than were sent (a filtering Flink
     * query, a broker-side filter), which never reach the expected count.
     * Must exceed the longest gap between messages the drain can have (e.g.
     * a run of filtered-out records, a Flink restart). 0 disables it.
     * Requires paused producers (backlogProducerRate 0). See {@link DrainCompletion}.
     */
    public int drainIdleSeconds = 0;

    /**
     * Run the workload's first test point once before it, unrecorded (a test
     * point 0 that is in no result), so the first recorded drain does not run
     * on cold client and broker JVMs. Workload-level only: not settable in
     * scenarios.
     */
    public boolean warmup = false;

    /**
     * Build a backlog once and drain it again in each following test point
     * that differs only in drain-side settings (see {@link BacklogReuse}).
     * Workload-level only: not sweepable in scenarios.
     */
    public boolean reuseBacklog = false;

    /**
     * As reuseBacklog, but each backlog is kept on the cluster under a name
     * derived from its build settings ({@link BacklogReuse#persistentTopicPrefix})
     * and never deleted, so any later test point, workload or run with the
     * same build settings drains it instead of building one (see
     * {@link TopicReuse}). Deleting these topics is left to the user.
     * Workload-level only: not sweepable in scenarios.
     */
    public boolean reuseTopic = false;

    /**
     * Before a drain that a beforeDrain hook may have disturbed, or of a
     * reused backlog, how long to wait for every partition to have a full ISR
     * and its preferred leader. Workload-level only.
     */
    public int settleTimeoutMinutes = 10;

    /** Validates a fully resolved test point's config. */
    public void validate(String scenarioName) {
        if (backlogSizeGB < 0) {
            throw new IllegalArgumentException("Scenario '%s': drainBacklogConfig.backlogSizeGB cannot be negative (got %s)"
                    .formatted(scenarioName, backlogSizeGB));
        }
        if (backlogMessages < 0) {
            throw new IllegalArgumentException("Scenario '%s': drainBacklogConfig.backlogMessages cannot be negative (got %d)"
                    .formatted(scenarioName, backlogMessages));
        }
        if (drainIdleSeconds < 0) {
            throw new IllegalArgumentException("Scenario '%s': drainBacklogConfig.drainIdleSeconds cannot be negative (got %d)"
                    .formatted(scenarioName, drainIdleSeconds));
        }
        // Records keep arriving while producers run, so the drain would never go idle.
        if (drainIdleSeconds > 0 && backlogProducerRate > 0) {
            throw new IllegalArgumentException(("Scenario '%s': drainBacklogConfig.drainIdleSeconds requires"
                    + " backlogProducerRate 0 (got %d): with producers running the drain never goes idle")
                    .formatted(scenarioName, backlogProducerRate));
        }
    }
}
