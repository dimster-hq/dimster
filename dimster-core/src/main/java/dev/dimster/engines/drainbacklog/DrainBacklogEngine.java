package dev.dimster.engines.drainbacklog;

import dev.dimster.BaseEngine;
import dev.dimster.BaseWorkload;
import dev.dimster.BenchmarkRunner;
import dev.dimster.RepeatMerger;
import dev.dimster.ScenarioExpander;
import dev.dimster.ScenarioExpander.TestPoint;
import dev.dimster.TestResult;
import dev.dimster.kafka.KafkaConfig;
import dev.dimster.kafka.KafkaConsumerWrapper;
import dev.dimster.metrics.BrokerLagSampler;
import dev.dimster.utils.CoordinatorLog;
import dev.dimster.utils.StopRequestedException;
import dev.dimster.worker.Worker;
import dev.dimster.worker.topology.TopologyPlanner;
import dev.dimster.worker.commands.CountersStats;
import dev.dimster.worker.commands.PeriodStats;
import dev.dimster.worker.commands.ProducerWorkAssignment;
import dev.dimster.hooks.HookPoint;

import org.apache.kafka.common.TopicPartition;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.util.*;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Supplier;
import java.util.stream.Collectors;

/**
 * Orchestrates drain-backlog tests: builds a backlog with no consumers running,
 * then measures the time to drain it, with optional producer load.
 *
 * With {@code drainBacklogConfig.reuseBacklog}, consecutive test points that
 * differ only in drain-side settings drain the same backlog instead of each
 * building their own (rules in {@link BacklogReuse}). Backlogs are then built
 * outside the test points, before the first one that needs each, so every
 * recorded test point only drains. Isolation between those drains (cache
 * eviction, broker restarts) is left to beforeDrain hooks; the engine only
 * waits for the cluster to settle afterwards.
 *
 * With {@code drainBacklogConfig.reuseTopic}, the same applies, but each
 * backlog lives in topics named from its build settings that Dimster never
 * deletes, so any later test point, workload or run with those settings
 * drains it instead of building (rules in {@link TopicReuse}).
 *
 * With {@code drainBacklogConfig.preBuildBacklogs} (requires {@code reuseBacklog}
 * or {@code reuseTopic}), every distinct backlog the workload needs is ensured
 * upfront before any warm-up or test point starts, followed by
 * {@code preBuildBacklogCooldownSeconds} when at least one backlog was built,
 * keeping all build work outside every scenario's measurement window.
 *
 * With {@code drainBacklogConfig.warmup}, the run's first test point is run
 * once before it, unrecorded, as a test point 0 that is in no result.
 */
public class DrainBacklogEngine extends BaseEngine {

    private static final Logger log = LoggerFactory.getLogger(DrainBacklogEngine.class);

    /** How often the drain phase polls the counters for completion. */
    private static final long DRAIN_CHECK_INTERVAL_MS = 500;
    /** How often the drain phase polls for the first consumed message. */
    private static final long FIRST_RECEIVE_CHECK_INTERVAL_MS = 100;
    /** Backlog (messages) at or below which the drain is considered complete. */
    private static final long DRAINED_THRESHOLD_MSGS = 1000;
    /**
     * Quiet period before consumers start, after the build or reuse check,
     * the beforeDrain hooks and the settle wait. Lets restarted brokers and
     * just-elected leaders finish settling down, so each drain starts from a
     * comparable state. Outside the measured drain, which starts at the first
     * consumed message.
     */
    private static final long PRE_DRAIN_PAUSE_MS = 10_000;
    /** How often, and how many times at most, to check that topic end offsets stopped advancing. */
    private static final long OFFSET_SETTLE_CHECK_MS = 1_000;
    private static final int OFFSET_SETTLE_MAX_CHECKS = 30;

    private final DrainBacklogWorkload workload;
    private final BaseWorkload base;
    private final KafkaConfig fileKafkaConfig;

    /**
     * With reuseBacklog or reuseTopic: backlogs currently retained on the cluster,
     * keyed by build identity. Holds at most one entry unless {@code preBuildBacklogs}
     * is on, in which case it holds every distinct backlog still needed by later points.
     */
    private final Map<String, ReusableBacklog> backlogs = new LinkedHashMap<>();
    /**
     * Reference-counted union of topics across {@link #backlogs}, maintained
     * incrementally so {@link #allRetainedTopics()} is O(1) instead of rebuilding
     * the union on every backlog build and test point.
     */
    private final Map<String, Integer> retainedTopicCounts = new LinkedHashMap<>();
    private final Set<String> retainedTopicsView = Collections.unmodifiableSet(retainedTopicCounts.keySet());

    /** Tracks whether the drain-table column legend has already been printed for the current workload. */
    private boolean drainLegendPrinted;

    public DrainBacklogEngine(DrainBacklogWorkload workload, Worker worker, TopologyPlanner topologyPlanner,
                              KafkaConfig fileKafkaConfig, AtomicBoolean stopRequested) {
        super(worker, topologyPlanner, stopRequested);
        this.workload = workload;
        this.base = workload.baseWorkload;
        this.fileKafkaConfig = fileKafkaConfig;
    }

    public DrainBacklogResult run() throws Exception {
        return run(0, null, null);
    }

    public DrainBacklogResult run(int startTestPoint, DrainBacklogResult partialResult,
                                   BenchmarkRunner.CheckpointCallback checkpointCallback) throws Exception {
        DrainBacklogResult result;
        // partial result from checkpoint
        if (partialResult != null) {
            result = partialResult;
        } else {
            result = new DrainBacklogResult();
            result.metadata.name = workload.name;
            result.config = workload;
        }

        List<TestPoint> allPoints = ScenarioExpander.expand(base, workload.scenarios,
                fileKafkaConfig, workload.drainBacklogConfig);
        int totalTests = allPoints.size();

        applyPrintMessages(allPoints);

        // With reuse, each point's build identity decides whether it can drain
        // a previously built backlog. A resumed run picks retained backlogs up
        // from the partial result (and re-checks they are intact before using them).
        clearBacklogs();
        drainLegendPrinted = false;
        boolean reuseTopic = workload.drainBacklogConfig.reuseTopic;
        boolean reuse = workload.drainBacklogConfig.reuseBacklog || reuseTopic;
        boolean preBuild = workload.drainBacklogConfig.preBuildBacklogs;
        List<String> identities = null;
        if (reuse) {
            BacklogReuse.validate(allPoints, reuseTopic);
            identities = allPoints.stream().map(BacklogReuse::identity).toList();
            loadCheckpointedBacklogs(result, identities, startTestPoint, preBuild);
        }

        // Once, before the first test point this run executes (also on resume,
        // whose JVMs may be fresh from a redeploy).
        boolean warmUpPending = workload.drainBacklogConfig.warmup;

        try {
            if (preBuild && startTestPoint < totalTests) {
                preBuildBacklogs(allPoints, identities, startTestPoint);
            }

            for (int i = startTestPoint; i < allPoints.size(); i++) {
                if (stopRequested.get()) break;

                TestPoint point = allPoints.get(i);

                DrainBacklogResult.ScenarioResult scenarioResult = findOrCreateScenario(
                        result.scenarioResults,
                        point.scenarioName() != null ? point.scenarioName() : "default",
                        sr -> sr.name, name -> {
                            var sr = new DrainBacklogResult.ScenarioResult();
                            sr.name = name;
                            return sr;
                        });

                String identity = reuse ? identities.get(i) : null;
                // Unrecorded, and outside the scenario's time window and test point envelope.
                if (warmUpPending) {
                    warmUpPending = false;
                    warmUp(point, i, totalTests, identity);
                }

                long testPointStartNanos = System.nanoTime();
                CoordinatorLog.logSectionStart(log, CoordinatorLog.testPointStartTitle(
                        i, totalTests, point.label(),
                        point.scenarioName(), point.scenarioIndex(), point.totalScenarios()));
                CoordinatorLog.logConfig(log, point.toLogString());

                // Stamp the scenario boundary the first time we touch it, then
                // refresh the end after every test so the exporter knows the
                // exact time range this scenario occupies in Prometheus.
                if (scenarioResult.beginTime == null) {
                    scenarioResult.beginTime = currentScenarioTimestamp();
                }
                // With reuse, a backlog is built here, outside the test point,
                // which only drains it. Inside the scenario's time window.
                if (reuse) {
                    ensureBacklog(point, i, identity, false);
                }
                runHooks(HookPoint.BEFORE_TEST_POINT, point, i, totalTests, List.of());
                DrainBacklogResult.TestOutcome outcome = runSingleTest(point, i, totalTests, identity, false);
                scenarioResult.endTime = currentScenarioTimestamp();
                scenarioResult.tests.add(outcome);

                // Keep only backlogs still needed by later test points.
                if (reuse) {
                    Set<String> keepIds = BacklogReuse.retainedIdentitiesAfter(identities, i, preBuild);
                    retainBacklogs(keepIds);
                } else {
                    clearBacklogs();
                }
                Set<String> retain = allRetainedTopics();
                if (preBuild) {
                    result.reusableBacklog = null;
                    result.preBuiltBacklogs = backlogs.isEmpty() ? null : new LinkedHashMap<>(backlogs);
                } else {
                    result.reusableBacklog = backlogs.values().stream().findFirst().orElse(null);
                    result.preBuiltBacklogs = null;
                }

                if (checkpointCallback != null) {
                    checkpointCallback.onTestPointCompleted(i, result);
                }

                teardownTestPoint(point, i, totalTests, retain);

                long testPointElapsedMs = (System.nanoTime() - testPointStartNanos) / 1_000_000L;
                String headline = outcome.drain.endedBy == DrainCompletion.EndedBy.TIMEOUT
                        ? "timed out (" + outcome.drain.drainTimeoutMinutes + "m)"
                        : "drained in " + (outcome.drain.drainDurationMs / 1000) + "s";
                CoordinatorLog.logSectionEnd(log, CoordinatorLog.testPointEndTitle(
                        i, totalTests, point.label(), headline, testPointElapsedMs));

                cooldownAfterTestPoint(workload.engineConfig.cooldownMinutes, i, totalTests);
            }
        } catch (StopRequestedException e) {
            // Surface the stop to BenchmarkRunner so it does not treat the
            // partial result as a completed workload (which would advance the
            // checkpoint and write the final JSON, breaking resume).
            log.warn("Benchmark terminated early due to stop requested");
            worker.stopAll();
            throw e;
        }

        result.reusableBacklog = null;
        result.preBuiltBacklogs = null;
        RepeatMerger.mergeDrainBacklogRepeats(result);

        return result;
    }

    /**
     * Restores retained backlogs from a resumed run's checkpoint. Drops entries
     * no longer needed from {@code startTestPoint} onward so obsolete topics are
     * not retained during pre-build or subsequent test points.
     */
    private void loadCheckpointedBacklogs(DrainBacklogResult result, List<String> identities,
                                          int startTestPoint, boolean preBuild) {
        if (result.preBuiltBacklogs != null) {
            result.preBuiltBacklogs.forEach(this::putBacklog);
        }
        if (result.reusableBacklog != null && result.reusableBacklog.identity != null
                && !backlogs.containsKey(result.reusableBacklog.identity)) {
            putBacklog(result.reusableBacklog.identity, result.reusableBacklog);
        }
        if (preBuild && !backlogs.isEmpty()) {
            Set<String> needed = new HashSet<>(identities.subList(
                    Math.min(startTestPoint, identities.size()), identities.size()));
            retainBacklogs(needed);
        }
    }

    /**
     * Ensures every distinct backlog needed from {@code startTestPoint} onward is
     * present on the cluster before any warm-up or test point begins. Runs the
     * configured post-prebuild cooldown only when at least one backlog had to be
     * built, so broker/worker activity from building settles outside every
     * scenario's measurement window.
     */
    private void preBuildBacklogs(List<TestPoint> allPoints, List<String> identities, int startTestPoint)
            throws Exception {
        List<BacklogReuse.PreBuildEntry> plan = BacklogReuse.preBuildPlan(identities, startTestPoint);
        if (plan.isEmpty()) return;

        long preBuildStartNanos = System.nanoTime();
        CoordinatorLog.logSectionStart(log, "PRE-BUILD START: " + CoordinatorLog.plural(plan.size(), "distinct backlog"));
        int builtCount = 0;
        int reusedCount = 0;

        // Cache the cluster's topic list once per bootstrap cluster across the pre-build
        // loop and run leftover cleanup at most once before the first build, avoiding
        // O(B^2 * T) repeated listTopicNames() RPCs as backlogs accumulate.
        String cachedBootstrap = null;
        Set<String> clusterTopics = null;
        boolean leftoversCleaned = false;
        List<String> pendingTransientTopics = new ArrayList<>();

        for (int k = 0; k < plan.size(); k++) {
            throwOnStopRequested(stopRequested);
            BacklogReuse.PreBuildEntry entry = plan.get(k);
            TestPoint point = allPoints.get(entry.firstTestPoint());
            String identity = entry.identity();

            CoordinatorLog.logSubPhase(log, String.format("Backlog %d/%d (first used by test point %d: %s)",
                    k + 1, plan.size(), entry.firstTestPoint() + 1, point.label()));

            connect(point);
            String bootstrap = point.kafkaConfig() != null
                    ? point.kafkaConfig().commonProperties().getProperty("bootstrap.servers")
                    : null;
            if (k > 0 && !Objects.equals(bootstrap, cachedBootstrap)) {
                clusterTopics = null;
                leftoversCleaned = false;
                pendingTransientTopics.clear();
            }
            cachedBootstrap = bootstrap;

            boolean hasCandidate = backlogs.containsKey(identity);
            List<String> keptTopics = workload.drainBacklogConfig.reuseTopic
                    ? TopicReuse.topicNames(point, cluster.persistentTopicPrefix(), identity) : null;
            if ((hasCandidate || keptTopics != null) && clusterTopics == null) {
                clusterTopics = new HashSet<>(cluster.listTopicNames());
            }
            if (hasCandidate && reusableBacklogFor(identity, clusterTopics) != null) {
                log.info("    Existing backlog intact — skipping build");
                reusedCount++;
                continue;
            }
            removeBacklog(identity);

            if (keptTopics != null
                    && adoptKeptBacklog(point, entry.firstTestPoint(), identity, keptTopics, false, true, clusterTopics)) {
                reusedCount++;
                continue;
            }

            if (!pendingTransientTopics.isEmpty()) {
                cluster.deleteTopics(pendingTransientTopics);
                if (clusterTopics != null) {
                    clusterTopics.removeAll(pendingTransientTopics);
                }
                pendingTransientTopics.clear();
            }
            PreparedTopics prepared = buildAndStoreBacklog(point, entry.firstTestPoint(), identity, keptTopics,
                    false, true, point.label() + " (pre-build " + (k + 1) + "/" + plan.size() + ")",
                    !leftoversCleaned);
            leftoversCleaned = true;
            if (clusterTopics != null) {
                clusterTopics.addAll(prepared.allTopics());
            }
            if (prepared.allTopics().size() > prepared.backlogTopics().size()) {
                Set<String> backlogSet = new HashSet<>(prepared.backlogTopics());
                for (String t : prepared.allTopics()) {
                    if (!backlogSet.contains(t)) {
                        pendingTransientTopics.add(t);
                    }
                }
            }
            builtCount++;
        }

        int cooldownSeconds = workload.drainBacklogConfig.preBuildBacklogCooldownSeconds;
        if (builtCount > 0 && cooldownSeconds > 0 && !stopRequested.get()) {
            CoordinatorLog.logSubPhase(log, "Cooldown");
            log.info("    Waiting {} before test points...", CoordinatorLog.formatSeconds(cooldownSeconds));
            sleepPreBuildCooldown(cooldownSeconds * 1000L);
        }
        long preBuildElapsedMs = (System.nanoTime() - preBuildStartNanos) / 1_000_000L;
        CoordinatorLog.logSectionEnd(log, String.format("PRE-BUILD END: %d built, %d reused (%s)",
                builtCount, reusedCount, CoordinatorLog.formatDuration(preBuildElapsedMs)));
    }

    /** Post-prebuild cooldown wait. Protected so tests can observe its duration without sleeping. */
    protected void sleepPreBuildCooldown(long millis) {
        sleep(millis);
    }

    /** Unmodifiable O(1) view of topics across all currently retained backlogs, so cleanup never deletes them. */
    private Set<String> allRetainedTopics() {
        return retainedTopicsView;
    }

    private void putBacklog(String identity, ReusableBacklog backlog) {
        ReusableBacklog previous = backlogs.put(identity, backlog);
        if (previous != null) {
            decrementRetainedTopics(previous);
        }
        incrementRetainedTopics(backlog);
    }

    private void removeBacklog(String identity) {
        ReusableBacklog removed = backlogs.remove(identity);
        if (removed != null) {
            decrementRetainedTopics(removed);
        }
    }

    private void retainBacklogs(Set<String> keepIds) {
        for (Iterator<Map.Entry<String, ReusableBacklog>> it = backlogs.entrySet().iterator(); it.hasNext(); ) {
            Map.Entry<String, ReusableBacklog> entry = it.next();
            if (!keepIds.contains(entry.getKey())) {
                decrementRetainedTopics(entry.getValue());
                it.remove();
            }
        }
    }

    private void clearBacklogs() {
        backlogs.clear();
        retainedTopicCounts.clear();
    }

    private void incrementRetainedTopics(ReusableBacklog backlog) {
        if (backlog.topics == null) return;
        for (String topic : backlog.topics) {
            retainedTopicCounts.merge(topic, 1, Integer::sum);
        }
    }

    private void decrementRetainedTopics(ReusableBacklog backlog) {
        if (backlog.topics == null) return;
        for (String topic : backlog.topics) {
            retainedTopicCounts.computeIfPresent(topic, (k, count) -> count > 1 ? count - 1 : null);
        }
    }

    /**
     * Runs the test point once without recording it, a test point 0 that is
     * in no result, so the first recorded drain runs on warm worker and broker
     * JVMs (e.g. right after a deploy). No hooks run: they prepare measured
     * drains. With reuse, its backlog is built outside it like any other and
     * kept for the test point itself, so a warm-up costs one drain rather
     * than a build.
     */
    private void warmUp(TestPoint point, int index, int totalTests, String identity) throws Exception {
        long warmUpStartNanos = System.nanoTime();
        CoordinatorLog.logSectionStart(log, String.format("WARM-UP START: Test point %d/%d (%s, not recorded)",
                index + 1, totalTests, point.label()));
        if (identity != null) {
            ensureBacklog(point, index, identity, true);
        }
        DrainBacklogResult.TestOutcome outcome = runSingleTest(point, index, totalTests, identity, true);
        CoordinatorLog.logSubPhase(log, "Teardown");
        releaseTestPointResources(allRetainedTopics());
        long elapsedMs = (System.nanoTime() - warmUpStartNanos) / 1_000_000L;
        CoordinatorLog.logSectionEnd(log, String.format("WARM-UP END: drained in %ds (%s)",
                outcome.drain.drainDurationMs / 1000, CoordinatorLog.formatDuration(elapsedMs)));
    }

    /**
     * @param identity the point's build identity when reuseBacklog or reuseTopic is on, else null
     * @param warmUp   an unrecorded warm-up run: no hooks
     */
    private DrainBacklogResult.TestOutcome runSingleTest(TestPoint point, int index, int totalTests,
                                                         String identity, boolean warmUp) throws Exception {
        DrainBacklogConfig dbc = point.drainBacklogConfig();
        String label = warmUp ? point.label() + " (warm-up)" : point.label();

        connect(point);
        CoordinatorLog.logSubPhase(log, "Setup");
        // With reuse, ensureBacklog built it before the test point.
        ReusableBacklog reused = identity != null ? reusableBacklogFor(identity) : null;
        if (identity != null && reused == null) {
            throw new IllegalStateException("No backlog to drain for test point " + (index + 1)
                    + ": with backlog reuse it is built before the test point");
        }
        PreparedTopics prepared = prepareTopics(point, reused, null, allRetainedTopics(), identity, label);
        List<String> allTopics = prepared.allTopics();
        List<String> backlogTopics = prepared.backlogTopics();

        var perf = new TestResult.PerformanceResults();
        var drainData = new DrainBacklogResult.DrainData();
        double buildRate = dbc.buildRate > 0 ? dbc.buildRate : point.producerRate();
        long buildDuration = 0;
        long backlogMessages;
        long priorRecords; // records already in the backlog before this point's producers sent any

        if (reused != null) {
            enableClientMetrics();
            priorRecords = reused.records;
            backlogMessages = point.consumerGroupsPerTopic() * reused.records;
            long reusedMB = (backlogMessages * point.messageSize()) / 1_000_000L;
            log.info("    Backlog: {} records, {} MB — {}",
                    CoordinatorLog.formatCount(reused.records), CoordinatorLog.formatCount(reusedMB),
                    describe(reused));
            ReusableBacklog.Provenance provenance = reused.recordDrain(index, warmUp);
            if (provenance != null) {
                drainData.reusedBacklogFrom = provenance.reusedFrom();
                drainData.drainedByWarmUp = provenance.drainedByWarmUp() ? Boolean.TRUE : null;
                buildDuration = provenance.buildDurationMs();
                drainData.reusedTopic = reused.adopted ? Boolean.TRUE : null;
            }
            if (workload.drainBacklogConfig.reuseTopic) {
                drainData.backlogTopics = List.copyOf(reused.topics);
            }
        } else {
            priorRecords = 0;
            backlogMessages = buildBacklog(point, dbc, buildRate, perf, drainData);
            buildDuration = drainData.buildDurationMs;
        }
        long backlogSizeBytes = backlogMessages * point.messageSize();

        // === PRE-DRAIN & DRAIN PHASE ===
        if (dbc.backlogProducerRate > 0) {
            worker.adjustPublishRate(dbc.backlogProducerRate);
        } else if (reused == null) {
            worker.pauseProducers();
            worker.flushProducers();
            backlogMessages = Math.max(0, point.consumerGroupsPerTopic() * worker.getCountersStats().messagesSent());
            backlogSizeBytes = backlogMessages * point.messageSize();
        }

        // Hooks get the cluster to the state each drain should start from
        // (e.g. a cold page cache), then the cluster must settle before
        // consumers start: a hook may have restarted brokers.
        if (!warmUp) {
            runHooks(HookPoint.BEFORE_DRAIN, point, index, totalTests, backlogTopics);
        }
        CoordinatorLog.logSubPhase(log, "Pre-drain");
        if (identity != null || hasHooks(HookPoint.BEFORE_DRAIN)) {
            cluster.awaitSettled(allTopics,
                    java.time.Duration.ofMinutes(workload.drainBacklogConfig.settleTimeoutMinutes), stopRequested);
        }

        log.info("    Pausing {}s before starting consumers...", PRE_DRAIN_PAUSE_MS / 1000);
        sleep(PRE_DRAIN_PAUSE_MS);

        // Create consumers now that backlog is built — topology was already planned upfront
        createConsumers();
        worker.setMaxConsumerRecreations(workload.engineConfig.maxConsumerRecreations);
        waitForClientsReady("CONSUMER", 60);

        long flinkRunningAt = 0;
        if (point.flink() != null) {
            // With a Flink stage the backlog sits on the input topics. The
            // consumers are already waiting on the (empty) output topics, so
            // the drain clock starts when the job runs and covers Flink
            // processing the backlog plus consumers reading its output.
            // The expected count assumes one output row per input row: a
            // filtering query never reaches it, so needs drainIdleSeconds
            // (see DrainCompletion).
            log.info("    Starting Flink job to drain the backlog...");
            startFlink(point);
            flinkRunningAt = System.currentTimeMillis();
        }

        String drainModeDesc = dbc.backlogProducerRate > 0
                ? "producer rate: " + CoordinatorLog.formatCount(dbc.backlogProducerRate) + " msg/s"
                : "producers paused";
        CoordinatorLog.logSubPhase(log, (warmUp ? "Warm-up drain" : "Drain") + " (" + drainModeDesc + ")");

        // Extract unique group names for broker lag reporting
        Set<String> groupNames = plannedTopology.consumers().stream()
                .map(vc -> vc.consumerGroup())
                .collect(Collectors.toCollection(LinkedHashSet::new));
        boolean isShareGroup = point.consumerType() == dev.dimster.ConsumerType.SHARE_GROUP;

        // Start the drain clock at the first consumed message so group join
        // and initial fetch latency are excluded from the drain duration.
        // With Flink, it starts when the job runs (see above): records only
        // reach the consumers once Flink has processed them, which is part
        // of what the drain measures.
        long drainStart;
        if (flinkRunningAt > 0) {
            drainStart = flinkRunningAt;
        } else {
            long consumersReady = System.currentTimeMillis();
            drainStart = awaitFirstReceive(dbc.drainTimeoutMinutes, dbc.drainIdleSeconds);
            log.info("    First message received {} after consumers ready",
                    CoordinatorLog.formatDuration(drainStart - consumersReady));
        }
        // Restart the sample clock so the first drain sample excludes the join wait.
        long oldTime = resetSampleClock();
        DrainCompletion completion = new DrainCompletion(drainStart,
                worker.getCountersStats().messagesReceived(), DRAINED_THRESHOLD_MSGS,
                dbc.drainIdleSeconds, dbc.drainTimeoutMinutes);

        if (!drainLegendPrinted) {
            drainLegendPrinted = true;
            String lagDescription = isShareGroup
                    ? "broker-reported share group lag"
                    : "broker-reported consumer group lag (LogEndOffset - CommittedOffset)";
            log.info("    'expect recv' = total sent x {} consumer group(s){}", point.consumerGroupsPerTopic(),
                    priorRecords > 0 ? " (total sent includes the " + CoordinatorLog.formatCount(priorRecords)
                            + " reused backlog records)" : "");
            log.info("    'lag' = {}, fetched each sample via admin API, waiting up to {}s; a slower fetch shows the"
                            + " previous value with its age '(Ns)', '?' = last fetch failed", lagDescription,
                    BrokerLagSampler.DEFAULT_MAX_WAIT_MS / 1000);
            if (dbc.drainIdleSeconds > 0) {
                log.info("    The drain also ends after {}s without a message, at the last message received;"
                        + " with a filter, 'backlog' counts filtered records too and stays above 0", dbc.drainIdleSeconds);
            }
        }
        log.info(String.format("    %12s %12s %14s %14s %14s %12s %10s %14s",
                "pub msg/s", "cons msg/s", "total sent", "expect recv", "total recv", "backlog", "backlog MB", "lag"));

        // Lag is display-only and fetched off this thread with a bounded
        // wait: a slow admin call must not hold up the polls that detect
        // the drain's end.
        DrainCompletion.End end = null;
        try (BrokerLagSampler lagSampler = new BrokerLagSampler(
                () -> cluster.totalGroupLag(groupNames, isShareGroup), 0, BrokerLagSampler.DEFAULT_MAX_WAIT_MS)) {
            while (!stopRequested.get()) {
                // Poll the cumulative counters within the sample period so drain
                // completion is detected promptly without resetting period stats.
                // On completion, end the period early so the final partial sample
                // is still recorded below.
                long periodEndNanos = System.nanoTime() + dbc.sampleRateMillis * 1_000_000L;
                long remainingMs;
                while ((remainingMs = (periodEndNanos - System.nanoTime()) / 1_000_000) > 0) {
                    sleep(Math.min(DRAIN_CHECK_INTERVAL_MS, remainingMs));
                    CountersStats counters = worker.getCountersStats();
                    long backlog = (priorRecords + counters.messagesSent()) * point.consumerGroupsPerTopic()
                            - counters.messagesReceived();
                    end = completion.observe(System.currentTimeMillis(), backlog, counters.messagesReceived())
                            .orElse(null);
                    if (end != null) break;
                }
                // Stamp completion before the sample work (remote stats calls).
                long periodEndMs = System.currentTimeMillis();
                // Fetch the lag alongside the stats calls; awaited before the print.
                lagSampler.refresh();

                // Stamp before the call: stats are reset near the start of a
                // (possibly slow) remote call, not when it returns.
                long now = System.nanoTime();
                PeriodStats stats = worker.getPeriodStats();
                double elapsed = (now - oldTime) / 1e9;
                double publishRate = stats.messagesSent / elapsed;
                double consumeRate = stats.messagesReceived / elapsed;
                oldTime = now;

                CountersStats counters = worker.getCountersStats();
                long totalSent = priorRecords + counters.messagesSent();
                long expectedRecv = totalSent * point.consumerGroupsPerTopic();
                long totalRecv = counters.messagesReceived();
                long currentBacklog = Math.max(0, expectedRecv - totalRecv);
                long currentBacklogBytes = currentBacklog * point.messageSize();

                lagSampler.awaitFetch();
                log.info(String.format("    %,12d %,12d %,14d %,14d %,14d %,12d %,10d %s",
                        (long) publishRate, (long) consumeRate,
                        totalSent, expectedRecv, totalRecv,
                        currentBacklog, currentBacklogBytes / 1_000_000, lagSampler.format()));

                recordPeriodResults(perf, stats, publishRate, consumeRate);
                drainData.backlogMessagesOverTime.add(currentBacklog);
                drainData.backlogBytesOverTime.add(currentBacklogBytes);

                // Honour the sub-loop's detection even if producer load has since
                // pushed the backlog back above the threshold; otherwise check
                // the sample's counters too, as of the period's end.
                if (end == null) {
                    end = completion.observe(periodEndMs, currentBacklog, totalRecv).orElse(null);
                }
                if (end != null) {
                    String originDesc = formatOriginForLog(drainData, buildDuration,
                            workload.drainBacklogConfig.preBuildBacklogs, identity != null);
                    logDrainEnd(end, dbc, drainStart, currentBacklog, backlogSizeBytes, originDesc, warmUp);
                    break;
                }
            }
        }

        throwOnStopRequested(stopRequested);

        long drainEnd = end.atMs();
        long drainDuration = drainEnd - drainStart;

        // Build outcome
        DrainBacklogResult.TestOutcome outcome = new DrainBacklogResult.TestOutcome();
        outcome.label = point.label();
        populateWorkloadConfig(outcome.workloadConfig, point);
        drainData.backlogSizeGB = dbc.backlogMessages > 0 ? 0 : dbc.backlogSizeGB;
        drainData.backlogSizeBytes = backlogSizeBytes;
        drainData.backlogMessages = backlogMessages;
        drainData.buildRate = (int) buildRate;
        drainData.buildDurationMs = buildDuration;
        drainData.drainStartTime = java.time.Instant.ofEpochMilli(drainStart).toString();
        drainData.drainEndTime = java.time.Instant.ofEpochMilli(drainEnd).toString();
        drainData.drainDurationMs = drainDuration;
        drainData.drainTimeoutMinutes = dbc.drainTimeoutMinutes;
        drainData.drainIdleSeconds = dbc.drainIdleSeconds;
        drainData.endedBy = end.endedBy();
        drainData.backlogProducerRate = dbc.backlogProducerRate;
        drainData.sampleRateMillis = dbc.sampleRateMillis;
        outcome.drain = drainData;
        outcome.performance = perf;
        outcome.flink = flinkResult(point);

        // A restart stalls the job's output, which an idle end can mistake for the end.
        if (end.endedBy() == DrainCompletion.EndedBy.IDLE && outcome.flink != null
                && outcome.flink.restarts != null && outcome.flink.restarts > 0) {
            log.warn("    The Flink job restarted {} time(s) during a drain that ended after {}s without a"
                            + " message: a restart may have ended it early",
                    outcome.flink.restarts, dbc.drainIdleSeconds);
        }

        return outcome;
    }

    /** Logs how a drain ended, including backlog size and provenance on normal drains. */
    private static void logDrainEnd(DrainCompletion.End end, DrainBacklogConfig dbc, long drainStart,
                                    long remaining, long backlogSizeBytes, String originDesc, boolean warmUp) {
        long seconds = (end.atMs() - drainStart) / 1000;
        String producerDesc = dbc.backlogProducerRate <= 0
                ? "producers paused"
                : "producer rate " + CoordinatorLog.formatCount(dbc.backlogProducerRate) + " msg/s";
        switch (end.endedBy()) {
            case RECORDS -> {
                if (warmUp) {
                    log.info("    Backlog drained in {}s", seconds);
                } else {
                    log.info("    Backlog drained in {}s ({} MB, {}, {})",
                            seconds, CoordinatorLog.formatCount(backlogSizeBytes / 1_000_000L),
                            originDesc, producerDesc);
                }
            }
            case IDLE -> {
                if (end.atMs() == drainStart) {
                    log.warn("    No message reached the consumers during the drain ({}s without one):"
                            + " recording a drain of 0s", dbc.drainIdleSeconds);
                } else {
                    log.info("    Backlog drained in {}s, at the last message received ({}s without one"
                            + " since; {} expected records not received)",
                            seconds, dbc.drainIdleSeconds, CoordinatorLog.formatCount(remaining));
                }
            }
            case TIMEOUT -> log.warn("    Drain timeout reached ({}m), aborting with {} messages remaining",
                    dbc.drainTimeoutMinutes, CoordinatorLog.formatCount(remaining));
        }
    }

    private static String formatOriginForLog(DrainBacklogResult.DrainData drainData, long buildDurationMs,
                                             boolean preBuild, boolean reuse) {
        if (drainData.reusedBacklogFrom != null) {
            return "reused";
        }
        if (Boolean.TRUE.equals(drainData.reusedTopic)) {
            return "kept topics";
        }
        String timing = CoordinatorLog.formatDuration(buildDurationMs);
        if (preBuild) {
            return "built upfront in " + timing;
        }
        return reuse ? "built before test point in " + timing : "built in " + timing;
    }

    /**
     * Produces at the build rate until the backlog reaches its target
     * ({@code backlogMessages} when set, else {@code backlogSizeGB}),
     * recording build samples into {@code perf} and {@code drainData}.
     * Returns the backlog in messages (summed across consumer groups);
     * producers keep running until the caller pauses them.
     */
    private long buildBacklog(TestPoint point, DrainBacklogConfig dbc, double buildRate,
                              TestResult.PerformanceResults perf, DrainBacklogResult.DrainData drainData)
            throws IOException {
        createProducers("build rate: " + CoordinatorLog.formatCount((long) buildRate) + " msg/s");
        waitForClientsReady("PRODUCER", 60);

        // Enable per-partition/per-consumer metrics before producers start sending,
        // so build-phase sends populate the per-partition counters for Prometheus.
        enableClientMetrics();

        worker.startLoad(new ProducerWorkAssignment(
                buildRate, point.messageDistributor(),
                point.partitionsPerTopic(), point.messageDistributorSkew()));

        return awaitBacklogBuilt(point, dbc, perf, drainData);
    }

    /**
     * Samples the worker until the built backlog reaches {@code backlogMessages}
     * (when {@code > 0}) or {@code backlogSizeGB}. Extracted for unit testing.
     */
    long awaitBacklogBuilt(TestPoint point, DrainBacklogConfig dbc,
                           TestResult.PerformanceResults perf, DrainBacklogResult.DrainData drainData)
            throws IOException {
        long oldTime = resetSampleClock();

        throwOnStopRequested(stopRequested);
        boolean targetByMessages = dbc.backlogMessages > 0;
        long requestedBacklogMessages = dbc.backlogMessages;
        long requestedBacklogSize = (long) (dbc.backlogSizeGB * 1_000_000_000.0);
        if (targetByMessages) {
            CoordinatorLog.logSubPhase(log, "Building backlog (target: "
                    + CoordinatorLog.formatCount(requestedBacklogMessages) + " messages)");
        } else {
            CoordinatorLog.logSubPhase(log, "Building backlog (target: " + dbc.backlogSizeGB + " GB)");
        }
        long buildStart = System.currentTimeMillis();

        long backlogMessages = 0;

        while (!stopRequested.get()) {
            sleep(dbc.sampleRateMillis);

            // Stamp before the call: stats are reset near the start of a
            // (possibly slow) remote call, not when it returns.
            long now = System.nanoTime();
            PeriodStats stats = worker.getPeriodStats();
            double elapsed = (now - oldTime) / 1e9;
            double publishRate = stats.messagesSent / elapsed;
            double consumeRate = stats.messagesReceived / elapsed;
            oldTime = now;

            CountersStats counters = worker.getCountersStats();
            backlogMessages = Math.max(0,
                    point.consumerGroupsPerTopic() * counters.messagesSent() - counters.messagesReceived());
            long currentBacklogBytes = backlogMessages * point.messageSize();

            if (targetByMessages) {
                long pct = (backlogMessages * 100) / requestedBacklogMessages;
                log.info("    Building: pub={} msg/s, {} / {} msgs, {}MB ({}%)",
                        (long) publishRate, backlogMessages, requestedBacklogMessages,
                        currentBacklogBytes / 1_000_000, pct);
            } else {
                long pct = requestedBacklogSize > 0 ? (currentBacklogBytes * 100) / requestedBacklogSize : 100;
                log.info("    Building: pub={} msg/s, {} msgs, {}MB / {}MB ({}%)",
                        (long) publishRate, backlogMessages, currentBacklogBytes / 1_000_000,
                        requestedBacklogSize / 1_000_000, pct);
            }

            recordPeriodResults(perf, stats, publishRate, consumeRate);
            drainData.backlogMessagesOverTime.add(backlogMessages);
            drainData.backlogBytesOverTime.add(currentBacklogBytes);

            if (targetByMessages ? backlogMessages >= requestedBacklogMessages
                    : currentBacklogBytes >= requestedBacklogSize) {
                break;
            }
        }

        throwOnStopRequested(stopRequested);

        drainData.buildDurationMs = System.currentTimeMillis() - buildStart;
        log.info("    Backlog built: {} messages, {} MB in {}",
                CoordinatorLog.formatCount(backlogMessages),
                CoordinatorLog.formatCount(backlogMessages * point.messageSize() / 1_000_000),
                CoordinatorLog.formatDuration(drainData.buildDurationMs));
        return backlogMessages;
    }

    private void enableClientMetrics() throws IOException {
        if (workload.engineConfig.perPartitionMetrics) {
            worker.enablePerPartitionMetrics();
        }
        if (workload.engineConfig.perConsumerMetrics) {
            worker.enablePerConsumerMetrics();
        }
    }

    /**
     * With reuse: makes sure the backlog this point drains is on the cluster,
     * building it if no matching intact one is retained and, with reuseTopic,
     * no complete one is kept under its name. The build is outside the test
     * point and recorded nowhere but the backlog's build time, which its first
     * recorded drain reports.
     */
    private void ensureBacklog(TestPoint point, int index, String identity, boolean forWarmUp)
            throws Exception {
        connect(point);
        if (reusableBacklogFor(identity) != null) return;
        if (workload.drainBacklogConfig.preBuildBacklogs) {
            removeBacklog(identity);
        } else {
            clearBacklogs();
        }
        List<String> keptTopics = workload.drainBacklogConfig.reuseTopic
                ? TopicReuse.topicNames(point, cluster.persistentTopicPrefix(), identity) : null;
        if (keptTopics != null && adoptKeptBacklog(point, index, identity, keptTopics, forWarmUp, false, null)) return;
        CoordinatorLog.logSubPhase(log, "Building reusable backlog ("
                + (forWarmUp ? "for warm-up of test point " : "before test point ") + (index + 1) + ")");
        buildAndStoreBacklog(point, index, identity, keptTopics, forWarmUp, false,
                point.label() + (forWarmUp ? " (warm-up backlog build)" : " (backlog build)"), true);
    }

    /** Builds one reusable backlog, stops its producers, waits for end offsets to settle, and stores it. */
    private PreparedTopics buildAndStoreBacklog(TestPoint point, int index, String identity, List<String> keptTopics,
                                                boolean forWarmUp, boolean preBuilt, String topologyLabel,
                                                boolean runCleanup) throws Exception {
        // Its own entry in the planned topologies, apart from the test point's.
        PreparedTopics prepared = prepareTopics(point, null, keptTopics, allRetainedTopics(),
                identity, topologyLabel, runCleanup);
        DrainBacklogConfig dbc = point.drainBacklogConfig();
        var build = new DrainBacklogResult.DrainData();
        buildBacklog(point, dbc, dbc.buildRate > 0 ? dbc.buildRate : point.producerRate(),
                new TestResult.PerformanceResults(), build);
        ReusableBacklog recorded = finishBuildAndRecordBacklog(identity, index, point.label(),
                prepared.backlogTopics(), point.kafkaConfig().transactionsEnabled(), forWarmUp, build.buildDurationMs);
        recorded.preBuilt = preBuilt;
        putBacklog(identity, recorded);
        return prepared;
    }

    /**
     * With reuseTopic: takes the point's kept backlog as the one to drain if
     * a complete one is on the cluster, and returns whether it did. Deletes
     * topics that cannot be drained as-is (e.g. an interrupted build), so the
     * caller builds the backlog afresh.
     *
     * @param cachedExistingTopics optional pre-fetched cluster topic set (updated in place
     *                             if unusable topics are deleted), or null to query the cluster
     */
    private boolean adoptKeptBacklog(TestPoint point, int index, String identity, List<String> topics,
                                     boolean forWarmUp, boolean preBuilt, Set<String> cachedExistingTopics) {
        Set<String> existing = cachedExistingTopics != null ? cachedExistingTopics : cluster.listTopicNames();
        List<String> present = topics.stream().filter(existing::contains).toList();
        boolean allPresent = present.size() == topics.size();
        TopicReuse.Assessment assessment = TopicReuse.assess(topics, point.partitionsPerTopic(),
                TopicReuse.minRecords(point),
                present.isEmpty() ? Map.of() : cluster.partitionCounts(present),
                allPresent ? cluster.startOffsets(topics) : Map.of(),
                allPresent ? cluster.endOffsets(topics) : Map.of());
        switch (assessment) {
            case TopicReuse.Absent absent -> {
                log.info("    Kept topic {} absent — building", CoordinatorLog.compactTopics(topics));
                return false;
            }
            case TopicReuse.Unusable unusable -> {
                log.warn("    Cannot drain kept backlog in {} ({}) — deleting and rebuilding",
                        CoordinatorLog.compactTopics(topics), unusable.reason());
                cluster.deleteTopics(present);
                if (cachedExistingTopics != null) {
                    cachedExistingTopics.removeAll(present);
                }
                return false;
            }
            case TopicReuse.Usable usable -> {
                ReusableBacklog adopted = ReusableBacklog.of(identity, index, point.label(), topics, usable.endOffsets());
                adopted.records = usable.records();
                adopted.builtForWarmUp = forWarmUp;
                adopted.preBuilt = preBuilt;
                adopted.adopted = true;
                putBacklog(identity, adopted);
                log.info("    Found complete kept backlog in {}: {} records — skipping build",
                        CoordinatorLog.compactTopics(topics), CoordinatorLog.formatCount(usable.records()));
                return true;
            }
        }
    }

    /**
     * Finishes a reusable backlog build: pauses and flushes every producer so
     * buffered and in-flight batches are acknowledged, closes the build
     * producers so no client can append afterwards, waits for broker-side end
     * offsets to stop advancing, and records the backlog for reuse.
     */
    private ReusableBacklog finishBuildAndRecordBacklog(String identity, int index, String label,
                                                        List<String> topics, boolean transactional,
                                                        boolean forWarmUp, long buildDurationMs) throws IOException {
        return finishBuildAndRecordBacklog(identity, index, label, topics, transactional, forWarmUp, buildDurationMs,
                () -> cluster.endOffsets(topics), OFFSET_SETTLE_CHECK_MS);
    }

    ReusableBacklog finishBuildAndRecordBacklog(String identity, int index, String label,
                                                List<String> topics, boolean transactional,
                                                boolean forWarmUp, long buildDurationMs,
                                                Supplier<Map<TopicPartition, Long>> endOffsetsSupplier,
                                                long settleCheckMs) throws IOException {
        worker.pauseProducers();
        worker.flushProducers();
        long recordsSent = worker.getCountersStats().messagesSent();
        // Producers are no longer needed: close them before reading end offsets
        // so no client can flush buffered batches or append after recording.
        log.info("    Stopping build producers and settling offsets...");
        worker.stopAll();
        if (!stopRequested.get()) {
            worker.awaitStopComplete(java.time.Duration.ofMinutes(5));
        }
        Map<TopicPartition, Long> endOffsets = awaitOffsetsSettled(endOffsetsSupplier, settleCheckMs);
        ReusableBacklog recorded = recordBacklog(identity, index, label, topics, transactional, endOffsets, recordsSent);
        recorded.builtForWarmUp = forWarmUp;
        recorded.buildDurationMs = buildDurationMs;
        return recorded;
    }

    /**
     * Waits for the backlog topics' broker-side end offsets to stop advancing
     * after producers have been flushed and closed (e.g. while followers catch
     * up under {@code acks=1} or late writes land under {@code acks=0}).
     */
    private Map<TopicPartition, Long> awaitOffsetsSettled(Supplier<Map<TopicPartition, Long>> endOffsetsSupplier,
                                                          long checkIntervalMs) {
        Map<TopicPartition, Long> offsets = endOffsetsSupplier.get();
        for (int i = 0; i < OFFSET_SETTLE_MAX_CHECKS; i++) {
            sleep(checkIntervalMs);
            Map<TopicPartition, Long> now = endOffsetsSupplier.get();
            if (now.equals(offsets)) {
                return now;
            }
            offsets = now;
        }
        log.warn("    Topic end offsets were still advancing {}s after producers stopped",
                OFFSET_SETTLE_MAX_CHECKS * checkIntervalMs / 1000);
        return offsets;
    }

    /** A backlog's origin, for log lines. */
    private static String describe(ReusableBacklog b) {
        if (b.adopted) {
            String compact = CoordinatorLog.compactTopics(b.topics);
            return b.preBuilt
                    ? "kept in " + compact + ", pre-checked before test points"
                    : "kept in " + compact + ", found before " + (b.builtForWarmUp ? "the warm-up of " : "")
                            + "test point " + (b.builtAtTestPoint + 1);
        }
        if (b.preBuilt) {
            return "pre-built before test points (first used by test point " + (b.builtAtTestPoint + 1)
                    + ": " + b.builtAtLabel + ")";
        }
        return b.builtForWarmUp
                ? "built for the warm-up of test point " + (b.builtAtTestPoint + 1)
                : "built before test point " + (b.builtAtTestPoint + 1) + " (" + b.builtAtLabel + ")";
    }

    /** Stops the previous clients and connects to the cluster with the point's Kafka config. */
    private void connect(TestPoint point) throws IOException {
        worker.stopAll();
        worker.awaitStopComplete(java.time.Duration.ofMinutes(10));
        KafkaConfig pointConfig = point.kafkaConfig();
        worker.setKafkaConfig(pointConfig);
        openCluster(pointConfig);
    }

    /** The topics a prepared test point uses, and those holding its backlog. */
    private record PreparedTopics(List<String> allTopics, List<String> backlogTopics) {}

    /**
     * Clears what the previous test point left (keeping every topic in
     * {@code keepOnCluster}), plans the topology and creates its topics. Shared
     * by test points and the builds that run before them.
     *
     * @param keepOnCluster topics belonging to all currently retained backlogs
     *                      that test-topic cleanup must not delete
     * @param keptTopics    with reuseTopic, the names of the kept backlog about
     *                      to be built (created here), else null
     */
    private PreparedTopics prepareTopics(TestPoint point, ReusableBacklog reused, List<String> keptTopics,
                                         Set<String> keepOnCluster, String identity, String label) throws Exception {
        return prepareTopics(point, reused, keptTopics, keepOnCluster, identity, label, true);
    }

    private PreparedTopics prepareTopics(TestPoint point, ReusableBacklog reused, List<String> keptTopics,
                                         Set<String> keepOnCluster, String identity, String label,
                                         boolean runCleanup) throws Exception {
        Set<String> existingInputTopics = reused != null ? Set.copyOf(reused.topics) : Set.of();
        if (runCleanup) {
            cleanupLeftovers(keepOnCluster);
        }
        cancelLeftoverFlinkJobs(point);

        throwOnStopRequested(stopRequested);

        // Plan first, then create the actual Kafka topics from the planned topic
        // names. A reused backlog's topics already exist; the rest (Flink output
        // topics, a kept backlog about to be built) are created fresh. Reusable
        // backlogs get unlimited retention.
        planTopology(point.topics(), point.partitionsPerTopic(),
                point.producersPerTopic(), point.consumerGroupsPerTopic(), point.consumersPerGroup(),
                point.consumerType(), point.consumerProcMsMin(), point.consumerProcMsMax(), point.consumerProcParallelism(),
                point.consumerProcMode(), point.consumerProcCapacity(),
                point.messageDistributor(), point.messageDistributorSkew(),
                false /* correctness off */,
                false /* dynamic consumer assignment */,
                outputPartitionsPerTopic(point),
                reused != null ? reused.topics : keptTopics);
        recordPlannedTopology(label, workload.engineConfig.printTopology);
        List<String> allTopics = createPlannedTopics(existingInputTopics,
                identity != null ? BacklogReuse.RETENTION_OVERRIDES : Map.of());
        List<String> backlogTopics = point.flink() != null
                ? new ArrayList<>(plannedTopology.pipelineTopics().keySet())
                : allTopics;
        // Set before producers: consumers, created after the backlog is
        // built, read the same dataset's record format.
        configureDataset(point);
        return new PreparedTopics(allTopics, backlogTopics);
    }

    /**
     * The backlog on the cluster if this point can drain it again: built for
     * the same identity and still intact (see {@link BacklogReuse#checkIntact}).
     * Records appended within the allowed margin become part of the backlog.
     * Otherwise null, logging why.
     */
    private ReusableBacklog reusableBacklogFor(String identity) {
        return reusableBacklogFor(identity, null);
    }

    private ReusableBacklog reusableBacklogFor(String identity, Set<String> cachedExistingTopics) {
        ReusableBacklog candidate = backlogs.get(identity);
        if (candidate == null) {
            if (!workload.drainBacklogConfig.preBuildBacklogs && !backlogs.isEmpty()) {
                ReusableBacklog previous = backlogs.values().iterator().next();
                log.info("    Build settings differ from backlog {} — building a new backlog", describe(previous));
            }
            return null;
        }
        Set<String> existingTopics = cachedExistingTopics != null ? cachedExistingTopics : cluster.listTopicNames();
        BacklogReuse.Integrity integrity = existingTopics.containsAll(candidate.topics)
                ? BacklogReuse.checkIntact(candidate, existingTopics,
                        cluster.startOffsets(candidate.topics), cluster.endOffsets(candidate.topics))
                : BacklogReuse.checkIntact(candidate, existingTopics, Map.of(), Map.of());
        switch (integrity) {
            case BacklogReuse.NotIntact notIntact -> {
                // Callers say what follows: a build, or a failed test point.
                log.warn("Cannot reuse the backlog {} ({})", describe(candidate), notIntact.reason());
                return null;
            }
            case BacklogReuse.Intact intact -> {
                if (intact.appended() > 0) {
                    // Late arrivals after recording (within the allowed margin).
                    // Drain what is there, so the counts stay exact.
                    log.warn("    {} records were appended to the backlog {} since it was recorded"
                                    + " (within the allowed margin): draining {} records",
                            intact.appended(), describe(candidate), candidate.records + intact.appended());
                    candidate.records += intact.appended();
                    candidate.endOffsets.clear();
                    intact.endOffsets().forEach((tp, offset) -> candidate.endOffsets.put(tp.toString(), offset));
                }
                return candidate;
            }
        }
    }

    /** Captures a just-built backlog so following test points can drain it again. */
    private ReusableBacklog recordBacklog(String identity, int index, String label, List<String> topics,
                                          boolean transactional, Map<TopicPartition, Long> endOffsets,
                                          long recordsSent) {
        var b = ReusableBacklog.of(identity, index, label, topics, endOffsets);
        long offsetTotal = b.endOffsets.values().stream().mapToLong(Long::longValue).sum();
        if (transactional) {
            // Transaction commit markers occupy offsets, so end offsets overstate
            // the records consumers will read; keep the producer ack count instead.
            b.records = recordsSent;
            log.info("    Backlog kept for reuse: {} records acked by transactional producers (end offsets total {})",
                    CoordinatorLog.formatCount(recordsSent), CoordinatorLog.formatCount(offsetTotal));
        } else {
            b.records = offsetTotal;
            log.info("    Backlog kept for reuse: {} records ({} acked)",
                    CoordinatorLog.formatCount(offsetTotal), CoordinatorLog.formatCount(recordsSent));
        }
        return b;
    }

    /** Discards period stats and returns the new sample start time. Unlike
     *  {@code startMeasurementWindow()}, stamps before the call, matching the
     *  sampling loops. */
    private long resetSampleClock() throws IOException {
        long now = System.nanoTime();
        worker.getPeriodStats();
        return now;
    }

    /** Polls the cumulative counters until consumers receive their first
     *  message and returns that time. Gives up after the drain timeout or
     *  idle period (if set), returning the time of giving up so the drain
     *  loop can end the same way. */
    private long awaitFirstReceive(int drainTimeoutMinutes, int drainIdleSeconds) throws IOException {
        long baselineRecv = worker.getCountersStats().messagesReceived();
        long now = System.currentTimeMillis();
        long deadline = Math.min(
                drainTimeoutMinutes > 0 ? now + drainTimeoutMinutes * 60_000L : Long.MAX_VALUE,
                drainIdleSeconds > 0 ? now + drainIdleSeconds * 1000L : Long.MAX_VALUE);
        while (System.currentTimeMillis() < deadline) {
            sleep(FIRST_RECEIVE_CHECK_INTERVAL_MS);
            if (worker.getCountersStats().messagesReceived() > baselineRecv) {
                break;
            }
        }
        return System.currentTimeMillis();
    }

    private void recordPeriodResults(TestResult.PerformanceResults r, PeriodStats stats,
                                     double publishRate, double consumeRate) {
        r.sent.add(stats.messagesSent);
        r.consumed.add(stats.messagesReceived);
        r.publishFailed.add(stats.errors);
        r.consumeFailed.add(stats.pollErrors);

        r.publishRate.add(publishRate);
        r.consumeRate.add(consumeRate);
        r.addByteRates(stats, publishRate, consumeRate);

        r.publishLatencyAvg.add(microsToMillis(stats.publishLatency.getMean()));
        r.publishLatencyMin.add(microsToMillis(stats.publishLatency.getMinValue()));
        r.publishLatency50pct.add(microsToMillis(stats.publishLatency.getValueAtPercentile(50)));
        r.publishLatency75pct.add(microsToMillis(stats.publishLatency.getValueAtPercentile(75)));
        r.publishLatency95pct.add(microsToMillis(stats.publishLatency.getValueAtPercentile(95)));
        r.publishLatency99pct.add(microsToMillis(stats.publishLatency.getValueAtPercentile(99)));
        r.publishLatency999pct.add(microsToMillis(stats.publishLatency.getValueAtPercentile(99.9)));
        r.publishLatency9999pct.add(microsToMillis(stats.publishLatency.getValueAtPercentile(99.99)));
        r.publishLatencyMax.add(microsToMillis(stats.publishLatency.getMaxValue()));
    }



    private void populateWorkloadConfig(TestResult.WorkloadConfig wc, TestPoint point) {
        wc.topics = point.topics();
        wc.partitionsPerTopic = point.partitionsPerTopic();
        wc.messageSize = point.messageSize();
        wc.setDataset(point.dataset());
        wc.setFlink(point.flink());
        wc.messageDistributor = point.messageDistributor().name();
        wc.producersPerTopic = point.producersPerTopic();
        wc.producerRate = point.producerRate();
        wc.consumerGroupsPerTopic = point.consumerGroupsPerTopic();
        wc.consumersPerGroup = point.consumersPerGroup();
        wc.sampleRateMillis = point.drainBacklogConfig().sampleRateMillis;
    }

    @Override
    public void close() throws Exception {
        stopFlink();
        try {
            worker.stopAll();
            worker.awaitStopComplete(java.time.Duration.ofMinutes(5));
        } catch (Exception e) {
            log.error("Unable to stop workload - {}", e.toString());
        }
        if (cluster != null) {
            cluster.close();
            cluster = null;
        }
    }

    private static double microsToMillis(double microTime) {
        return microTime / 1000;
    }

    private static double microsToMillis(long microTime) {
        return microTime / 1000.0;
    }

    /** Push effective {@code engineConfig.printMessages} to the worker once.
     *  For drain-backlog the effective rate is the max of base producerRate,
     *  buildRate (build phase) and backlogProducerRate (drain phase). If any
     *  of those exceeds 50 msg/s on any test point, printing is disabled. */
    private void applyPrintMessages(List<TestPoint> allPoints) {
        boolean configured = workload.engineConfig.printingRequested();
        boolean effective = configured && allPoints.stream().allMatch(p -> {
            double max = p.producerRate();
            if (p.drainBacklogConfig() != null) {
                max = Math.max(max, p.drainBacklogConfig().buildRate);
                max = Math.max(max, p.drainBacklogConfig().backlogProducerRate);
            }
            return max <= 50;
        });
        if (configured && !effective) {
            log.warn("engineConfig.printMessages/printContents disabled: at least one test " +
                     "point has producer rate > 50 msg/s (build/drain/base)");
        }
        worker.setPrintMessages(effective);
        worker.setPrintContents(effective && workload.engineConfig.printContents);
    }
}
