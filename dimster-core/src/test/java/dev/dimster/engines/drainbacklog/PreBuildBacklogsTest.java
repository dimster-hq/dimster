package dev.dimster.engines.drainbacklog;

import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.exc.UnrecognizedPropertyException;
import com.fasterxml.jackson.dataformat.yaml.YAMLFactory;
import dev.dimster.ScenarioExpander;
import dev.dimster.ScenarioExpander.TestPoint;
import dev.dimster.kafka.KafkaCluster;
import dev.dimster.kafka.KafkaConfig;
import dev.dimster.spi.kafka.GroupKind;
import dev.dimster.spi.kafka.PartitionState;
import dev.dimster.spi.kafka.RawAdmin;
import dev.dimster.spi.kafka.ShareGroupInfo;
import dev.dimster.spi.kafka.ShareGroupOffsetInfo;
import dev.dimster.utils.StopRequestedException;
import dev.dimster.worker.Worker;
import dev.dimster.worker.commands.ClientHealth;
import dev.dimster.worker.commands.CountersStats;
import dev.dimster.worker.commands.PeriodStats;
import dev.dimster.worker.commands.ProducerWorkAssignment;
import dev.dimster.worker.topology.ConsumerSet;
import dev.dimster.worker.topology.TopologyPlanner;
import dev.dimster.worker.topology.VirtualConsumer;
import dev.dimster.worker.topology.VirtualProducer;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.junit.Test;

import java.io.File;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.Assert.*;

/**
 * Verifies {@code drainBacklogConfig.preBuildBacklogs} and
 * {@code preBuildBacklogCooldownSeconds}: YAML validation, workload-level
 * restriction, upfront build sequencing, cooldown skipping when nothing is
 * built, retention across warm-up and non-adjacent reuse, cleanup after last
 * use, and checkpoint/resume.
 */
public class PreBuildBacklogsTest {

    private static final ObjectMapper YAML = new ObjectMapper(new YAMLFactory())
            .configure(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES, true)
            .enable(DeserializationFeature.ACCEPT_SINGLE_VALUE_AS_ARRAY);

    private static final ObjectMapper JSON = new ObjectMapper();

    private static DrainBacklogWorkload parseWorkload(String drainConfig, String scenarios) throws Exception {
        return YAML.readValue("""
                name: prebuild-test
                drainBacklogConfig:
                %s
                baseWorkload:
                  topics: 1
                  partitionsPerTopic: 2
                  messageSize: 100
                  producersPerTopic: 1
                  producerRate: 1000
                  consumerGroupsPerTopic: 1
                  consumersPerGroup: 1
                  kafkaConfig:
                    name: test
                    replicationFactor: 1
                    commonConfig:
                      bootstrap.servers: localhost:9092
                    classicConsumerConfig:
                      auto.offset.reset: earliest
                %s
                """.formatted(drainConfig, scenarios), DrainBacklogWorkload.class);
    }

    // ─── Config & validation ───────────────────────────────────────────

    @Test
    public void defaults_are_off_and_60_seconds() throws Exception {
        DrainBacklogWorkload wl = parseWorkload("  backlogSizeGB: 1", "");
        assertFalse(wl.drainBacklogConfig.preBuildBacklogs);
        assertEquals(60, wl.drainBacklogConfig.preBuildBacklogCooldownSeconds);
    }

    @Test
    public void scenarios_cannot_set_pre_build_fields() {
        assertThrows(UnrecognizedPropertyException.class, () -> parseWorkload(
                "  reuseBacklog: true",
                """
                scenarios:
                  - name: a
                    drainBacklogConfig:
                      preBuildBacklogs: true
                """));
        assertThrows(UnrecognizedPropertyException.class, () -> parseWorkload(
                "  reuseBacklog: true\n  preBuildBacklogs: true",
                """
                scenarios:
                  - name: a
                    drainBacklogConfig:
                      preBuildBacklogCooldownSeconds: 10
                """));
    }

    @Test
    public void rejects_pre_build_without_reuse() throws Exception {
        DrainBacklogWorkload wl = parseWorkload("  preBuildBacklogs: true", "");
        var ex = assertThrows(IllegalArgumentException.class, () ->
                ScenarioExpander.expand(wl.baseWorkload, wl.scenarios, null, wl.drainBacklogConfig));
        assertTrue(ex.getMessage(), ex.getMessage().contains("reuseBacklog"));
        assertTrue(ex.getMessage(), ex.getMessage().contains("reuseTopic"));
    }

    @Test
    public void rejects_negative_pre_build_cooldown() throws Exception {
        DrainBacklogWorkload wl = parseWorkload(
                "  reuseBacklog: true\n  preBuildBacklogs: true\n  preBuildBacklogCooldownSeconds: -5", "");
        var ex = assertThrows(IllegalArgumentException.class, () ->
                ScenarioExpander.expand(wl.baseWorkload, wl.scenarios, null, wl.drainBacklogConfig));
        assertTrue(ex.getMessage(), ex.getMessage().contains("preBuildBacklogCooldownSeconds"));
    }

    @Test
    public void accepts_zero_cooldown_and_either_reuse_mode() throws Exception {
        for (String reuse : List.of("reuseBacklog: true", "reuseTopic: true")) {
            DrainBacklogWorkload wl = parseWorkload(
                    "  " + reuse + "\n  preBuildBacklogs: true\n  preBuildBacklogCooldownSeconds: 0", "");
            List<TestPoint> pts = ScenarioExpander.expand(wl.baseWorkload, wl.scenarios, null, wl.drainBacklogConfig);
            assertEquals(1, pts.size());
        }
    }

    // ─── Engine lifecycle tests ────────────────────────────────────────

    @Test
    public void pre_builds_all_distinct_backlogs_before_warmup_and_drains_and_cleans_up_after_last_use()
            throws Exception {
        // Identities: [A (2 parts), B (4 parts), A (2 parts, different consumer count)].
        DrainBacklogWorkload wl = parseWorkload("""
                  backlogMessages: 2000
                  sampleRateMillis: 10
                  reuseBacklog: true
                  preBuildBacklogs: true
                  preBuildBacklogCooldownSeconds: 45
                  warmup: true
                """, """
                scenarios:
                  - name: s1
                    label: [p2-c1]
                    partitionsPerTopic: [2]
                    consumersPerGroup: [1]
                  - name: s2
                    label: [p4-c1]
                    partitionsPerTopic: [4]
                    consumersPerGroup: [1]
                  - name: s3
                    label: [p2-c2]
                    partitionsPerTopic: [2]
                    consumersPerGroup: [2]
                """);

        List<String> events = new ArrayList<>();
        FakeRawAdmin admin = new FakeRawAdmin(events);
        FakeWorker worker = new FakeWorker(admin, events, 2000);
        TestDrainBacklogEngine engine = newEngine(wl, admin, worker, events, new AtomicBoolean(false));

        DrainBacklogResult result = engine.run();

        // Exactly two builds occurred (A and B), both before cooldown, and zero builds after cooldown.
        int cooldownIdx = events.indexOf("preBuildCooldown:45000");
        assertTrue("Expected a single 45s pre-build cooldown, events=" + events, cooldownIdx > 0);
        List<String> builds = events.stream().filter(e -> e.startsWith("build:")).toList();
        assertEquals("Expected 2 upfront builds, got " + builds, 2, builds.size());
        for (String b : builds) {
            assertTrue("Build must precede pre-build cooldown: " + events, events.indexOf(b) < cooldownIdx);
        }

        // Four drains occurred (1 warm-up + 3 recorded), all strictly after the cooldown.
        List<String> drains = events.stream().filter(e -> e.startsWith("drain:")).toList();
        assertEquals("Expected 4 drains (warm-up + 3 test points), got " + drains, 4, drains.size());
        for (int i = 0; i < events.size(); i++) {
            if (events.get(i).startsWith("drain:")) {
                assertTrue("Drain must follow pre-build cooldown: " + events, i > cooldownIdx);
            }
        }

        // Warm-up (drain 0), test point 0 (drain 1), and test point 2 (drain 3) all share topic A;
        // test point 1 (drain 2) uses topic B.
        String topicA = builds.get(0).substring("build:".length());
        String topicB = builds.get(1).substring("build:".length());
        assertNotEquals(topicA, topicB);
        assertEquals("drain:" + topicA, drains.get(0)); // warm-up
        assertEquals("drain:" + topicA, drains.get(1)); // point 0
        assertEquals("drain:" + topicB, drains.get(2)); // point 1
        assertEquals("drain:" + topicA, drains.get(3)); // point 2 (non-adjacent reuse!)

        // Topic B is deleted right after point 1 (before point 2 drains topic A);
        // topic A is deleted only after point 2 finishes.
        int drainPoint1Idx = indexOfOccurrence(events, "drain:" + topicB, 1);
        int drainPoint2Idx = indexOfOccurrence(events, "drain:" + topicA, 3);
        int deleteBIdx = events.indexOf("deleteTopics:[" + topicB + "]");
        int deleteAIdx = events.indexOf("deleteTopics:[" + topicA + "]");
        assertTrue("Topic B should be deleted after point 1 and before point 2: " + events,
                deleteBIdx > drainPoint1Idx && deleteBIdx < drainPoint2Idx);
        assertTrue("Topic A should be deleted only after point 2: " + events,
                deleteAIdx > drainPoint2Idx);
        assertTrue("No test topics should remain after completion", admin.listTopicNames().isEmpty());

        // Check recorded provenance and final cleanup of checkpoint-only fields.
        assertEquals(3, result.scenarioResults.size());
        var t0 = result.scenarioResults.get(0).tests.get(0).drain;
        var t1 = result.scenarioResults.get(1).tests.get(0).drain;
        var t2 = result.scenarioResults.get(2).tests.get(0).drain;
        assertNull(t0.reusedBacklogFrom);
        assertEquals(Boolean.TRUE, t0.drainedByWarmUp);
        assertEquals(2000L, t0.backlogMessages);

        assertNull(t1.reusedBacklogFrom);
        assertNull(t1.drainedByWarmUp);
        assertEquals(2000L, t1.backlogMessages);

        assertEquals(Integer.valueOf(0), t2.reusedBacklogFrom);
        assertEquals(0L, t2.buildDurationMs);
        assertNull(t2.drainedByWarmUp);
        assertEquals(2000L, t2.backlogMessages);

        assertNull(result.reusableBacklog);
        assertNull(result.preBuiltBacklogs);
    }

    @Test
    public void reuse_topic_skips_cooldown_when_all_backlogs_already_exist() throws Exception {
        DrainBacklogWorkload wl = parseWorkload("""
                  backlogMessages: 2000
                  sampleRateMillis: 10
                  reuseTopic: true
                  preBuildBacklogs: true
                  preBuildBacklogCooldownSeconds: 60
                """, """
                scenarios:
                  - name: s1
                    partitionsPerTopic: [2]
                  - name: s2
                    partitionsPerTopic: [4]
                """);

        List<TestPoint> pts = ScenarioExpander.expand(wl.baseWorkload, wl.scenarios, null, wl.drainBacklogConfig);
        List<String> events = new ArrayList<>();
        FakeRawAdmin admin = new FakeRawAdmin(events);
        String keptA = seedKeptTopic(admin, pts.get(0), 2000);
        String keptB = seedKeptTopic(admin, pts.get(1), 2000);

        FakeWorker worker = new FakeWorker(admin, events, 2000);
        TestDrainBacklogEngine engine = newEngine(wl, admin, worker, events, new AtomicBoolean(false));
        DrainBacklogResult result = engine.run();

        assertTrue("Expected zero builds when all kept topics exist, events=" + events,
                events.stream().noneMatch(e -> e.startsWith("build:")));
        assertTrue("Expected cooldown to be skipped when nothing was built, events=" + events,
                events.stream().noneMatch(e -> e.startsWith("preBuildCooldown:")));

        assertEquals(Boolean.TRUE, result.scenarioResults.get(0).tests.get(0).drain.reusedTopic);
        assertEquals(0L, result.scenarioResults.get(0).tests.get(0).drain.buildDurationMs);
        assertEquals(List.of(keptA), result.scenarioResults.get(0).tests.get(0).drain.backlogTopics);

        assertEquals(Boolean.TRUE, result.scenarioResults.get(1).tests.get(0).drain.reusedTopic);
        assertEquals(0L, result.scenarioResults.get(1).tests.get(0).drain.buildDurationMs);
        assertEquals(List.of(keptB), result.scenarioResults.get(1).tests.get(0).drain.backlogTopics);

        // Kept topics are never deleted.
        assertEquals(Set.of(keptA, keptB), admin.listTopicNames());
    }

    @Test
    public void reuse_topic_builds_only_missing_backlog_and_runs_cooldown_once() throws Exception {
        DrainBacklogWorkload wl = parseWorkload("""
                  backlogMessages: 2000
                  sampleRateMillis: 10
                  reuseTopic: true
                  preBuildBacklogs: true
                  preBuildBacklogCooldownSeconds: 30
                """, """
                scenarios:
                  - name: s1
                    partitionsPerTopic: [2]
                  - name: s2
                    partitionsPerTopic: [4]
                """);

        List<TestPoint> pts = ScenarioExpander.expand(wl.baseWorkload, wl.scenarios, null, wl.drainBacklogConfig);
        List<String> events = new ArrayList<>();
        FakeRawAdmin admin = new FakeRawAdmin(events);
        String keptA = seedKeptTopic(admin, pts.get(0), 2000);
        String keptB = TopicReuse.topicNames(pts.get(1), KafkaCluster.PERSISTENT_TOPIC_PREFIX,
                BacklogReuse.identity(pts.get(1))).get(0);

        FakeWorker worker = new FakeWorker(admin, events, 2000);
        TestDrainBacklogEngine engine = newEngine(wl, admin, worker, events, new AtomicBoolean(false));
        DrainBacklogResult result = engine.run();

        List<String> builds = events.stream().filter(e -> e.startsWith("build:")).toList();
        assertEquals(List.of("build:" + keptB), builds);
        List<String> cooldowns = events.stream().filter(e -> e.startsWith("preBuildCooldown:")).toList();
        assertEquals(List.of("preBuildCooldown:30000"), cooldowns);
        assertTrue("Cooldown must run after the missing build and before the first drain: " + events,
                events.indexOf("build:" + keptB) < events.indexOf("preBuildCooldown:30000")
                        && events.indexOf("preBuildCooldown:30000") < events.indexOf("drain:" + keptA));

        assertEquals(Boolean.TRUE, result.scenarioResults.get(0).tests.get(0).drain.reusedTopic);
        assertNull(result.scenarioResults.get(1).tests.get(0).drain.reusedTopic);
        assertEquals(Set.of(keptA, keptB), admin.listTopicNames());
    }

    @Test
    public void cooldown_zero_disables_post_prebuild_wait() throws Exception {
        DrainBacklogWorkload wl = parseWorkload("""
                  backlogMessages: 2000
                  sampleRateMillis: 10
                  reuseBacklog: true
                  preBuildBacklogs: true
                  preBuildBacklogCooldownSeconds: 0
                """, """
                scenarios:
                  - name: s1
                    consumersPerGroup: [1, 2]
                """);

        List<String> events = new ArrayList<>();
        FakeRawAdmin admin = new FakeRawAdmin(events);
        FakeWorker worker = new FakeWorker(admin, events, 2000);
        TestDrainBacklogEngine engine = newEngine(wl, admin, worker, events, new AtomicBoolean(false));
        engine.run();

        assertEquals(1, events.stream().filter(e -> e.startsWith("build:")).count());
        assertTrue("Cooldown 0 must not sleep: " + events,
                events.stream().noneMatch(e -> e.startsWith("preBuildCooldown:")));
    }

    @Test
    public void checkpoint_and_resume_reuses_intact_pre_built_backlogs_without_rebuilding_or_cooldown()
            throws Exception {
        DrainBacklogWorkload wl = parseWorkload("""
                  backlogMessages: 2000
                  sampleRateMillis: 10
                  reuseBacklog: true
                  preBuildBacklogs: true
                  preBuildBacklogCooldownSeconds: 60
                """, """
                scenarios:
                  - name: s1
                    partitionsPerTopic: [2]
                    consumersPerGroup: [1]
                  - name: s2
                    partitionsPerTopic: [4]
                    consumersPerGroup: [1]
                  - name: s3
                    partitionsPerTopic: [2]
                    consumersPerGroup: [2]
                """);

        List<String> run1Events = new ArrayList<>();
        FakeRawAdmin admin = new FakeRawAdmin(run1Events);
        FakeWorker worker1 = new FakeWorker(admin, run1Events, 2000);
        AtomicBoolean stop1 = new AtomicBoolean(false);
        TestDrainBacklogEngine engine1 = newEngine(wl, admin, worker1, run1Events, stop1);

        // Stop right after point 0's checkpoint is captured (before cooldownBetweenTests runs).
        AtomicReference<String> checkpointJson = new AtomicReference<>();
        assertThrows(StopRequestedException.class, () -> engine1.run(0, null, (completedIdx, partial) -> {
            assertEquals(0, completedIdx);
            try {
                checkpointJson.set(JSON.writeValueAsString(partial));
            } catch (Exception e) {
                throw new RuntimeException(e);
            }
            stop1.set(true);
        }));
        assertNotNull(checkpointJson.get());

        // Verify checkpoint JSON preserved both A (already drained once) and B (not yet drained).
        DrainBacklogResult partial = JSON.readValue(checkpointJson.get(), DrainBacklogResult.class);
        assertNull(partial.reusableBacklog);
        assertNotNull(partial.preBuiltBacklogs);
        assertEquals(2, partial.preBuiltBacklogs.size());
        assertEquals(2, admin.listTopicNames().size());

        // Resume at test point 1 against the same cluster: no builds and no pre-build cooldown.
        List<String> run2Events = new ArrayList<>();
        admin.setEvents(run2Events);
        FakeWorker worker2 = new FakeWorker(admin, run2Events, 2000);
        TestDrainBacklogEngine engine2 = newEngine(wl, admin, worker2, run2Events, new AtomicBoolean(false));

        DrainBacklogResult resumed = engine2.run(1, partial, null);

        assertTrue("Resume must not rebuild intact pre-built backlogs: " + run2Events,
                run2Events.stream().noneMatch(e -> e.startsWith("build:")));
        assertTrue("Resume must skip cooldown when all backlogs were intact: " + run2Events,
                run2Events.stream().noneMatch(e -> e.startsWith("preBuildCooldown:")));

        assertEquals(3, resumed.scenarioResults.size());
        assertNull(resumed.scenarioResults.get(1).tests.get(0).drain.reusedBacklogFrom);
        assertEquals(Integer.valueOf(0), resumed.scenarioResults.get(2).tests.get(0).drain.reusedBacklogFrom);
        assertEquals(0L, resumed.scenarioResults.get(2).tests.get(0).drain.buildDurationMs);
        assertNull(resumed.preBuiltBacklogs);
        assertTrue("All test topics should be cleaned up after resumed completion", admin.listTopicNames().isEmpty());
    }

    @Test
    public void pre_build_with_many_existing_reuse_topics_lists_cluster_topics_once() throws Exception {
        StringBuilder scenarios = new StringBuilder("scenarios:\n");
        for (int i = 1; i <= 12; i++) {
            scenarios.append("  - name: s").append(i).append("\n")
                    .append("    partitionsPerTopic: [").append(i).append("]\n");
        }
        DrainBacklogWorkload wl = parseWorkload("""
                  backlogMessages: 2000
                  sampleRateMillis: 10
                  reuseTopic: true
                  preBuildBacklogs: true
                  preBuildBacklogCooldownSeconds: 30
                """, scenarios.toString());

        List<TestPoint> pts = ScenarioExpander.expand(wl.baseWorkload, wl.scenarios, null, wl.drainBacklogConfig);
        List<String> events = new ArrayList<>();
        FakeRawAdmin admin = new FakeRawAdmin(events);
        Set<String> expectedKept = new LinkedHashSet<>();
        for (TestPoint pt : pts) {
            expectedKept.add(seedKeptTopic(admin, pt, 2000));
        }

        // Snapshot listTopicNames() right as test point 0 starts (connect #13, after all 12 pre-build entries).
        FakeWorker worker = new FakeWorker(admin, events, 2000);
        AtomicInteger preBuildListCalls = new AtomicInteger(-1);
        TestDrainBacklogEngine engine = newEngine(wl, admin, worker, events, new AtomicBoolean(false));
        engine.onOpenCluster = connectCount -> {
            if (connectCount == 13) {
                preBuildListCalls.set(admin.listTopicNamesCalls.get());
            }
        };

        DrainBacklogResult result = engine.run();

        assertEquals("all 12 scenarios must complete", 12, result.scenarioResults.size());
        assertTrue("zero builds when all 12 kept topics exist",
                events.stream().noneMatch(e -> e.startsWith("build:")));
        assertEquals("preBuildBacklogs must list cluster topics only once for all 12 kept backlogs",
                1, preBuildListCalls.get());
        assertEquals(expectedKept, admin.listTopicNames());
    }

    @Test
    public void pre_build_from_scratch_lists_topics_once_and_retains_all_backlogs_until_last_use() throws Exception {
        // 10 distinct backlogs built upfront, then each drained cleanly and deleted after last use.
        StringBuilder scenarios = new StringBuilder("scenarios:\n");
        for (int i = 1; i <= 10; i++) {
            scenarios.append("  - name: s").append(i).append("\n")
                    .append("    partitionsPerTopic: [").append(i).append("]\n");
        }
        DrainBacklogWorkload wl = parseWorkload("""
                  backlogMessages: 2000
                  sampleRateMillis: 10
                  reuseBacklog: true
                  preBuildBacklogs: true
                  preBuildBacklogCooldownSeconds: 0
                """, scenarios.toString());

        List<String> events = new ArrayList<>();
        FakeRawAdmin admin = new FakeRawAdmin(events);
        AtomicInteger preBuildListCalls = new AtomicInteger(-1);

        FakeWorker worker = new FakeWorker(admin, events, 2000);
        TestDrainBacklogEngine engine = newEngine(wl, admin, worker, events, new AtomicBoolean(false));
        // Snapshot right as test point 0 starts (connect #11, after all 10 pre-build entries).
        engine.onOpenCluster = connectCount -> {
            if (connectCount == 11) {
                preBuildListCalls.set(admin.listTopicNamesCalls.get());
            }
        };

        DrainBacklogResult result = engine.run();

        assertEquals(10, result.scenarioResults.size());
        assertEquals(10, events.stream().filter(e -> e.startsWith("build:")).count());
        assertEquals(10, events.stream().filter(e -> e.startsWith("drain:")).count());
        // Only the initial leftover cleanup before the first build lists topics during pre-build.
        assertEquals("pre-build from scratch should list topics once (initial cleanup), not per backlog",
                1, preBuildListCalls.get());
        assertTrue("all temporary backlog topics must be deleted after last use", admin.listTopicNames().isEmpty());
    }

    @Test
    public void pre_build_rebuilds_unusable_kept_topic_while_keeping_cached_topic_list_accurate() throws Exception {
        DrainBacklogWorkload wl = parseWorkload("""
                  backlogMessages: 2000
                  sampleRateMillis: 10
                  reuseTopic: true
                  preBuildBacklogs: true
                  preBuildBacklogCooldownSeconds: 15
                """, """
                scenarios:
                  - name: s1
                    partitionsPerTopic: [2]
                  - name: s2
                    partitionsPerTopic: [4]
                  - name: s3
                    partitionsPerTopic: [6]
                """);

        List<TestPoint> pts = ScenarioExpander.expand(wl.baseWorkload, wl.scenarios, null, wl.drainBacklogConfig);
        List<String> events = new ArrayList<>();
        FakeRawAdmin admin = new FakeRawAdmin(events);
        // s1 complete, s2 unusable (only 100 records instead of 2000), s3 absent.
        String kept1 = seedKeptTopic(admin, pts.get(0), 2000);
        String kept2 = seedKeptTopic(admin, pts.get(1), 100);
        String kept3 = TopicReuse.topicNames(pts.get(2), KafkaCluster.PERSISTENT_TOPIC_PREFIX,
                BacklogReuse.identity(pts.get(2))).get(0);

        AtomicInteger preBuildListCalls = new AtomicInteger(-1);

        FakeWorker worker = new FakeWorker(admin, events, 2000);
        TestDrainBacklogEngine engine = newEngine(wl, admin, worker, events, new AtomicBoolean(false));
        // Snapshot right as test point 0 starts (connect #4, after all 3 pre-build entries).
        engine.onOpenCluster = connectCount -> {
            if (connectCount == 4) {
                preBuildListCalls.set(admin.listTopicNamesCalls.get());
            }
        };
        DrainBacklogResult result = engine.run();

        assertEquals(List.of("build:" + kept2, "build:" + kept3),
                events.stream().filter(e -> e.startsWith("build:")).toList());
        assertTrue("unusable kept topic must be deleted before rebuild: " + events,
                events.contains("deleteTopics:[" + kept2 + "]"));
        // 1 upfront topic snapshot + 1 initial cleanup before the first build (2 total).
        assertEquals("expected exactly 2 listTopicNames calls during pre-build (snapshot + initial cleanup)",
                2, preBuildListCalls.get());
        assertEquals(Boolean.TRUE, result.scenarioResults.get(0).tests.get(0).drain.reusedTopic);
        assertNull(result.scenarioResults.get(1).tests.get(0).drain.reusedTopic);
        assertNull(result.scenarioResults.get(2).tests.get(0).drain.reusedTopic);
        assertEquals(Set.of(kept1, kept2, kept3), admin.listTopicNames());
    }

    // ─── Test helpers ──────────────────────────────────────────────────

    private static String seedKeptTopic(FakeRawAdmin admin, TestPoint point, long records) {
        String id = BacklogReuse.identity(point);
        String topic = TopicReuse.topicNames(point, KafkaCluster.PERSISTENT_TOPIC_PREFIX, id).get(0);
        admin.seedTopic(topic, point.partitionsPerTopic(), records);
        return topic;
    }

    private static int indexOfOccurrence(List<String> list, String value, int occurrence) {
        int seen = 0;
        for (int i = 0; i < list.size(); i++) {
            if (value.equals(list.get(i)) && ++seen == occurrence) {
                return i;
            }
        }
        return -1;
    }

    private static TestDrainBacklogEngine newEngine(DrainBacklogWorkload wl, FakeRawAdmin admin,
                                                    FakeWorker worker, List<String> events,
                                                    AtomicBoolean stopRequested) {
        AtomicInteger suffix = new AtomicInteger();
        TopologyPlanner planner = new TopologyPlanner(
                List.of("http://worker-0:8080"),
                TopologyPlanner.WorkerMode.MIXED,
                new TopologyPlanner.RatioSplit(1, 1),
                () -> "r" + suffix.incrementAndGet());
        return new TestDrainBacklogEngine(wl, worker, planner, stopRequested, admin, events);
    }

    /**
     * Subclass of {@link DrainBacklogEngine} wired to an in-memory cluster and
     * zero-delay sleeps so full multi-scenario runs execute in milliseconds.
     */
    private static final class TestDrainBacklogEngine extends DrainBacklogEngine {
        private final FakeRawAdmin admin;
        private final List<String> events;
        private final AtomicInteger openClusterCalls = new AtomicInteger();
        java.util.function.IntConsumer onOpenCluster;

        TestDrainBacklogEngine(DrainBacklogWorkload workload, Worker worker, TopologyPlanner planner,
                               AtomicBoolean stopRequested, FakeRawAdmin admin, List<String> events) {
            super(workload, worker, planner, null, stopRequested);
            this.admin = admin;
            this.events = events;
        }

        @Override
        protected void openCluster(KafkaConfig config) {
            int count = openClusterCalls.incrementAndGet();
            if (onOpenCluster != null) {
                onOpenCluster.accept(count);
            }
            this.cluster = new KafkaCluster(admin, config, null);
        }

        @Override
        protected void sleep(long millis) {
            throwOnStopRequested(stopRequested);
        }

        @Override
        protected void sleepPreBuildCooldown(long millis) {
            events.add("preBuildCooldown:" + millis);
            throwOnStopRequested(stopRequested);
        }
    }

    /** In-memory {@link RawAdmin} tracking topic creation, deletion, and partition offsets. */
    private static final class FakeRawAdmin implements RawAdmin {
        private List<String> events;
        private final Map<String, Integer> topics = new LinkedHashMap<>();
        private final Map<TopicPartition, Long> startOffsets = new LinkedHashMap<>();
        private final Map<TopicPartition, Long> endOffsets = new LinkedHashMap<>();
        final AtomicInteger listTopicNamesCalls = new AtomicInteger();

        FakeRawAdmin(List<String> events) {
            this.events = events;
        }

        void setEvents(List<String> events) {
            this.events = events;
        }

        void seedTopic(String name, int partitions, long totalRecords) {
            topics.put(name, partitions);
            long base = totalRecords / partitions;
            long rem = totalRecords % partitions;
            for (int p = 0; p < partitions; p++) {
                TopicPartition tp = new TopicPartition(name, p);
                startOffsets.put(tp, 0L);
                endOffsets.put(tp, base + (p < rem ? 1 : 0));
            }
        }

        void appendRecords(String topic, long totalRecords) {
            int partitions = topics.get(topic);
            long base = totalRecords / partitions;
            long rem = totalRecords % partitions;
            for (int p = 0; p < partitions; p++) {
                TopicPartition tp = new TopicPartition(topic, p);
                endOffsets.merge(tp, base + (p < rem ? 1 : 0), Long::sum);
            }
        }

        long totalRecords(Collection<String> topicNames) {
            long sum = 0;
            for (var e : endOffsets.entrySet()) {
                if (topicNames.contains(e.getKey().topic())) {
                    sum += e.getValue() - startOffsets.getOrDefault(e.getKey(), 0L);
                }
            }
            return sum;
        }

        @Override
        public Set<String> listTopicNames() {
            listTopicNamesCalls.incrementAndGet();
            return new LinkedHashSet<>(topics.keySet());
        }

        @Override
        public void createTopic(NewTopic topic) {
            topics.put(topic.name(), topic.numPartitions());
            for (int p = 0; p < topic.numPartitions(); p++) {
                TopicPartition tp = new TopicPartition(topic.name(), p);
                startOffsets.put(tp, 0L);
                endOffsets.put(tp, 0L);
            }
            events.add("createTopic:" + topic.name());
        }

        @Override
        public void deleteTopics(Set<String> topicNames) {
            for (String name : topicNames) {
                topics.remove(name);
                startOffsets.keySet().removeIf(tp -> tp.topic().equals(name));
                endOffsets.keySet().removeIf(tp -> tp.topic().equals(name));
            }
            events.add("deleteTopics:" + new TreeSet<>(topicNames));
        }

        @Override
        public Map<TopicPartition, PartitionState> describePartitions(Set<String> topicNames) {
            Map<TopicPartition, PartitionState> result = new LinkedHashMap<>();
            for (String name : topicNames) {
                Integer count = topics.get(name);
                if (count != null) {
                    for (int p = 0; p < count; p++) {
                        result.put(new TopicPartition(name, p), new PartitionState(0, List.of(0), List.of(0)));
                    }
                }
            }
            return result;
        }

        @Override
        public Map<TopicPartition, Long> startOffsets(Set<TopicPartition> partitions) {
            Map<TopicPartition, Long> out = new LinkedHashMap<>();
            for (TopicPartition tp : partitions) {
                out.put(tp, startOffsets.getOrDefault(tp, 0L));
            }
            return out;
        }

        @Override
        public Map<TopicPartition, Long> endOffsets(Set<TopicPartition> partitions) {
            Map<TopicPartition, Long> out = new LinkedHashMap<>();
            for (TopicPartition tp : partitions) {
                out.put(tp, endOffsets.getOrDefault(tp, 0L));
            }
            return out;
        }

        @Override public Map<TopicPartition, OffsetAndMetadata> committedOffsets(String groupId) { return Map.of(); }
        @Override public void electPreferredLeaders(Set<TopicPartition> partitions) {}
        @Override public Set<String> listGroupIds(GroupKind kind) { return Set.of(); }
        @Override public void deleteConsumerGroups(Collection<String> groupIds) {}
        @Override public Map<TopicPartition, Long> shareGroupLag(String groupId) { return Map.of(); }
        @Override public Map<TopicPartition, ShareGroupOffsetInfo> shareGroupOffsets(String groupId) { return Map.of(); }
        @Override public ShareGroupInfo describeShareGroup(String groupId) { return null; }
        @Override public void alterShareGroupOffsets(String groupId, Map<TopicPartition, Long> offsets) {}
        @Override public void deleteShareGroups(Collection<String> groupIds) {}
        @Override public void close() {}
    }

    /** In-memory {@link Worker} that completes builds into {@link FakeRawAdmin} and drains them immediately. */
    private static final class FakeWorker implements Worker {
        private final FakeRawAdmin admin;
        private final List<String> events;
        private final long recordsPerBuild;
        private final List<String> producerTopics = new ArrayList<>();
        private boolean producersRunning;
        private boolean consumersRunning;
        private long messagesSent;
        private long messagesReceived;
        private long pendingReceiveRecords;
        private int consumerCounterPolls;

        FakeWorker(FakeRawAdmin admin, List<String> events, long recordsPerBuild) {
            this.admin = admin;
            this.events = events;
            this.recordsPerBuild = recordsPerBuild;
        }

        @Override
        public void createProducers(List<VirtualProducer> producers) {
            producerTopics.clear();
            Set<String> seen = new LinkedHashSet<>();
            for (VirtualProducer vp : producers) {
                seen.add(vp.topic());
            }
            producerTopics.addAll(seen);
            producersRunning = !producerTopics.isEmpty();
            messagesSent = 0;
        }

        @Override
        public void startLoad(ProducerWorkAssignment assignment) {
            long perTopic = recordsPerBuild / Math.max(1, producerTopics.size());
            for (String topic : producerTopics) {
                admin.appendRecords(topic, perTopic);
            }
            messagesSent = recordsPerBuild;
            events.add("build:" + String.join(",", producerTopics));
        }

        @Override
        public void createConsumers(ConsumerSet consumerSet) {
            Set<String> topics = new LinkedHashSet<>();
            Set<String> groups = new LinkedHashSet<>();
            for (VirtualConsumer vc : consumerSet.consumers()) {
                topics.add(vc.topic());
                groups.add(vc.consumerGroup());
            }
            consumersRunning = !topics.isEmpty();
            // Deliver records after awaitFirstReceive captures the baseline (0) so
            // messagesReceived advances past baselineRecv on the next poll.
            long recordsInTopics = admin.totalRecords(topics);
            pendingReceiveRecords = recordsInTopics * Math.max(1, groups.size() / Math.max(1, topics.size()));
            messagesReceived = 0;
            consumerCounterPolls = 0;
            events.add("drain:" + String.join(",", topics));
        }

        @Override
        public ClientHealth getHealth() {
            var prodCounts = producersRunning
                    ? new ClientHealth.ClientCounts(1, 1, 0, 0, 0) : ClientHealth.ClientCounts.empty();
            var consCounts = consumersRunning
                    ? new ClientHealth.ClientCounts(1, 1, 0, 0, 0) : ClientHealth.ClientCounts.empty();
            return new ClientHealth(prodCounts, consCounts, List.of(),
                    ClientHealth.DEFAULT_FAILED_CLIENT_LIMIT, 0);
        }

        @Override
        public CountersStats getCountersStats() {
            if (consumersRunning && consumerCounterPolls++ > 0) {
                messagesReceived = pendingReceiveRecords;
            }
            return new CountersStats(messagesSent, messagesReceived);
        }

        @Override
        public PeriodStats getPeriodStats() {
            PeriodStats stats = new PeriodStats();
            stats.messagesSent = messagesSent;
            stats.messagesReceived = messagesReceived;
            return stats;
        }

        @Override
        public void stopAll() {
            producersRunning = false;
            consumersRunning = false;
            messagesSent = 0;
            messagesReceived = 0;
            pendingReceiveRecords = 0;
            consumerCounterPolls = 0;
            producerTopics.clear();
        }

        @Override public boolean isStopComplete() { return true; }
        @Override public void awaitStopComplete(Duration timeout) {}
        @Override public void setKafkaConfig(File f) {}
        @Override public void setKafkaConfig(KafkaConfig c) {}
        @Override public void probeProducers() {}
        @Override public void adjustPublishRate(double r) {}
        @Override public void pauseProducers() {}
        @Override public void flushProducers() {}
        @Override public void resumeProducers() {}
        @Override public long getProbesReceived() { return 0; }
        @Override public void resetStats() {}
        @Override public void close() {}
    }
}
