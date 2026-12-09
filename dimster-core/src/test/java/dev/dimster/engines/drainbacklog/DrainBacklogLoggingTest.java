package dev.dimster.engines.drainbacklog;

import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.dataformat.yaml.YAMLFactory;
import dev.dimster.hooks.HookConfig;
import dev.dimster.hooks.HookExecutor;
import dev.dimster.hooks.HookPoint;
import dev.dimster.hooks.Hooks;
import dev.dimster.kafka.KafkaCluster;
import dev.dimster.kafka.KafkaConfig;
import dev.dimster.spi.kafka.GroupKind;
import dev.dimster.spi.kafka.PartitionState;
import dev.dimster.spi.kafka.RawAdmin;
import dev.dimster.spi.kafka.ShareGroupInfo;
import dev.dimster.spi.kafka.ShareGroupOffsetInfo;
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
import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.core.LogEvent;
import org.apache.logging.log4j.core.LoggerContext;
import org.apache.logging.log4j.core.appender.AbstractAppender;
import org.apache.logging.log4j.core.config.LoggerConfig;
import org.junit.Test;

import java.io.File;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.junit.Assert.*;

/**
 * Verifies the end-to-end coordinator lifecycle log structure emitted by
 * {@link DrainBacklogEngine}, {@link dev.dimster.BaseEngine}, {@link Hooks},
 * and {@link KafkaCluster}.
 */
public class DrainBacklogLoggingTest {

    private static final ObjectMapper YAML = new ObjectMapper(new YAMLFactory())
            .configure(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES, true)
            .enable(DeserializationFeature.ACCEPT_SINGLE_VALUE_AS_ARRAY);

    @Test
    public void emitsPairedEnvelopesTeardownInsideFullConfigOncePerWorkloadLegendAndCooldownBetween() throws Exception {
        String yaml = """
                name: Logging structure test
                baseWorkload:
                  topics: 1
                  partitionsPerTopic: 2
                  messageSize: 100
                  producersPerTopic: 1
                  producerRate: 1000
                  consumerGroupsPerTopic: 1
                  consumersPerGroup: 1
                  kafkaConfig:
                    replicationFactor: 1
                    commonConfig:
                      bootstrap.servers: localhost:9092
                    classicConsumerConfig:
                      auto.offset.reset: earliest
                engineConfig:
                  cooldownMinutes: 1
                  hooks:
                    beforeDrain:
                      - script: evict.sh
                drainBacklogConfig:
                  backlogMessages: 1000
                  buildRate: 1000
                  backlogProducerRate: 0
                  sampleRateMillis: 1
                  reuseBacklog: true
                  preBuildBacklogs: true
                  preBuildBacklogCooldownSeconds: 30
                scenarios:
                  - name: proj
                    label: [No projection, 1 narrow]
                    consumersPerGroup: [1, 2]
                """;

        DrainBacklogWorkload workload = YAML.readValue(yaml, DrainBacklogWorkload.class);
        FakeAdmin admin = new FakeAdmin();
        FakeWorker worker = new FakeWorker(admin);
        TopologyPlanner planner = new TopologyPlanner(List.of("w1"), TopologyPlanner.WorkerMode.MIXED,
                new TopologyPlanner.RatioSplit(1, 1));
        AtomicBoolean stop = new AtomicBoolean(false);

        HookExecutor fakeHookExec = new HookExecutor() {
            @Override public boolean hasScript(String script) { return "evict.sh".equals(script); }
            @Override public Outcome execute(HookConfig hook, Map<String, String> env, AtomicBoolean s) {
                return new Outcome(0, false, List.of("evicted"));
            }
        };
        Hooks hooks = new Hooks(workload.engineConfig.hooks, fakeHookExec, "drain-backlog",
                workload.name, stop, List.of());

        List<String> infoMessages = captureInfoLogs(() -> {
            try (var engine = new TestEngine(workload, worker, planner, stop, admin)) {
                engine.setHooks(hooks);
                engine.run();
            } catch (Exception e) {
                throw new RuntimeException(e);
            }
        });

        int preStart = indexOfContaining(infoMessages, "PRE-BUILD START:");
        int preEnd = indexOfContaining(infoMessages, "PRE-BUILD END:");
        int tp1Start = indexOfContaining(infoMessages, "TEST POINT 1/2 START: No projection");
        int tp1Teardown = indexOfContainingAfter(infoMessages, "  ── Teardown ──", tp1Start);
        int tp1TeardownDone = indexOfContainingAfter(infoMessages, "    Teardown complete", tp1Teardown);
        int tp1End = indexOfContaining(infoMessages, "TEST POINT 1/2 END: No projection");
        int cooldown = indexOfContainingAfter(infoMessages, "── Cooldown: waiting 1m before test point 2/2", tp1End);
        int tp2Start = indexOfContaining(infoMessages, "TEST POINT 2/2 START: 1 narrow");
        int tp2Teardown = indexOfContainingAfter(infoMessages, "  ── Teardown ──", tp2Start);
        int tp2End = indexOfContaining(infoMessages, "TEST POINT 2/2 END: 1 narrow");

        // Strict ordering: pre-build -> TP1 (with teardown inside) -> cooldown -> TP2 (with teardown inside)
        assertTrue("PRE-BUILD START < END", preStart >= 0 && preStart < preEnd);
        assertTrue("PRE-BUILD END < TP1 START", preEnd < tp1Start);
        assertTrue("TP1 teardown sits inside TP1 START..END", tp1Start < tp1Teardown && tp1Teardown < tp1TeardownDone && tp1TeardownDone < tp1End);
        assertTrue("Cooldown sits between TP1 END and TP2 START", tp1End < cooldown && cooldown < tp2Start);
        assertTrue("TP2 teardown sits inside TP2 START..END", tp2Start < tp2Teardown && tp2Teardown < tp2End);

        // No cooldown logged after the final test point
        assertEquals(-1, indexOfContainingAfter(infoMessages, "Cooldown:", tp2End));

        // Full config logged on both test points
        long configHeaders = infoMessages.stream().filter(m -> m.contains("  ── Config ──")).count();
        assertEquals(2, configHeaders);
        long workloadLines = infoMessages.stream().filter(m -> m.contains("Workload: topics=1")).count();
        assertEquals(2, workloadLines);

        // Drain legend printed exactly once per workload
        long legendLines = infoMessages.stream().filter(m -> m.contains("'expect recv' =")).count();
        assertEquals(1, legendLines);

        // Hooks framed cleanly before Pre-drain and Drain
        int tp1Hooks = indexOfContainingAfter(infoMessages, "  ── Hooks (beforeDrain) ──", tp1Start);
        int tp1PreDrain = indexOfContainingAfter(infoMessages, "  ── Pre-drain ──", tp1Start);
        int tp1Drain = indexOfContainingAfter(infoMessages, "  ── Drain (producers paused) ──", tp1Start);
        assertTrue("Hooks -> Pre-drain -> Drain ordering", tp1Hooks > tp1Start && tp1Hooks < tp1PreDrain && tp1PreDrain < tp1Drain && tp1Drain < tp1Teardown);

        // Eliminated noisy no-op messages
        assertTrue("No 'No test topics to delete' noise at INFO",
                infoMessages.stream().noneMatch(m -> m.contains("No test topics to delete")));
        assertTrue("No 'No cooldown configured' noise at INFO",
                infoMessages.stream().noneMatch(m -> m.contains("No cooldown configured")));
    }

    private static int indexOfContaining(List<String> lines, String needle) {
        return indexOfContainingAfter(lines, needle, -1);
    }

    private static int indexOfContainingAfter(List<String> lines, String needle, int afterIndex) {
        for (int i = afterIndex + 1; i < lines.size(); i++) {
            if (lines.get(i).contains(needle)) return i;
        }
        return -1;
    }

    private static List<String> captureInfoLogs(Runnable action) {
        LoggerContext ctx = (LoggerContext) LogManager.getContext(false);
        LoggerConfig rootConfig = ctx.getConfiguration().getRootLogger();
        List<String> captured = new CopyOnWriteArrayList<>();
        AbstractAppender appender = new AbstractAppender("test-capture-" + UUID.randomUUID(), null, null, true, null) {
            @Override
            public void append(LogEvent event) {
                if (event.getLevel().isMoreSpecificThan(Level.INFO)) {
                    captured.add(event.getMessage().getFormattedMessage());
                }
            }
        };
        appender.start();
        rootConfig.addAppender(appender, Level.INFO, null);
        ctx.updateLoggers();
        try {
            action.run();
        } finally {
            rootConfig.removeAppender(appender.getName());
            appender.stop();
            ctx.updateLoggers();
        }
        return captured;
    }

    private static final class TestEngine extends DrainBacklogEngine {
        private final FakeAdmin admin;

        TestEngine(DrainBacklogWorkload workload, Worker worker, TopologyPlanner planner,
                   AtomicBoolean stopRequested, FakeAdmin admin) {
            super(workload, worker, planner, null, stopRequested);
            this.admin = admin;
        }

        @Override
        protected void openCluster(KafkaConfig config) {
            this.cluster = new KafkaCluster(admin, config, null);
        }

        @Override
        protected void sleep(long millis) {
            throwOnStopRequested(stopRequested);
        }

        @Override
        protected void sleepPreBuildCooldown(long millis) {
            throwOnStopRequested(stopRequested);
        }
    }

    private static final class FakeAdmin implements RawAdmin {
        private final Map<String, Integer> topics = new LinkedHashMap<>();
        private final Map<TopicPartition, Long> endOffsets = new LinkedHashMap<>();
        private final Set<String> groups = new LinkedHashSet<>();

        void recordBuild(long records) {
            for (var e : topics.entrySet()) {
                int parts = e.getValue();
                long base = records / parts;
                long rem = records % parts;
                for (int p = 0; p < parts; p++) {
                    endOffsets.put(new TopicPartition(e.getKey(), p), base + (p < rem ? 1 : 0));
                }
            }
        }

        @Override public Set<String> listTopicNames() { return new LinkedHashSet<>(topics.keySet()); }
        @Override public void createTopic(NewTopic topic) {
            topics.put(topic.name(), topic.numPartitions());
            for (int p = 0; p < topic.numPartitions(); p++) {
                endOffsets.put(new TopicPartition(topic.name(), p), 0L);
            }
        }
        @Override public void deleteTopics(Set<String> names) {
            for (String n : names) {
                topics.remove(n);
                endOffsets.keySet().removeIf(tp -> tp.topic().equals(n));
            }
        }
        @Override public Set<String> listGroupIds(GroupKind kind) {
            return kind == GroupKind.CLASSIC_OR_CONSUMER ? new LinkedHashSet<>(groups) : Set.of();
        }
        @Override public void deleteConsumerGroups(Collection<String> ids) { groups.removeAll(ids); }
        @Override public void deleteShareGroups(Collection<String> ids) {}
        @Override public void alterShareGroupOffsets(String groupId, Map<TopicPartition, Long> offsets) {}
        @Override public Map<TopicPartition, OffsetAndMetadata> committedOffsets(String groupId) { return Map.of(); }
        @Override public Map<TopicPartition, Long> startOffsets(Set<TopicPartition> partitions) {
            Map<TopicPartition, Long> out = new LinkedHashMap<>();
            for (TopicPartition tp : partitions) out.put(tp, 0L);
            return out;
        }
        @Override public Map<TopicPartition, Long> endOffsets(Set<TopicPartition> partitions) {
            Map<TopicPartition, Long> out = new LinkedHashMap<>();
            for (TopicPartition tp : partitions) out.put(tp, endOffsets.getOrDefault(tp, 0L));
            return out;
        }
        @Override public Map<TopicPartition, Long> shareGroupLag(String groupId) { return Map.of(); }
        @Override public Map<TopicPartition, PartitionState> describePartitions(Set<String> topicNames) {
            Map<TopicPartition, PartitionState> out = new LinkedHashMap<>();
            for (String t : topicNames) {
                int parts = topics.getOrDefault(t, 0);
                for (int p = 0; p < parts; p++) {
                    out.put(new TopicPartition(t, p), new PartitionState(0, List.of(0), List.of(0)));
                }
            }
            return out;
        }
        @Override public void electPreferredLeaders(Set<TopicPartition> partitions) {}
        @Override public ShareGroupInfo describeShareGroup(String groupId) { return null; }
        @Override public Map<TopicPartition, ShareGroupOffsetInfo> shareGroupOffsets(String groupId) { return Map.of(); }
        @Override public void close() {}
    }

    private static final class FakeWorker implements Worker {
        private final FakeAdmin admin;
        private int producerCount;
        private int consumerCount;
        private long sent;
        private long received;
        private long targetBacklog = 1000;

        private boolean consumersCreated;
        private boolean baselineQueried;

        FakeWorker(FakeAdmin admin) {
            this.admin = admin;
        }

        @Override public void setKafkaConfig(File f) {}
        @Override public void setKafkaConfig(KafkaConfig c) {}
        @Override public void createProducers(List<VirtualProducer> producers) { this.producerCount = producers.size(); }
        @Override public void createConsumers(ConsumerSet consumers) {
            this.consumerCount = consumers.consumers().size();
            for (VirtualConsumer vc : consumers.consumers()) {
                admin.groups.add(vc.consumerGroup());
            }
            this.consumersCreated = true;
            this.baselineQueried = false;
            this.received = 0;
        }
        @Override public void probeProducers() {}
        @Override public void startLoad(ProducerWorkAssignment a) {
            this.sent = targetBacklog;
            admin.recordBuild(targetBacklog);
        }
        @Override public void adjustPublishRate(double r) {}
        @Override public void pauseProducers() {}
        @Override public void resumeProducers() {}
        @Override public CountersStats getCountersStats() {
            if (consumersCreated) {
                if (!baselineQueried) {
                    baselineQueried = true;
                } else {
                    received = targetBacklog;
                }
            }
            return new CountersStats(sent, received);
        }
        @Override public long getProbesReceived() { return 0; }
        @Override public PeriodStats getPeriodStats() {
            var ps = new PeriodStats();
            ps.messagesSent = sent;
            ps.messagesReceived = received;
            return ps;
        }
        @Override public void resetStats() {}
        @Override public void stopAll() {
            producerCount = 0;
            consumerCount = 0;
            consumersCreated = false;
            baselineQueried = false;
            sent = 0;
            received = 0;
        }
        @Override public boolean isStopComplete() { return true; }
        @Override public void awaitStopComplete(Duration timeout) {}
        @Override public ClientHealth getHealth() {
            return new ClientHealth(
                    new ClientHealth.ClientCounts(producerCount, producerCount, 0, 0, 0),
                    new ClientHealth.ClientCounts(consumerCount, consumerCount, 0, 0, 0),
                    List.of(), ClientHealth.DEFAULT_FAILED_CLIENT_LIMIT, 0);
        }
        @Override public void close() {}
    }
}
