package dev.dimster.engines.drainbacklog;

import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.dataformat.yaml.YAMLFactory;
import dev.dimster.ScenarioExpander;
import dev.dimster.ScenarioExpander.TestPoint;
import dev.dimster.TestResult;
import dev.dimster.kafka.KafkaConfig;
import dev.dimster.worker.Worker;
import dev.dimster.worker.commands.ClientHealth;
import dev.dimster.worker.commands.CountersStats;
import dev.dimster.worker.commands.PeriodStats;
import dev.dimster.worker.commands.ProducerWorkAssignment;
import dev.dimster.worker.topology.ConsumerSet;
import dev.dimster.worker.topology.TopologyPlanner;
import dev.dimster.worker.topology.VirtualProducer;
import org.junit.Test;

import java.io.File;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.Assert.*;

/**
 * Verifies {@code drainBacklogConfig.backlogMessages}: YAML expansion,
 * precedence against {@code backlogSizeGB}, validation, {@link TopicReuse#minRecords},
 * {@link BacklogReuse#identity}, and {@link DrainBacklogEngine#awaitBacklogBuilt}.
 */
public class BacklogMessagesTest {

    private static final ObjectMapper YAML = new ObjectMapper(new YAMLFactory())
            .configure(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES, true)
            .enable(DeserializationFeature.ACCEPT_SINGLE_VALUE_AS_ARRAY);

    private static List<TestPoint> points(String drainConfig, String baseExtra, String scenarios) throws Exception {
        DrainBacklogWorkload wl = YAML.readValue("""
                name: w
                drainBacklogConfig:
                %s
                baseWorkload:
                  topics: 1
                  partitionsPerTopic: 1
                %s
                %s
                """.formatted(drainConfig, baseExtra, scenarios), DrainBacklogWorkload.class);
        return ScenarioExpander.expand(wl.baseWorkload, wl.scenarios, null, wl.drainBacklogConfig);
    }

    // ─── Expansion, overrides, validation ──────────────────────────────

    @Test
    public void defaults_to_zero_and_uses_backlogSizeGB() throws Exception {
        TestPoint p = points("  backlogSizeGB: 2.5", "", "").getFirst();
        assertEquals(0L, p.drainBacklogConfig().backlogMessages);
        assertEquals(2.5, p.drainBacklogConfig().backlogSizeGB, 1e-9);
        assertTrue(p.toLogString().contains("backlogSizeGB=2.5"));
        assertFalse(p.toLogString().contains("backlogMessages="));
    }

    @Test
    public void supports_large_long_values_and_describes_backlogMessages() throws Exception {
        TestPoint p = points("  backlogMessages: 5000000000", "", "").getFirst();
        assertEquals(5_000_000_000L, p.drainBacklogConfig().backlogMessages);
        assertTrue(p.toLogString().contains("backlogMessages=5000000000"));
        assertFalse(p.toLogString().contains("backlogSizeGB="));
    }

    @Test
    public void scenarios_can_sweep_and_override_between_messages_and_gb() throws Exception {
        List<TestPoint> pts = points("  backlogMessages: 100000", "", """
                scenarios:
                  - name: inherits
                  - name: sweep-msgs
                    drainBacklogConfig:
                      backlogMessages: [200000, 500000]
                  - name: switch-to-gb
                    drainBacklogConfig:
                      backlogSizeGB: 20
                  - name: explicit-zero-falls-back
                    drainBacklogConfig:
                      backlogMessages: [0, 300000]
                """);
        assertEquals(6, pts.size());
        assertEquals(100_000L, pts.get(0).drainBacklogConfig().backlogMessages);
        assertEquals(200_000L, pts.get(1).drainBacklogConfig().backlogMessages);
        assertEquals(500_000L, pts.get(2).drainBacklogConfig().backlogMessages);
        // Scenario sets backlogSizeGB without backlogMessages: resets backlogMessages to 0.
        assertEquals(0L, pts.get(3).drainBacklogConfig().backlogMessages);
        assertEquals(20.0, pts.get(3).drainBacklogConfig().backlogSizeGB, 1e-9);
        // Explicit 0 falls back to workload-level backlogSizeGB; positive keeps message target.
        assertEquals(0L, pts.get(4).drainBacklogConfig().backlogMessages);
        assertEquals(300_000L, pts.get(5).drainBacklogConfig().backlogMessages);
    }

    @Test
    public void scenario_backlogMessages_overrides_workload_backlogSizeGB() throws Exception {
        List<TestPoint> pts = points("  backlogSizeGB: 50", "", """
                scenarios:
                  - name: by-gb
                  - name: by-msgs
                    drainBacklogConfig:
                      backlogMessages: 85000000
                """);
        assertEquals(0L, pts.get(0).drainBacklogConfig().backlogMessages);
        assertEquals(50.0, pts.get(0).drainBacklogConfig().backlogSizeGB, 1e-9);
        assertEquals(85_000_000L, pts.get(1).drainBacklogConfig().backlogMessages);
    }

    @Test
    public void rejects_negative_values_and_mismatched_sweep_lengths() {
        var negMsgs = assertThrows(IllegalArgumentException.class,
                () -> points("  backlogMessages: -1", "", ""));
        assertTrue(negMsgs.getMessage(), negMsgs.getMessage().contains("backlogMessages cannot be negative"));

        var negGb = assertThrows(IllegalArgumentException.class,
                () -> points("  backlogSizeGB: -0.5", "", ""));
        assertTrue(negGb.getMessage(), negGb.getMessage().contains("backlogSizeGB cannot be negative"));

        var mismatch = assertThrows(IllegalArgumentException.class,
                () -> points("  backlogSizeGB: 1", "", """
                        scenarios:
                          - name: bad
                            drainBacklogConfig:
                              backlogMessages: [100, 200]
                              buildRate: [1000, 2000, 3000]
                        """));
        assertTrue(mismatch.getMessage(), mismatch.getMessage().contains("backlogMessages"));
    }

    // ─── Reuse sizing and identity ─────────────────────────────────────

    @Test
    public void min_records_uses_backlogMessages_and_divides_by_consumer_groups() throws Exception {
        TestPoint oneGroup = points("  backlogSizeGB: 999\n  backlogMessages: 100000",
                "  messageSize: 500\n  consumerGroupsPerTopic: 1", "").getFirst();
        assertEquals(100_000L, TopicReuse.minRecords(oneGroup));

        TestPoint twoGroups = points("  backlogSizeGB: 999\n  backlogMessages: 100000",
                "  messageSize: 500\n  consumerGroupsPerTopic: 2", "").getFirst();
        assertEquals(50_000L, TopicReuse.minRecords(twoGroups));

        // Rounds up when consumer groups do not evenly divide backlogMessages.
        TestPoint odd = points("  backlogMessages: 100001",
                "  messageSize: 500\n  consumerGroupsPerTopic: 2", "").getFirst();
        assertEquals(50_001L, TopicReuse.minRecords(odd));
    }

    @Test
    public void identity_keys_only_on_the_active_target() throws Exception {
        TestPoint msgsDefaultGb = points("  backlogMessages: 500000", "", "").getFirst();
        TestPoint msgsOtherGb = points("  backlogSizeGB: 50\n  backlogMessages: 500000", "", "").getFirst();
        TestPoint differentMsgs = points("  backlogMessages: 600000", "", "").getFirst();
        TestPoint byGb = points("  backlogSizeGB: 50", "", "").getFirst();

        // Unused backlogSizeGB does not split identity when backlogMessages is active.
        assertEquals(BacklogReuse.identity(msgsDefaultGb), BacklogReuse.identity(msgsOtherGb));
        assertNotEquals(BacklogReuse.identity(msgsDefaultGb), BacklogReuse.identity(differentMsgs));
        assertNotEquals(BacklogReuse.identity(msgsOtherGb), BacklogReuse.identity(byGb));

        // Existing backlogSizeGB workloads omit backlogMessages so kept topic hashes don't change.
        assertFalse(BacklogReuse.identity(byGb).contains("backlogMessages"));
        assertFalse(BacklogReuse.identity(msgsOtherGb).contains("backlogSizeGB"));
    }

    // ─── Build loop stop condition ─────────────────────────────────────

    /** Fake worker returning a scripted sequence of cumulative sent counts. */
    private static final class SteppingWorker implements Worker {
        private final long[] cumulativeSent;
        private final AtomicInteger calls = new AtomicInteger();

        SteppingWorker(long... cumulativeSent) {
            this.cumulativeSent = cumulativeSent;
        }

        @Override
        public CountersStats getCountersStats() {
            int idx = Math.min(calls.getAndIncrement(), cumulativeSent.length - 1);
            return new CountersStats(cumulativeSent[idx], 0);
        }

        @Override
        public PeriodStats getPeriodStats() {
            PeriodStats s = new PeriodStats();
            s.messagesSent = 1000;
            return s;
        }

        int sampleCalls() {
            return calls.get();
        }

        @Override public void setKafkaConfig(File f) {}
        @Override public void setKafkaConfig(KafkaConfig c) {}
        @Override public void createProducers(List<VirtualProducer> p) {}
        @Override public void createConsumers(ConsumerSet c) {}
        @Override public void probeProducers() {}
        @Override public void startLoad(ProducerWorkAssignment a) {}
        @Override public void adjustPublishRate(double r) {}
        @Override public void pauseProducers() {}
        @Override public void resumeProducers() {}
        @Override public long getProbesReceived() { return 0; }
        @Override public void resetStats() {}
        @Override public void stopAll() {}
        @Override public boolean isStopComplete() { return true; }
        @Override public ClientHealth getHealth() { return ClientHealth.empty(); }
        @Override public void close() {}
    }

    private static DrainBacklogEngine newEngine(Worker worker) {
        DrainBacklogWorkload wl = new DrainBacklogWorkload();
        wl.name = "build-test";
        TopologyPlanner planner = new TopologyPlanner(List.of("http://worker-0:8080"),
                TopologyPlanner.WorkerMode.MIXED, new TopologyPlanner.RatioSplit(1, 1));
        return new DrainBacklogEngine(wl, worker, planner, null, new AtomicBoolean(false));
    }

    @Test
    public void build_stops_at_backlogMessages_ignoring_backlogSizeGB() throws Exception {
        // Huge backlogSizeGB (100 GB) would need 1B msgs at 100 B, but backlogMessages=250_000
        // with 2 consumer groups stops once sent reaches 125_000 (250_000 consumer-side msgs).
        TestPoint point = points("  backlogSizeGB: 100\n  backlogMessages: 250000\n  sampleRateMillis: 1",
                "  messageSize: 100\n  consumerGroupsPerTopic: 2", "").getFirst();
        SteppingWorker worker = new SteppingWorker(50_000, 124_999, 130_000, 999_999);
        var perf = new TestResult.PerformanceResults();
        var drainData = new DrainBacklogResult.DrainData();

        long built = newEngine(worker).awaitBacklogBuilt(point, point.drainBacklogConfig(), perf, drainData);

        assertEquals(260_000L, built);
        assertEquals(3, worker.sampleCalls());
        assertEquals(List.of(100_000L, 249_998L, 260_000L), drainData.backlogMessagesOverTime);
        assertEquals(List.of(10_000_000L, 24_999_800L, 26_000_000L), drainData.backlogBytesOverTime);
    }

    @Test
    public void build_falls_back_to_backlogSizeGB_when_backlogMessages_is_zero() throws Exception {
        // 0.001 GB = 1,000,000 bytes -> 10,000 messages at 100 B/msg.
        TestPoint point = points("  backlogSizeGB: 0.001\n  sampleRateMillis: 1",
                "  messageSize: 100\n  consumerGroupsPerTopic: 1", "").getFirst();
        SteppingWorker worker = new SteppingWorker(5_000, 9_999, 10_500, 99_999);
        var perf = new TestResult.PerformanceResults();
        var drainData = new DrainBacklogResult.DrainData();

        long built = newEngine(worker).awaitBacklogBuilt(point, point.drainBacklogConfig(), perf, drainData);

        assertEquals(10_500L, built);
        assertEquals(3, worker.sampleCalls());
        assertEquals(List.of(5_000L, 9_999L, 10_500L), drainData.backlogMessagesOverTime);
    }
}
