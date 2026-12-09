package dev.dimster.engines.drainbacklog;

import dev.dimster.kafka.KafkaConfig;
import dev.dimster.worker.Worker;
import dev.dimster.worker.commands.ClientHealth;
import dev.dimster.worker.commands.CountersStats;
import dev.dimster.worker.commands.PeriodStats;
import dev.dimster.worker.commands.ProducerWorkAssignment;
import dev.dimster.worker.topology.ConsumerSet;
import dev.dimster.worker.topology.TopologyPlanner;
import dev.dimster.worker.topology.VirtualProducer;
import org.apache.kafka.common.TopicPartition;
import org.junit.Test;

import java.io.File;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

/**
 * Verifies that {@link DrainBacklogEngine} flushes and stops build producers
 * and waits for broker-side end offsets to settle before recording a reusable
 * backlog, so buffered batches cannot land after the backlog is recorded.
 */
public class DrainBacklogRecordingTest {

    private static final TopicPartition P0 = new TopicPartition("dimst-no-delete-0000", 0);
    private static final TopicPartition P1 = new TopicPartition("dimst-no-delete-0000", 1);

    /** Records every lifecycle call in order and simulates buffered records landing on flush. */
    private static final class RecordingWorker implements Worker {
        final List<String> events = new ArrayList<>();
        long sentBeforeFlush = 1_000_000;
        long bufferedRecords = 50_000;
        private boolean flushed;
        private boolean stopped;

        @Override
        public void pauseProducers() {
            events.add("pauseProducers");
        }

        @Override
        public void flushProducers() {
            events.add("flushProducers");
            flushed = true;
        }

        @Override
        public CountersStats getCountersStats() {
            events.add("getCountersStats");
            return new CountersStats(flushed ? sentBeforeFlush + bufferedRecords : sentBeforeFlush, 0);
        }

        @Override
        public void stopAll() {
            events.add("stopAll");
            stopped = true;
        }

        @Override
        public boolean isStopComplete() {
            return stopped;
        }

        @Override
        public void awaitStopComplete(Duration timeout) {
            events.add("awaitStopComplete");
        }

        @Override public void setKafkaConfig(File f) {}
        @Override public void setKafkaConfig(KafkaConfig c) {}
        @Override public void createProducers(List<VirtualProducer> p) {}
        @Override public void createConsumers(ConsumerSet c) {}
        @Override public void probeProducers() {}
        @Override public void startLoad(ProducerWorkAssignment a) {}
        @Override public void adjustPublishRate(double r) {}
        @Override public void resumeProducers() {}
        @Override public long getProbesReceived() { return 0; }
        @Override public PeriodStats getPeriodStats() { return new PeriodStats(); }
        @Override public void resetStats() {}
        @Override public ClientHealth getHealth() { return ClientHealth.empty(); }
        @Override public void close() {}
    }

    private static DrainBacklogEngine newEngine(Worker worker) {
        DrainBacklogWorkload workload = new DrainBacklogWorkload();
        workload.name = "recording-test";
        TopologyPlanner planner = new TopologyPlanner(List.of("http://worker-0:8080"),
                TopologyPlanner.WorkerMode.MIXED, new TopologyPlanner.RatioSplit(1, 1));
        return new DrainBacklogEngine(workload, worker, planner, null, new AtomicBoolean(false));
    }

    @Test
    public void flushesAndClosesProducersAndWaitsForOffsetsToSettleBeforeRecording() throws Exception {
        RecordingWorker worker = new RecordingWorker();
        DrainBacklogEngine engine = newEngine(worker);

        // Offsets advance twice after stop (e.g. follower replication catching up) and then settle.
        List<Map<TopicPartition, Long>> snapshots = List.of(
                Map.of(P0, 520_000L, P1, 520_000L),
                Map.of(P0, 525_000L, P1, 525_000L),
                Map.of(P0, 525_000L, P1, 525_000L));
        AtomicInteger polls = new AtomicInteger();

        ReusableBacklog recorded = engine.finishBuildAndRecordBacklog(
                "id-1", 4, "All fields", List.of("dimst-no-delete-0000"), false, false, 12_345L,
                () -> {
                    worker.events.add("endOffsets");
                    int idx = Math.min(polls.getAndIncrement(), snapshots.size() - 1);
                    return snapshots.get(idx);
                },
                5L);

        assertEquals(
                List.of("pauseProducers", "flushProducers", "getCountersStats",
                        "stopAll", "awaitStopComplete", "endOffsets", "endOffsets", "endOffsets"),
                worker.events);
        assertEquals(1_050_000L, recorded.records);
        assertEquals(Map.of(P0.toString(), 525_000L, P1.toString(), 525_000L), recorded.endOffsets);
        assertEquals(12_345L, recorded.buildDurationMs);
        assertEquals(4, recorded.builtAtTestPoint);
        assertEquals("All fields", recorded.builtAtLabel);

        // Subsequent intactness check against the settled offsets sees zero appended records.
        BacklogReuse.Integrity integrity = BacklogReuse.checkIntact(
                recorded,
                Set.of("dimst-no-delete-0000"),
                Map.of(P0, 0L, P1, 0L),
                Map.of(P0, 525_000L, P1, 525_000L));
        assertTrue(integrity instanceof BacklogReuse.Intact);
        assertEquals(0L, ((BacklogReuse.Intact) integrity).appended());
    }

    @Test
    public void recordsBrokerEndOffsetTotalWhenClientAckCountDiffers() throws Exception {
        RecordingWorker worker = new RecordingWorker();
        worker.sentBeforeFlush = 1_000_000;
        worker.bufferedRecords = 0; // e.g. client timed out on 500 records that actually landed on the broker
        DrainBacklogEngine engine = newEngine(worker);

        Map<TopicPartition, Long> brokerOffsets = Map.of(P0, 500_300L, P1, 500_200L);
        ReusableBacklog recorded = engine.finishBuildAndRecordBacklog(
                "id-2", 0, "All fields", List.of("dimst-no-delete-0000"), false, true, 5_000L,
                () -> brokerOffsets, 5L);

        assertEquals(1_000_500L, recorded.records);
        assertTrue(recorded.builtForWarmUp);
    }

    @Test
    public void recordsAckedCountForTransactionalProducersIgnoringCommitMarkers() throws Exception {
        RecordingWorker worker = new RecordingWorker();
        worker.sentBeforeFlush = 950_000;
        worker.bufferedRecords = 50_000;
        DrainBacklogEngine engine = newEngine(worker);

        // Transaction commit markers inflate broker end offsets beyond data records.
        Map<TopicPartition, Long> brokerOffsets = Map.of(P0, 501_000L, P1, 501_000L);
        ReusableBacklog recorded = engine.finishBuildAndRecordBacklog(
                "id-3", 1, "Transactional", List.of("dimst-no-delete-0000"), true, false, 7_500L,
                () -> brokerOffsets, 5L);

        assertEquals(1_000_000L, recorded.records);
        assertEquals(Map.of(P0.toString(), 501_000L, P1.toString(), 501_000L), recorded.endOffsets);
    }
}
