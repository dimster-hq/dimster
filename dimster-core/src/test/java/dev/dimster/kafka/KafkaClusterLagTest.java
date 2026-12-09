package dev.dimster.kafka;

import dev.dimster.metrics.ShareGroupLagMonitor;
import dev.dimster.spi.kafka.GroupKind;
import dev.dimster.spi.kafka.PartitionState;
import dev.dimster.spi.kafka.RawAdmin;
import dev.dimster.spi.kafka.ShareGroupInfo;
import dev.dimster.spi.kafka.ShareGroupOffsetInfo;
import dev.dimster.worker.commands.TopicConsumerGroup;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.junit.Test;

import java.io.StringWriter;
import java.lang.reflect.Method;
import java.util.ArrayList;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.Assert.*;

/**
 * Verifies batched multi-group lag queries in {@link KafkaCluster},
 * {@link RawAdmin}, and {@link ShareGroupLagMonitor}.
 */
public class KafkaClusterLagTest {

    @Test
    public void totalGroupLagBatchesConsumerGroupsAndDeduplicatesEndOffsets() {
        RecordingAdmin admin = new RecordingAdmin();
        // 20 consumer groups all sharing the same 4 partitions (0..3).
        List<String> groups = new ArrayList<>();
        long expectedTotal = 0;
        for (int g = 0; g < 20; g++) {
            String group = "dimster-grp-" + g;
            groups.add(group);
            Map<TopicPartition, OffsetAndMetadata> committed = new LinkedHashMap<>();
            for (int p = 0; p < 4; p++) {
                TopicPartition tp = new TopicPartition("orders", p);
                long endOffset = 1_000L + p * 100L;
                admin.endOffsetsByPartition.put(tp, endOffset);
                if (g == 0 && p == 0) {
                    // Null OffsetAndMetadata must be treated as committed offset 0.
                    committed.put(tp, null);
                    expectedTotal += endOffset;
                } else if (g == 1 && p == 1) {
                    // Committed ahead of endOffset clamps to 0.
                    committed.put(tp, new OffsetAndMetadata(endOffset + 50));
                } else {
                    long committedOffset = 500L + g * 10L + p;
                    committed.put(tp, new OffsetAndMetadata(committedOffset));
                    expectedTotal += (endOffset - committedOffset);
                }
            }
            admin.committedByGroup.put(group, committed);
        }

        KafkaCluster cluster = new KafkaCluster(admin, new KafkaConfig(), null);
        long actual = cluster.totalGroupLag(groups, false);

        assertEquals(expectedTotal, actual);
        assertEquals("must batch all groups into one committedOffsets(Collection) call",
                1, admin.batchCommittedCalls.get());
        assertEquals("must not fall back to per-group committedOffsets(String)",
                0, admin.singleCommittedCalls.get());
        assertEquals("must query endOffsets exactly once over deduplicated partitions",
                1, admin.endOffsetCalls.get());
        assertEquals("endOffsets partition set must be deduplicated across all 20 groups",
                4, admin.lastEndOffsetsRequest.size());
    }

    @Test
    public void totalGroupLagShortCircuitsOnEmptyGroupsOrUncommittedGroups() {
        RecordingAdmin admin = new RecordingAdmin();
        admin.committedByGroup.put("g-empty-1", Map.of());
        admin.committedByGroup.put("g-empty-2", Map.of());

        KafkaCluster cluster = new KafkaCluster(admin, new KafkaConfig(), null);

        assertEquals(0L, cluster.totalGroupLag(List.of(), false));
        assertEquals(0L, cluster.totalGroupLag(List.of(), true));
        assertEquals(0, admin.batchCommittedCalls.get());
        assertEquals(0, admin.batchShareLagCalls.get());

        assertEquals(0L, cluster.totalGroupLag(List.of("g-empty-1", "g-empty-2"), false));
        assertEquals(1, admin.batchCommittedCalls.get());
        assertEquals("no endOffsets RPC when no group has committed partitions",
                0, admin.endOffsetCalls.get());
    }

    @Test
    public void totalGroupLagBatchesShareGroupsIntoSingleCall() {
        RecordingAdmin admin = new RecordingAdmin();
        List<String> groups = new ArrayList<>();
        long expected = 0;
        for (int g = 0; g < 10; g++) {
            String group = "share-grp-" + g;
            groups.add(group);
            Map<TopicPartition, Long> lags = new LinkedHashMap<>();
            for (int p = 0; p < 3; p++) {
                long lag = (g + 1) * 10L + p;
                lags.put(new TopicPartition("events", p), lag);
                expected += lag;
            }
            admin.shareLagByGroup.put(group, lags);
        }

        KafkaCluster cluster = new KafkaCluster(admin, new KafkaConfig(), null);
        long actual = cluster.totalGroupLag(groups, true);

        assertEquals(expected, actual);
        assertEquals("must batch all share groups into one shareGroupLag(Collection) call",
                1, admin.batchShareLagCalls.get());
        assertEquals("must not call single-group shareGroupLag(String)",
                0, admin.singleShareLagCalls.get());
    }

    @Test
    public void totalGroupLagPropagatesAdminFailures() {
        RecordingAdmin admin = new RecordingAdmin();
        admin.failCommitted = true;
        KafkaCluster cluster = new KafkaCluster(admin, new KafkaConfig(), null);

        assertThrows(RuntimeException.class, () -> cluster.totalGroupLag(List.of("g1", "g2"), false));
    }

    @Test
    public void rawAdminDefaultBatchMethodsDeduplicateAndDelegate() {
        AtomicInteger singleCommitted = new AtomicInteger();
        AtomicInteger singleShare = new AtomicInteger();
        TopicPartition tp0 = new TopicPartition("t", 0);

        RawAdmin minimal = new StubAdmin() {
            @Override
            public Map<TopicPartition, OffsetAndMetadata> committedOffsets(String groupId) {
                singleCommitted.incrementAndGet();
                return Map.of(tp0, new OffsetAndMetadata(groupId.length()));
            }

            @Override
            public Map<TopicPartition, Long> shareGroupLag(String groupId) {
                singleShare.incrementAndGet();
                return Map.of(tp0, (long) groupId.length());
            }
        };

        var committed = minimal.committedOffsets(List.of("g1", "g22", "g1"));
        assertEquals(2, singleCommitted.get());
        assertEquals(2L, committed.get("g1").get(tp0).offset());
        assertEquals(3L, committed.get("g22").get(tp0).offset());

        var share = minimal.shareGroupLag(List.of("s1", "s22", "s1"));
        assertEquals(2, singleShare.get());
        assertEquals(Long.valueOf(2L), share.get("s1").get(tp0));
        assertEquals(Long.valueOf(3L), share.get("s22").get(tp0));
    }

    @Test
    public void shareGroupLagMonitorPollsAllGroupsInSingleBatchAndWritesMetrics() throws Exception {
        RecordingAdmin admin = new RecordingAdmin();
        admin.shareLagByGroup.put("sg-a", Map.of(
                new TopicPartition("orders", 0), 12L,
                new TopicPartition("orders", 1), 8L));
        admin.shareLagByGroup.put("sg-b", Map.of());

        List<TopicConsumerGroup> tcgs = List.of(
                new TopicConsumerGroup("orders", "sg-a"),
                new TopicConsumerGroup("orders", "sg-b"));
        ShareGroupLagMonitor monitor = new ShareGroupLagMonitor(admin, tcgs);
        try {
            Method poll = ShareGroupLagMonitor.class.getDeclaredMethod("poll");
            poll.setAccessible(true);
            poll.invoke(monitor);

            assertEquals("poll() must issue one batched shareGroupLag call",
                    1, admin.batchShareLagCalls.get());
            assertEquals("poll() must not issue per-group shareGroupLag calls",
                    0, admin.singleShareLagCalls.get());

            StringWriter sw = new StringWriter();
            monitor.writeLagMetrics(sw, "worker-0");
            String metrics = sw.toString();
            assertTrue(metrics, metrics.contains(
                    "client_share_group_lag{host=\"worker-0\",group=\"sg-a\",topic=\"orders\",partition=\"0\"} 12\n"));
            assertTrue(metrics, metrics.contains(
                    "client_share_group_lag{host=\"worker-0\",group=\"sg-a\",topic=\"orders\",partition=\"1\"} 8\n"));
            assertTrue(metrics, metrics.contains(
                    "client_share_group_lag_total{host=\"worker-0\",group=\"sg-a\"} 20\n"));
            assertTrue(metrics, metrics.contains(
                    "client_share_group_lag_total{host=\"worker-0\",group=\"sg-b\"} 0\n"));
        } finally {
            monitor.close();
        }
    }

    private static class StubAdmin implements RawAdmin {
        @Override public Set<String> listTopicNames() { return Set.of(); }
        @Override public void createTopic(NewTopic topic) {}
        @Override public void deleteTopics(Set<String> topicNames) {}
        @Override public Map<TopicPartition, OffsetAndMetadata> committedOffsets(String groupId) { return Map.of(); }
        @Override public Map<TopicPartition, Long> endOffsets(Set<TopicPartition> partitions) { return Map.of(); }
        @Override public Map<TopicPartition, Long> startOffsets(Set<TopicPartition> partitions) { return Map.of(); }
        @Override public Map<TopicPartition, PartitionState> describePartitions(Set<String> topicNames) { return Map.of(); }
        @Override public void electPreferredLeaders(Set<TopicPartition> partitions) {}
        @Override public Set<String> listGroupIds(GroupKind kind) { return Set.of(); }
        @Override public void deleteConsumerGroups(Collection<String> groupIds) {}
        @Override public Map<TopicPartition, Long> shareGroupLag(String groupId) { return Map.of(); }
        @Override public Map<TopicPartition, ShareGroupOffsetInfo> shareGroupOffsets(String groupId) { return Map.of(); }
        @Override public ShareGroupInfo describeShareGroup(String groupId) { return null; }
        @Override public void alterShareGroupOffsets(String groupId, Map<TopicPartition, Long> startOffsets) {}
        @Override public void deleteShareGroups(Collection<String> groupIds) {}
        @Override public void close() {}
    }

    private static final class RecordingAdmin extends StubAdmin {
        final Map<String, Map<TopicPartition, OffsetAndMetadata>> committedByGroup = new LinkedHashMap<>();
        final Map<TopicPartition, Long> endOffsetsByPartition = new LinkedHashMap<>();
        final Map<String, Map<TopicPartition, Long>> shareLagByGroup = new LinkedHashMap<>();
        final AtomicInteger singleCommittedCalls = new AtomicInteger();
        final AtomicInteger batchCommittedCalls = new AtomicInteger();
        final AtomicInteger endOffsetCalls = new AtomicInteger();
        final AtomicInteger singleShareLagCalls = new AtomicInteger();
        final AtomicInteger batchShareLagCalls = new AtomicInteger();
        Set<TopicPartition> lastEndOffsetsRequest = Set.of();
        boolean failCommitted;

        @Override
        public Map<TopicPartition, OffsetAndMetadata> committedOffsets(String groupId) {
            singleCommittedCalls.incrementAndGet();
            return committedByGroup.getOrDefault(groupId, Map.of());
        }

        @Override
        public Map<String, Map<TopicPartition, OffsetAndMetadata>> committedOffsets(Collection<String> groupIds) {
            batchCommittedCalls.incrementAndGet();
            if (failCommitted) {
                throw new RuntimeException("simulated broker error");
            }
            Map<String, Map<TopicPartition, OffsetAndMetadata>> out = new LinkedHashMap<>();
            for (String g : groupIds) {
                out.put(g, committedByGroup.getOrDefault(g, Map.of()));
            }
            return out;
        }

        @Override
        public Map<TopicPartition, Long> endOffsets(Set<TopicPartition> partitions) {
            endOffsetCalls.incrementAndGet();
            lastEndOffsetsRequest = new LinkedHashSet<>(partitions);
            Map<TopicPartition, Long> out = new LinkedHashMap<>();
            for (TopicPartition tp : partitions) {
                out.put(tp, endOffsetsByPartition.getOrDefault(tp, 0L));
            }
            return out;
        }

        @Override
        public Map<TopicPartition, Long> shareGroupLag(String groupId) {
            singleShareLagCalls.incrementAndGet();
            return shareLagByGroup.getOrDefault(groupId, Map.of());
        }

        @Override
        public Map<String, Map<TopicPartition, Long>> shareGroupLag(Collection<String> groupIds) {
            batchShareLagCalls.incrementAndGet();
            Map<String, Map<TopicPartition, Long>> out = new LinkedHashMap<>();
            for (String g : groupIds) {
                out.put(g, shareLagByGroup.getOrDefault(g, Map.of()));
            }
            return out;
        }
    }
}
