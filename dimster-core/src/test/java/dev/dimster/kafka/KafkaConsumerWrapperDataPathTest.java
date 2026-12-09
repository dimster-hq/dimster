package dev.dimster.kafka;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Properties;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import dev.dimster.ConsumerProcMode;
import dev.dimster.MessageType;
import dev.dimster.datagen.DatasetGenerator;
import dev.dimster.datagen.EncodedRecordGenerator;
import dev.dimster.datagen.RecordValues;
import dev.dimster.datagen.row.DatasetRow;
import dev.dimster.datagen.spec.DatasetFormat;
import dev.dimster.datagen.spec.DatasetResolver;
import dev.dimster.datagen.spec.DatasetSpec;
import dev.dimster.engines.correctness.CorrectnessPayload;
import dev.dimster.engines.correctness.CorrectnessTracker;
import dev.dimster.engines.correctness.ModelChecker;
import dev.dimster.flink.FlinkEmitTime;
import dev.dimster.spi.kafka.AckType;
import dev.dimster.spi.kafka.RawConsumer;
import dev.dimster.spi.kafka.RawShareConsumer;
import dev.dimster.spi.kafka.ShareAckListener;
import dev.dimster.stats.StatsCollector;
import dev.dimster.worker.commands.PeriodStats;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRebalanceListener;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.consumer.OffsetCommitCallback;
import org.apache.kafka.common.Metric;
import org.apache.kafka.common.MetricName;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.apache.kafka.common.record.TimestampType;
import org.junit.Test;

/**
 * Broker-free unit tests covering the consumer data path optimizations in
 * {@link KafkaConsumerWrapper}, {@link KafkaShareConsumerWrapper},
 * {@link NoOpDeserializer}, {@link StatsCollector#partitionBatchReceived},
 * and {@link CorrectnessTracker}'s zero-copy {@link ByteBuffer} path.
 */
public class KafkaConsumerWrapperDataPathTest {

    @Test
    public void noOpDeserializerDiscardsNonNullKeysWithoutThrowing() {
        NoOpDeserializer deserializer = new NoOpDeserializer();
        assertNull(deserializer.deserialize("t", "some-key".getBytes(StandardCharsets.UTF_8)));
        assertNull(deserializer.deserialize("t", new RecordHeaders(),
                ByteBuffer.wrap("some-key".getBytes(StandardCharsets.UTF_8))));
        assertNull(deserializer.deserialize("t", (byte[]) null));
        assertNull(deserializer.deserialize("t", new RecordHeaders(), (ByteBuffer) null));
    }

    @Test
    public void blockingFastPathBatchesStatsPerPartitionMetricsAndManualCommitLinger() throws Exception {
        ScriptedRawConsumer raw = new ScriptedRawConsumer();
        StatsCollector stats = new StatsCollector();
        stats.setPerPartitionMetrics(true);

        TopicPartition tp0 = new TopicPartition("taxi", 0);
        TopicPartition tp1 = new TopicPartition("taxi", 1);

        long nowMs = System.currentTimeMillis();
        // Use non-zero position ByteBuffer slices (simulating Kafka fetch buffer slices)
        // to verify zero-copy reads never depend on position == 0 or mutate cursors.
        ByteBuffer p0Rec0 = slicedPayload(MessageType.NORMAL, 100);
        ByteBuffer p0Rec1 = slicedPayload(MessageType.PROBE, 40);
        ByteBuffer p0Rec2 = slicedPayload(MessageType.NORMAL, 120);
        ByteBuffer p1Rec0 = slicedPayload(MessageType.NORMAL, 80);
        // Future timestamp (clock skew) must be counted in messages/bytes but not allocate pp latency.
        ByteBuffer p1Rec1 = slicedPayload(MessageType.NORMAL, 60);

        Map<TopicPartition, List<ConsumerRecord<String, Object>>> batch1 = new LinkedHashMap<>();
        batch1.put(tp0, List.of(
                record("taxi", 0, 10, nowMs - 50, p0Rec0, new RecordHeaders()),
                record("taxi", 0, 11, nowMs - 40, p0Rec1, new RecordHeaders()),
                record("taxi", 0, 12, nowMs - 30, p0Rec2, new RecordHeaders())));
        batch1.put(tp1, List.of(
                record("taxi", 1, 20, nowMs - 20, p1Rec0, new RecordHeaders()),
                record("taxi", 1, 25, nowMs + 60_000, p1Rec1, new RecordHeaders())));

        // Second poll arrives well inside the 60s manualCommitLingerMs -> must NOT commit again.
        Map<TopicPartition, List<ConsumerRecord<String, Object>>> batch2 = Map.of(
                tp0, List.of(record("taxi", 0, 13, nowMs - 10, slicedPayload(MessageType.NORMAL, 50), new RecordHeaders())));

        raw.enqueue(new ConsumerRecords<>(batch1));
        raw.enqueue(new ConsumerRecords<>(batch2));

        Properties props = new Properties();
        props.setProperty("dimster.poll.timeout.ms", "5");
        props.setProperty(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
        props.setProperty("dimster.commit.mode", "CommitAsync");
        props.setProperty("dimster.commit.linger.ms", "60000");

        try (KafkaConsumerWrapper wrapper = new KafkaConsumerWrapper(
                raw, props, stats, "taxi", "c-fast",
                0, 0, 1, List.of(tp0, tp1), false, null, DatasetFormat.RAW,
                ConsumerProcMode.BLOCKING, 0, false)) {
            assertTrue("both batches should be polled", raw.awaitDrained(5, TimeUnit.SECONDS));
            waitUntil(() -> stats.counters().messagesReceived() == 5, 5_000);
        }

        // ByteBuffer cursors must be untouched.
        assertEquals(100, p0Rec0.remaining());
        assertEquals(40, p0Rec1.remaining());

        // Only the first batch crossed manualCommitLingerMs; highest offset per partition committed.
        assertEquals(1, raw.asyncCommits.size());
        assertEquals(12L, raw.asyncCommits.get(0).get(tp0).offset());
        assertEquals(25L, raw.asyncCommits.get(0).get(tp1).offset());

        PeriodStats period = stats.snapshotAndReset();
        assertEquals(5, period.messagesReceived); // 6 total minus 1 probe
        assertEquals(1, stats.getProbesReceived());
        assertEquals(100 + 120 + 80 + 60 + 50, period.bytesReceived);
        assertEquals(4, period.endToEndLatency.getTotalCount()); // 1 future-timestamp dropped
        assertEquals(3, period.perPartitionE2eLatency.get("taxi:0").getTotalCount());
        assertEquals(1, period.perPartitionE2eLatency.get("taxi:1").getTotalCount());
        assertEquals(1, period.totalCommitAsync);
    }

    @Test
    public void flinkEmitTimeGatingSkipsOrRecordsHeadersAccurately() throws Exception {
        long publishMs = System.currentTimeMillis() - 100;
        long emitMicros = TimeUnit.MILLISECONDS.toMicros(publishMs + 40);
        RecordHeaders flinkHeaders = new RecordHeaders();
        flinkHeaders.add(FlinkEmitTime.HEADER, ByteBuffer.allocate(8).putLong(emitMicros).array());

        TopicPartition tp = new TopicPartition("flink-out", 0);
        ConsumerRecord<String, Object> stamped = record(
                "flink-out", 0, 0, publishMs, slicedPayload(MessageType.NORMAL, 32), flinkHeaders);

        // With checkFlinkEmitTime = false, headers are skipped.
        ScriptedRawConsumer rawOff = new ScriptedRawConsumer();
        StatsCollector statsOff = new StatsCollector();
        rawOff.enqueue(new ConsumerRecords<>(Map.of(tp, List.of(stamped))));
        try (KafkaConsumerWrapper ignored = new KafkaConsumerWrapper(
                rawOff, fastProps(), statsOff, "flink-out", "c-no-flink",
                0, 0, 1, List.of(tp), false, null, DatasetFormat.RAW,
                ConsumerProcMode.BLOCKING, 0, false)) {
            assertTrue(rawOff.awaitDrained(5, TimeUnit.SECONDS));
            waitUntil(() -> statsOff.counters().messagesReceived() == 1, 5_000);
        }
        PeriodStats offPeriod = statsOff.snapshotAndReset();
        assertEquals(0, offPeriod.producerToFlinkLatency.getTotalCount());
        assertEquals(0, offPeriod.flinkToConsumerLatency.getTotalCount());

        // With checkFlinkEmitTime = true, split latencies are recorded on the fast path.
        ScriptedRawConsumer rawOn = new ScriptedRawConsumer();
        StatsCollector statsOn = new StatsCollector();
        rawOn.enqueue(new ConsumerRecords<>(Map.of(tp, List.of(stamped))));
        try (KafkaConsumerWrapper ignored = new KafkaConsumerWrapper(
                rawOn, fastProps(), statsOn, "flink-out", "c-flink",
                0, 0, 1, List.of(tp), false, null, DatasetFormat.RAW,
                ConsumerProcMode.BLOCKING, 0, true)) {
            assertTrue(rawOn.awaitDrained(5, TimeUnit.SECONDS));
            waitUntil(() -> statsOn.counters().messagesReceived() == 1, 5_000);
        }
        PeriodStats onPeriod = statsOn.snapshotAndReset();
        assertEquals(1, onPeriod.producerToFlinkLatency.getTotalCount());
        assertEquals(1, onPeriod.flinkToConsumerLatency.getTotalCount());
        assertEquals(40_000L, onPeriod.producerToFlinkLatency.getMaxValue(), 50);
    }

    @Test
    public void blockingSimulatedProcessingPathAndRuntimeToggleWorkCleanly() throws Exception {
        ScriptedRawConsumer raw = new ScriptedRawConsumer();
        StatsCollector stats = new StatsCollector();
        stats.setRecordDeliveryLatency(true);

        TopicPartition tp = new TopicPartition("proc-topic", 0);
        long publishMs = System.currentTimeMillis() - 100;
        raw.enqueue(new ConsumerRecords<>(Map.of(tp, List.of(
                record("proc-topic", 0, 0, publishMs, slicedPayload(MessageType.NORMAL, 64), new RecordHeaders()),
                record("proc-topic", 0, 1, publishMs, slicedPayload(MessageType.PROBE, 16), new RecordHeaders())))));

        try (KafkaConsumerWrapper wrapper = new KafkaConsumerWrapper(
                raw, fastProps(), stats, "proc-topic", "c-proc",
                5, 5, 1, List.of(tp), false, null, DatasetFormat.RAW,
                ConsumerProcMode.BLOCKING, 0, false)) {
            assertTrue(raw.awaitDrained(5, TimeUnit.SECONDS));
            waitUntil(() -> stats.counters().messagesReceived() == 1 && stats.getProbesReceived() == 1, 5_000);

            // Toggle to fast path at runtime (as /modify does) and send another record.
            wrapper.setProcessingTime(0, 0);
            raw.enqueue(new ConsumerRecords<>(Map.of(tp, List.of(
                    record("proc-topic", 0, 2, publishMs, slicedPayload(MessageType.NORMAL, 64), new RecordHeaders())))));
            waitUntil(() -> stats.counters().messagesReceived() == 2, 5_000);
        }

        PeriodStats period = stats.snapshotAndReset();
        assertEquals(2, period.messagesReceived);
        assertEquals(2, period.endToEndLatency.getTotalCount());
        assertEquals(2, period.endToEndDeliveryLatency.getTotalCount());
        assertEquals(1, period.processingTime.getTotalCount());
    }

    @Test
    public void continuousModeTracksAndCommitsOffsetsPerPartition() throws Exception {
        ScriptedRawConsumer raw = new ScriptedRawConsumer();
        StatsCollector stats = new StatsCollector();
        TopicPartition tp0 = new TopicPartition("cont-topic", 0);
        TopicPartition tp1 = new TopicPartition("cont-topic", 1);
        long publishMs = System.currentTimeMillis() - 50;

        Map<TopicPartition, List<ConsumerRecord<String, Object>>> batch = new LinkedHashMap<>();
        batch.put(tp0, List.of(
                record("cont-topic", 0, 0, publishMs, slicedPayload(MessageType.NORMAL, 32), new RecordHeaders()),
                record("cont-topic", 0, 2, publishMs, slicedPayload(MessageType.NORMAL, 32), new RecordHeaders())));
        batch.put(tp1, List.of(
                record("cont-topic", 1, 5, publishMs, slicedPayload(MessageType.NORMAL, 32), new RecordHeaders())));
        raw.enqueue(new ConsumerRecords<>(batch));

        try (KafkaConsumerWrapper ignored = new KafkaConsumerWrapper(
                raw, fastProps(), stats, "cont-topic", "c-cont",
                0, 0, 1, List.of(tp0, tp1), false, null, DatasetFormat.RAW,
                ConsumerProcMode.CONTINUOUS, 100, false)) {
            waitUntil(() -> stats.counters().messagesReceived() == 3 && !raw.asyncCommits.isEmpty(), 5_000);
        }

        // Continuous mode commits highest + 1 per partition.
        Map<TopicPartition, OffsetAndMetadata> committed = raw.asyncCommits.get(raw.asyncCommits.size() - 1);
        assertEquals(3L, committed.get(tp0).offset());
        assertEquals(6L, committed.get(tp1).offset());
    }

    @Test
    public void continuousModeCommitsOnlyDirtyPartitionsRespectsLingerAndHandlesHoles() throws Exception {
        ScriptedRawConsumer raw = new ScriptedRawConsumer();
        StatsCollector stats = new StatsCollector();
        long publishMs = System.currentTimeMillis() - 50;

        // Seed 200 idle partitions plus 1 active partition in the initial poll.
        Map<TopicPartition, List<ConsumerRecord<String, Object>>> initial = new LinkedHashMap<>();
        for (int p = 0; p < 200; p++) {
            TopicPartition idle = new TopicPartition("wide-topic", p);
            initial.put(idle, List.of(record("wide-topic", p, 0, publishMs,
                    slicedPayload(MessageType.NORMAL, 16), new RecordHeaders())));
        }
        TopicPartition active = new TopicPartition("wide-topic", 200);
        initial.put(active, List.of(record("wide-topic", 200, 0, publishMs,
                slicedPayload(MessageType.NORMAL, 16), new RecordHeaders())));
        raw.enqueue(new ConsumerRecords<>(initial));

        Properties props = new Properties();
        props.setProperty("dimster.poll.timeout.ms", "5");
        props.setProperty("dimster.commit.mode", "CommitAsync");
        // Long linger: first commit happens immediately (lastCommitTs == 0),
        // subsequent commits wait until close() force-commits.
        props.setProperty("dimster.commit.linger.ms", "60000");

        try (KafkaConsumerWrapper wrapper = new KafkaConsumerWrapper(
                raw, props, stats, "wide-topic", "c-dirty",
                0, 0, 1, List.of(active), false, null, DatasetFormat.RAW,
                ConsumerProcMode.CONTINUOUS, 1000, false)) {
            waitUntil(() -> stats.counters().messagesReceived() == 201 && raw.asyncCommits.size() == 1, 5_000);
            assertEquals(201, wrapper.trackedPartitionCount());

            // Send two more records ONLY on the active partition while inside the 60s linger window.
            raw.enqueue(new ConsumerRecords<>(Map.of(active, List.of(
                    record("wide-topic", 200, 1, publishMs, slicedPayload(MessageType.NORMAL, 16), new RecordHeaders()),
                    record("wide-topic", 200, 2, publishMs, slicedPayload(MessageType.NORMAL, 16), new RecordHeaders())))));
            waitUntil(() -> stats.counters().messagesReceived() == 203, 5_000);
            // Still inside linger window -> no second commit yet.
            assertEquals(1, raw.asyncCommits.size());
        }

        // Shutdown force-commits ONLY the dirty active partition (not the 200 idle partitions).
        assertEquals(2, raw.asyncCommits.size());
        Map<TopicPartition, OffsetAndMetadata> finalCommit = raw.asyncCommits.get(1);
        assertEquals(1, finalCommit.size());
        assertEquals(3L, finalCommit.get(active).offset());
    }

    @Test
    public void continuousModeBackpressureDrainsPeerExpiredRecordsAndHandlesOutOfOrderHoles() throws Exception {
        ScriptedRawConsumer raw = new ScriptedRawConsumer();
        StatsCollector stats = new StatsCollector();
        TopicPartition tp = new TopicPartition("bp-topic", 0);
        long publishMs = System.currentTimeMillis() - 50;

        // 10 records with 20ms processing and full parallelism (-1), soft cap = 5.
        // All 10 enter DelayQueue together (crossing cap), expire together, and drain in batch.
        // Include a PROBE at offset 1 (0ms) after NORMAL at offset 0 (20ms): offset 1 completes
        // first while offset 0 is still an unresolved hole, so offset 1 must NOT commit early;
        // once offset 0 completes, the commit must advance directly past both.
        List<ConsumerRecord<String, Object>> batch = new ArrayList<>();
        batch.add(record("bp-topic", 0, 0, publishMs, slicedPayload(MessageType.NORMAL, 16), new RecordHeaders()));
        batch.add(record("bp-topic", 0, 1, publishMs, slicedPayload(MessageType.PROBE, 16), new RecordHeaders()));
        for (int off = 2; off < 10; off++) {
            batch.add(record("bp-topic", 0, off, publishMs, slicedPayload(MessageType.NORMAL, 16), new RecordHeaders()));
        }
        raw.enqueue(new ConsumerRecords<>(Map.of(tp, batch)));

        try (KafkaConsumerWrapper ignored = new KafkaConsumerWrapper(
                raw, fastProps(), stats, "bp-topic", "c-bp",
                20, 20, -1, List.of(tp), false, null, DatasetFormat.RAW,
                ConsumerProcMode.CONTINUOUS, 5, false)) {
            waitUntil(() -> stats.counters().messagesReceived() == 9
                    && stats.getProbesReceived() == 1
                    && !raw.asyncCommits.isEmpty()
                    && raw.asyncCommits.get(raw.asyncCommits.size() - 1).get(tp).offset() == 10L, 5_000);
        }

        // Verify no premature commit past the offset-0 hole and batching kept commits well below 10.
        for (Map<TopicPartition, OffsetAndMetadata> commit : raw.asyncCommits) {
            long committed = commit.get(tp).offset();
            assertTrue("commit must advance from resolved offset 0 onwards, got " + committed, committed >= 1L);
        }
        assertTrue("backpressured peer completions should batch commits, got " + raw.asyncCommits.size(),
                raw.asyncCommits.size() <= 4);
    }

    @Test
    public void continuousModeRevocationFlushesAndPrunesTrackersWithoutResurrection() throws Exception {
        ScriptedRawConsumer raw = new ScriptedRawConsumer();
        StatsCollector stats = new StatsCollector();
        long publishMs = System.currentTimeMillis() - 50;

        // 10 partitions: p0..p4 complete immediately (PROBE, 0ms), p5..p9 stay delayed (30ms NORMAL).
        Map<TopicPartition, List<ConsumerRecord<String, Object>>> batch = new LinkedHashMap<>();
        List<TopicPartition> toRevoke = new ArrayList<>();
        for (int p = 0; p < 10; p++) {
            TopicPartition tp = new TopicPartition("rev-topic", p);
            byte type = (p < 5) ? MessageType.PROBE : MessageType.NORMAL;
            batch.put(tp, List.of(record("rev-topic", p, 0, publishMs,
                    slicedPayload(type, 16), new RecordHeaders())));
            if (p != 0 && p != 5) {
                toRevoke.add(tp); // revoke 4 completed + 4 in-flight partitions, keep p0 and p5
            }
        }
        raw.enqueue(new ConsumerRecords<>(batch));

        Properties props = new Properties();
        props.setProperty("dimster.poll.timeout.ms", "5");
        props.setProperty("dimster.commit.mode", "CommitAsync");
        props.setProperty("dimster.commit.linger.ms", "60000");

        try (KafkaConsumerWrapper wrapper = new KafkaConsumerWrapper(
                raw, props, stats, "rev-topic", "c-rev",
                30, 30, -1, null, false, null, DatasetFormat.RAW,
                ConsumerProcMode.CONTINUOUS, 100, false)) {
            assertTrue(raw.awaitDrained(5, TimeUnit.SECONDS));
            waitUntil(() -> wrapper.trackedPartitionCount() == 10, 5_000);

            // Revoke 8 partitions while p6..p9 still have delayed records in the simulator queue.
            wrapper.onPartitionsRevoked(toRevoke);
            assertEquals("revoked partitions should be pruned immediately", 2, wrapper.trackedPartitionCount());

            // Wait for the delayed records (including from revoked p6..p9) to finish expiring.
            waitUntil(() -> stats.counters().messagesReceived() == 5, 5_000);
            // Delayed records from revoked partitions must NOT resurrect pruned trackers.
            assertEquals("revoked trackers must not be resurrected by late completions",
                    2, wrapper.trackedPartitionCount());
        }

        // Final commit on close may only touch retained partition p5 (never revoked p6..p9).
        Map<TopicPartition, OffsetAndMetadata> lastCommit = raw.asyncCommits.get(raw.asyncCommits.size() - 1);
        for (TopicPartition revoked : toRevoke) {
            if (revoked.partition() >= 5) {
                assertFalse("revoked in-flight partition must not be committed: " + revoked,
                        lastCommit.containsKey(revoked));
            }
        }
    }

    @Test
    public void correctnessTrackerWorksWithZeroCopyByteBuffersAndDatasetRowsAcrossAllFormats() {
        for (DatasetFormat format : List.of(DatasetFormat.RAW, DatasetFormat.AVRO, DatasetFormat.JSON)) {
            StatsCollector stats = new StatsCollector();
            ModelChecker checker = new ModelChecker(true, true, 0);
            CorrectnessTracker tracker = new CorrectnessTracker(stats, checker);
            EncodedRecordGenerator rows = format == DatasetFormat.RAW ? null : datasetRows(format);

            for (long seq = 0; seq < 20; seq++) {
                byte[] bytes;
                if (format == DatasetFormat.RAW) {
                    bytes = new byte[64];
                    CorrectnessPayload.encode(bytes, 3, seq, System.currentTimeMillis(), true);
                } else {
                    byte[] header = CorrectnessPayload.header(3, seq, System.currentTimeMillis(), true);
                    bytes = rows.next(header);
                }
                // Embed in a larger array with non-zero position/offset to test slice handling.
                byte[] padded = new byte[bytes.length + 11];
                System.arraycopy(bytes, 0, padded, 7, bytes.length);
                ByteBuffer slice = ByteBuffer.wrap(padded, 7, bytes.length);

                checker.messageSent(3, seq, "corr-topic");
                tracker.messageReceived(slice, format, "corr-topic", 0,
                        System.currentTimeMillis() - 10, Instant.now(), Instant.now());

                assertEquals(format + " position unchanged", 7, slice.position());
                assertEquals(format + " limit unchanged", 7 + bytes.length, slice.limit());
            }

            assertEquals(format + " total received", 20, checker.getTotalReceived());
            assertEquals(format + " zero CRC failures", 0, checker.getCrcFailureCount());
            assertEquals(format + " zero loss", 0, checker.computeLoss().totalLost());
        }

        // Decoded DatasetRow values flow through RecordValues and fast-path batch stats identically.
        DatasetSpec rowSpec = new DatasetSpec();
        rowSpec.preset = "orders";
        rowSpec.format = DatasetFormat.AVRO;
        var rowGen = new DatasetGenerator(DatasetResolver.resolve(rowSpec)).newRowGenerator("producer-0", 0);
        StatsCollector rowStats = new StatsCollector();
        ModelChecker rowChecker = new ModelChecker(true, true, 0);
        CorrectnessTracker rowTracker = new CorrectnessTracker(rowStats, rowChecker);
        for (long seq = 0; seq < 10; seq++) {
            DatasetRow row = rowGen.next(CorrectnessPayload.header(7, seq, System.currentTimeMillis(), true));
            rowChecker.messageSent(7, seq, "row-topic");
            rowTracker.messageReceived(row, DatasetFormat.AVRO, "row-topic", 0,
                    System.currentTimeMillis() - 10, Instant.now(), Instant.now());
        }
        assertEquals(10, rowChecker.getTotalReceived());
        assertEquals(0, rowChecker.getCrcFailureCount());
        assertEquals(0, rowChecker.computeLoss().totalLost());
    }

    @Test
    public void shareConsumerFastPathRecordsBatchAndExplicitlyAcksEveryRecord() throws Exception {
        ScriptedRawShareConsumer raw = new ScriptedRawShareConsumer();
        StatsCollector stats = new StatsCollector();
        TopicPartition tp = new TopicPartition("share-topic", 0);
        long publishMs = System.currentTimeMillis() - 25;

        raw.enqueue(new ConsumerRecords<>(Map.of(tp, List.of(
                record("share-topic", 0, 0, publishMs, slicedPayload(MessageType.NORMAL, 48), new RecordHeaders()),
                record("share-topic", 0, 1, publishMs, slicedPayload(MessageType.NORMAL, 52), new RecordHeaders())))));

        Properties props = new Properties();
        props.setProperty("dimster.poll.timeout.ms", "5");
        props.setProperty("share.acknowledgement.mode", "explicit");
        props.setProperty("dimster.commit.mode", "CommitAsync");

        try (KafkaShareConsumerWrapper ignored = new KafkaShareConsumerWrapper(
                raw, props, stats, "share-topic", "sc-fast",
                0, 0, 1, false, null, DatasetFormat.RAW, false)) {
            waitUntil(() -> stats.counters().messagesReceived() == 2 && raw.asyncCommits.get() >= 1, 5_000);
        }

        assertEquals(2, raw.ackedOffsets.size());
        assertEquals(List.of(0L, 1L), raw.ackedOffsets);
        PeriodStats period = stats.snapshotAndReset();
        assertEquals(2, period.messagesReceived);
        assertEquals(100, period.bytesReceived);
        assertEquals(2, period.endToEndLatency.getTotalCount());
        assertEquals(1, period.totalCommitAsync);
    }

    // ─── Helpers ─────────────────────────────────────────────────────────

    private static Properties fastProps() {
        Properties props = new Properties();
        props.setProperty("dimster.poll.timeout.ms", "5");
        return props;
    }

    private static ByteBuffer slicedPayload(byte marker, int len) {
        byte[] backing = new byte[len + 9];
        backing[5] = marker;
        return ByteBuffer.wrap(backing, 5, len);
    }

    private static ConsumerRecord<String, Object> record(
            String topic, int partition, long offset, long timestampMs,
            Object value, RecordHeaders headers) {
        return new ConsumerRecord<>(topic, partition, offset, timestampMs,
                TimestampType.CREATE_TIME, 0, RecordValues.sizeOf(value), null, value, headers, Optional.empty());
    }

    private static EncodedRecordGenerator datasetRows(DatasetFormat format) {
        DatasetSpec spec = new DatasetSpec();
        spec.preset = "orders";
        spec.format = format;
        return new DatasetGenerator(DatasetResolver.resolve(spec)).newEncodedGenerator("producer-0", 0);
    }

    private static void waitUntil(java.util.function.BooleanSupplier condition, long timeoutMs) throws InterruptedException {
        long deadline = System.currentTimeMillis() + timeoutMs;
        while (!condition.getAsBoolean() && System.currentTimeMillis() < deadline) {
            Thread.sleep(5);
        }
        assertTrue("Condition did not become true within " + timeoutMs + " ms", condition.getAsBoolean());
    }

    /** Fake classic consumer returning enqueued batches and recording commits. */
    private static final class ScriptedRawConsumer implements RawConsumer<String, Object> {
        private final BlockingQueue<ConsumerRecords<String, Object>> queue = new LinkedBlockingQueue<>();
        private final List<Map<TopicPartition, OffsetAndMetadata>> asyncCommits = new CopyOnWriteArrayList<>();
        private final AtomicInteger pending = new AtomicInteger();
        private volatile CountDownLatch drained = new CountDownLatch(0);

        void enqueue(ConsumerRecords<String, Object> batch) {
            if (pending.getAndIncrement() == 0) {
                drained = new CountDownLatch(1);
            }
            queue.add(batch);
        }

        boolean awaitDrained(long timeout, TimeUnit unit) throws InterruptedException {
            return drained.await(timeout, unit);
        }

        @Override public void subscribe(Collection<String> topics, ConsumerRebalanceListener listener) {}
        @Override public void assign(Collection<TopicPartition> partitions) {}

        @Override
        public ConsumerRecords<String, Object> poll(Duration timeout) {
            try {
                ConsumerRecords<String, Object> batch = queue.poll(timeout.toMillis(), TimeUnit.MILLISECONDS);
                if (batch != null) {
                    if (pending.decrementAndGet() == 0) {
                        drained.countDown();
                    }
                    return batch;
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            return ConsumerRecords.empty();
        }

        @Override public void commitSync(Map<TopicPartition, OffsetAndMetadata> offsets, Duration timeout) {}

        @Override
        public void commitAsync(Map<TopicPartition, OffsetAndMetadata> offsets, OffsetCommitCallback callback) {
            asyncCommits.add(Map.copyOf(offsets));
            if (callback != null) {
                callback.onComplete(offsets, null);
            }
        }

        @Override public Map<MetricName, ? extends Metric> metrics() { return Map.of(); }
        @Override public void wakeup() {}
        @Override public void close() {}
    }

    /** Fake share consumer returning enqueued batches and recording explicit acks + commits. */
    private static final class ScriptedRawShareConsumer implements RawShareConsumer<String, Object> {
        private final BlockingQueue<ConsumerRecords<String, Object>> queue = new LinkedBlockingQueue<>();
        private final List<Long> ackedOffsets = new CopyOnWriteArrayList<>();
        private final AtomicInteger asyncCommits = new AtomicInteger();

        void enqueue(ConsumerRecords<String, Object> batch) {
            queue.add(batch);
        }

        @Override public void subscribe(Collection<String> topics) {}
        @Override public void setAckCallback(ShareAckListener listener) {}

        @Override
        public ConsumerRecords<String, Object> poll(Duration timeout) {
            try {
                ConsumerRecords<String, Object> batch = queue.poll(timeout.toMillis(), TimeUnit.MILLISECONDS);
                if (batch != null) {
                    return batch;
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            return ConsumerRecords.empty();
        }

        @Override
        public void acknowledge(ConsumerRecord<String, Object> record, AckType type) {
            if (type == AckType.ACCEPT) {
                ackedOffsets.add(record.offset());
            }
        }

        @Override public void commitSync() {}
        @Override public void commitAsync() { asyncCommits.incrementAndGet(); }
        @Override public Map<MetricName, ? extends Metric> metrics() { return Map.of(); }
        @Override public void wakeup() {}
        @Override public void close() {}
    }
}
