package dev.dimster.worker;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import dev.dimster.ConsumerProcMode;
import dev.dimster.ConsumerType;
import dev.dimster.datagen.RecordValues;
import dev.dimster.datagen.spec.DatasetFormat;
import dev.dimster.datagen.spec.DatasetResolver;
import dev.dimster.kafka.ConsumerCallback;
import dev.dimster.kafka.KafkaConsumerWrapper;
import dev.dimster.kafka.KafkaProducerWrapper;
import dev.dimster.spi.kafka.RawConsumer;
import dev.dimster.spi.kafka.RawProducer;
import dev.dimster.utils.distributor.MessageDistributorType;
import dev.dimster.worker.commands.ClientHealth;
import dev.dimster.worker.commands.ProducerWorkAssignment;
import dev.dimster.worker.topology.ConsumerSet;
import dev.dimster.worker.topology.VirtualConsumer;
import org.apache.kafka.clients.consumer.ConsumerRebalanceListener;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.consumer.OffsetCommitCallback;
import org.apache.kafka.clients.producer.Callback;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.Metric;
import org.apache.kafka.common.MetricName;
import org.apache.kafka.common.TopicPartition;
import org.junit.Test;

import java.util.Collection;
import java.util.Properties;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Tests the producer lifecycle edges used by live /modify restarts. The fake
 * RawProducer keeps these tests broker-free while still exercising
 * LocalWorker's real runProducer task, stop signalling, and health reporting.
 */
public class LocalWorkerProducerRestartTest {

    @Test
    public void removeProducersWakesSleepingTaskBeforeClosingProducer() throws Exception {
        LocalWorker worker = new LocalWorker(false);
        FakeRawProducer raw = new FakeRawProducer();
        String name = "producer-topic-i0";
        KafkaProducerWrapper wrapper = new KafkaProducerWrapper(
                raw, "topic", name, 0, new int[0], false);
        setField(worker, "producers", new ArrayList<>(List.of(wrapper)));

        worker.setDataset(DatasetResolver.payloadDataset(9, 0.5, 1, null));
        worker.startLoad(new ProducerWorkAssignment(
                0.1, MessageDistributorType.NO_KEY, 1, 1.0));
        assertTrue("producer should send once before entering the long rate-limit sleep",
                raw.firstSend.await(2, TimeUnit.SECONDS));

        worker.removeProducers(List.of(name));

        assertTrue("removeProducers should close the wrapper", raw.closed.get());
        assertEquals("the stopped task must not wake later and send on the closed producer",
                1, raw.sendCount.get());
        assertFalse("sendAsync should never be called after close", raw.sendAfterClose.get());
        assertTrue("removed producer should no longer be reported in health",
                worker.getHealth().isEmpty());
        worker.close();
    }

    @Test
    public void staleProducerFailureDoesNotPoisonReplacementWithSameName() throws Exception {
        LocalWorker worker = new LocalWorker(false);
        String name = "producer-topic-i0";
        KafkaProducerWrapper replacement = new KafkaProducerWrapper(
                new FakeRawProducer(), "topic", name, 0, new int[0], false);
        setField(worker, "producers", new ArrayList<>(List.of(replacement)));

        long oldGeneration = registerProducerInstance(worker, name);
        long replacementGeneration = registerProducerInstance(worker, name);

        recordProducerFailureIfCurrent(worker, name, oldGeneration,
                new IllegalStateException("old task failed after replacement"));
        assertEquals(1, worker.getHealth().producers().running());
        assertTrue(worker.getHealth().failedClients().isEmpty());

        recordProducerFailureIfCurrent(worker, name, replacementGeneration,
                new IllegalStateException("current task failed"));
        ClientHealth failedHealth = worker.getHealth();
        assertEquals(1, failedHealth.producers().failed());
        assertEquals("FAILED", failedHealth.failedClients().get(0).status());
        assertTrue(failedHealth.failedClients().get(0).error().contains("current task failed"));
        worker.close();
    }

    @Test
    public void directProducerCallbackRecordsStatsAndTimeoutErrorsAndStopsCleanly() throws Exception {
        LocalWorker worker = new LocalWorker(false);
        worker.enablePerPartitionMetrics();
        CompletingRawProducer raw = new CompletingRawProducer(100);
        String name = "producer-topic-i0";
        KafkaProducerWrapper wrapper = new KafkaProducerWrapper(
                raw, "topic", name, 0, new int[]{0, 1}, false);
        setField(worker, "producers", new ArrayList<>(List.of(wrapper)));

        worker.setDataset(DatasetResolver.payloadDataset(99, 0.5, 4, null));
        worker.startLoad(new ProducerWorkAssignment(
                100_000.0, MessageDistributorType.PINNED_PARTITIONS, 2, 1.0));
        assertTrue("producer should send at least 100 messages",
                raw.reachedTarget.await(5, TimeUnit.SECONDS));

        worker.removeProducers(List.of(name));
        var period = worker.getPeriodStats();

        int totalSentAttempts = raw.sendCount.get();
        int expectedTimeouts = totalSentAttempts / 25;
        assertTrue("producer should attempt at least 100 sends", totalSentAttempts >= 100);
        assertEquals("every send attempt must be recorded as success or error",
                totalSentAttempts, period.messagesSent + period.errors);
        assertEquals("timeout error from direct callback must be counted", expectedTimeouts, period.timeoutErrors);
        assertEquals(expectedTimeouts, period.errors);
        assertEquals(period.messagesSent * 100L, period.bytesSent);
        assertEquals("publishLatency recorded for successes and failures",
                totalSentAttempts, period.publishLatency.getTotalCount());
        assertEquals("scheduleLatency recorded for every send",
                totalSentAttempts, period.scheduleLatency.getTotalCount());
        assertTrue("per-partition publish latency recorded",
                period.perPartitionPublishLatency != null && !period.perPartitionPublishLatency.isEmpty());
        worker.close();
    }

    @Test
    public void pauseAndFlushWaitsForInFlightSendBeforeFlushing() throws Exception {
        LocalWorker worker = new LocalWorker(false);
        CountDownLatch sendEntered = new CountDownLatch(1);
        CountDownLatch releaseSend = new CountDownLatch(1);
        CompletingRawProducer raw = new CompletingRawProducer(1, sendEntered, releaseSend);
        KafkaProducerWrapper wrapper = new KafkaProducerWrapper(
                raw, "orders", "producer-orders-i0", 0, new int[0], false);
        setField(worker, "producers", new ArrayList<>(List.of(wrapper)));
        worker.setDataset(DatasetResolver.payloadDataset(32, 0.5, 4, null));

        worker.startLoad(new ProducerWorkAssignment(
                10_000.0, MessageDistributorType.NO_KEY, 1, 1.0));
        assertTrue("producer should enter send", sendEntered.await(5, TimeUnit.SECONDS));

        worker.pauseProducers();
        CompletableFuture<Void> flushFuture = CompletableFuture.runAsync(() -> {
            try {
                worker.flushProducers();
            } catch (Exception e) {
                throw new RuntimeException(e);
            }
        });

        // flushProducers must wait for the in-progress send() to finish and park before flushing.
        Thread.sleep(50);
        assertFalse("flush must not run while producer is still inside send()", flushFuture.isDone());
        assertEquals(0, raw.flushCount.get());

        releaseSend.countDown();
        flushFuture.get(5, TimeUnit.SECONDS);
        assertEquals("producer must be flushed once", 1, raw.flushCount.get());
        int countAfterFlush = raw.sendCount.get();

        // No sends may happen while paused after flush.
        Thread.sleep(100);
        assertEquals("paused producer must not send after flush", countAfterFlush, raw.sendCount.get());

        // Resuming wakes the producer immediately and resumes sending.
        worker.resumeProducers();
        long deadline = System.currentTimeMillis() + 2_000;
        while (raw.sendCount.get() < countAfterFlush + 10 && System.currentTimeMillis() < deadline) {
            Thread.sleep(5);
        }
        assertTrue("resumed producer should continue sending", raw.sendCount.get() >= countAfterFlush + 10);

        worker.stopAll();
        worker.awaitStopComplete(Duration.ofSeconds(5));
        worker.close();
    }

    @Test
    public void pauseUnparksParkedProducerAndStopAllDoesNotLeakExtraSend() throws Exception {
        LocalWorker worker = new LocalWorker(false);
        CompletingRawProducer slow = new CompletingRawProducer(1);
        KafkaProducerWrapper wrapper = new KafkaProducerWrapper(
                slow, "slow", "producer-slow-i0", 0, new int[0], false);
        setField(worker, "producers", new ArrayList<>(List.of(wrapper)));
        worker.setDataset(DatasetResolver.payloadDataset(32, 0.5, 4, null));

        // 0.05 msg/s = 20s between sends; producer immediately parks after first send.
        worker.startLoad(new ProducerWorkAssignment(
                0.05, MessageDistributorType.NO_KEY, 1, 1.0));
        assertTrue("first record should be sent", slow.reachedTarget.await(5, TimeUnit.SECONDS));
        Thread.sleep(50);

        long startMs = System.currentTimeMillis();
        worker.pauseProducers();
        worker.flushProducers();
        long flushElapsedMs = System.currentTimeMillis() - startMs;
        assertTrue("pause + flush should unpark and finish promptly, took " + flushElapsedMs + " ms",
                flushElapsedMs < 2_000);
        assertEquals(1, slow.flushCount.get());
        int countAfterFlush = slow.sendCount.get();

        // stopAll on paused producers must not allow a send to slip through before close.
        long stopStartMs = System.currentTimeMillis();
        worker.stopAll();
        long stopDeadline = stopStartMs + 5_000;
        while (!worker.isStopComplete() && System.currentTimeMillis() < stopDeadline) {
            Thread.sleep(10);
        }
        assertTrue("stopAll must complete", worker.isStopComplete());
        long stopElapsedMs = System.currentTimeMillis() - stopStartMs;
        assertTrue("stopAll should complete promptly without consumer grace sleep, took " + stopElapsedMs + " ms",
                stopElapsedMs < 2_000);
        assertTrue("producer must be closed", slow.closed.get());
        assertEquals("no sends may slip through during stopAll", countAfterFlush, slow.sendCount.get());
        worker.close();
    }

    @Test
    @SuppressWarnings("unchecked")
    public void removeProducersPartitionsInLinearTimeAndIgnoresUnownedNamesWithoutOrphanFlags() throws Exception {
        LocalWorker worker = new LocalWorker(false);
        int total = 1_000;
        List<KafkaProducerWrapper> wrappers = new ArrayList<>(total);
        List<FakeRawProducer> raws = new ArrayList<>(total);
        for (int i = 0; i < total; i++) {
            FakeRawProducer raw = new FakeRawProducer();
            raws.add(raw);
            wrappers.add(new KafkaProducerWrapper(raw, "orders", "producer-orders-i" + i, i, new int[0], false));
        }
        setField(worker, "producers", wrappers);

        // Remove all even-indexed owned producers plus 200 names owned by other workers.
        List<String> toRemove = new ArrayList<>();
        for (int i = 0; i < total; i += 2) {
            toRemove.add("producer-orders-i" + i);
        }
        for (int i = 0; i < 200; i++) {
            toRemove.add("producer-other-worker-i" + i);
        }

        worker.removeProducers(toRemove);

        List<KafkaProducerWrapper> remaining = (List<KafkaProducerWrapper>) getField(worker, "producers");
        assertEquals(total / 2, remaining.size());
        for (int i = 0; i < total; i++) {
            boolean expectedClosed = (i % 2 == 0);
            assertEquals("producer " + i + " close state", expectedClosed, raws.get(i).closed.get());
        }
        for (int i = 0; i < remaining.size(); i++) {
            assertEquals("producer-orders-i" + (i * 2 + 1), remaining.get(i).clientName());
        }

        ConcurrentHashMap<String, AtomicBoolean> stopFlags =
                (ConcurrentHashMap<String, AtomicBoolean>) getField(worker, "producerStopFlags");
        assertTrue("no orphan stop flags should remain for unowned or removed producers", stopFlags.isEmpty());
        worker.close();
    }

    @Test
    @SuppressWarnings("unchecked")
    public void removeConsumersPartitionsWrappersAndConsumerSetInSinglePass() throws Exception {
        LocalWorker worker = new LocalWorker(false);
        int total = 30;
        List<AutoCloseable> wrappers = new ArrayList<>(total);
        List<VirtualConsumer> vcs = new ArrayList<>(total);
        List<AtomicBoolean> closedFlags = new ArrayList<>(total);
        ConsumerCallback noopCallback = new ConsumerCallback() {
            @Override public void messageReceived(int payloadSize, long publishTimestampMillis,
                                                  java.time.Instant deliveryTime,
                                                  java.time.Instant processingStartTime) {}
            @Override public void error() {}
        };
        for (int i = 0; i < total; i++) {
            String name = "consumer-orders-g0-i" + i;
            AtomicBoolean closed = new AtomicBoolean(false);
            closedFlags.add(closed);
            wrappers.add(new KafkaConsumerWrapper(
                    new IdleRawConsumer(closed), new Properties(), noopCallback,
                    "orders", name, 0, 0, 1, List.of(), false, null,
                    DatasetFormat.RAW, ConsumerProcMode.BLOCKING, 0));
            vcs.add(new VirtualConsumer("http://w0:8080", "orders", "g0", i, List.of()));
        }
        setField(worker, "consumers", wrappers);
        setField(worker, "consumerSet", new ConsumerSet(
                vcs, ConsumerType.CONSUMER_GROUP, 0, 0, 1, ConsumerProcMode.BLOCKING, 0));

        List<String> toRemove = new ArrayList<>();
        for (int i = 0; i < total; i += 2) {
            toRemove.add("consumer-orders-g0-i" + i);
        }
        toRemove.add("consumer-not-on-this-worker-i99");

        worker.removeConsumers(toRemove);

        List<AutoCloseable> remaining = (List<AutoCloseable>) getField(worker, "consumers");
        ConsumerSet remainingSet = (ConsumerSet) getField(worker, "consumerSet");
        assertEquals(total / 2, remaining.size());
        assertEquals(total / 2, remainingSet.consumers().size());
        for (int i = 0; i < total; i++) {
            assertEquals("consumer " + i + " close state", i % 2 == 0, closedFlags.get(i).get());
        }
        for (int i = 0; i < remaining.size(); i++) {
            String expectedName = "consumer-orders-g0-i" + (i * 2 + 1);
            assertEquals(expectedName, ((KafkaConsumerWrapper) remaining.get(i)).getName());
            assertEquals(expectedName, remainingSet.consumers().get(i).name());
        }

        worker.stopAll();
        worker.awaitStopComplete(Duration.ofSeconds(5));
        worker.close();
    }

    private static Object getField(Object target, String fieldName) throws Exception {
        Field f = target.getClass().getDeclaredField(fieldName);
        f.setAccessible(true);
        return f.get(target);
    }

    private static final class IdleRawConsumer implements RawConsumer<String, Object> {
        private final AtomicBoolean closed;

        IdleRawConsumer(AtomicBoolean closed) {
            this.closed = closed;
        }

        @Override public void subscribe(Collection<String> topics, ConsumerRebalanceListener listener) {}
        @Override public void assign(Collection<TopicPartition> partitions) {}
        @Override public ConsumerRecords<String, Object> poll(Duration timeout) {
            try { Thread.sleep(20); } catch (InterruptedException e) { Thread.currentThread().interrupt(); }
            return ConsumerRecords.empty();
        }
        @Override public void commitSync(Map<TopicPartition, OffsetAndMetadata> offsets, Duration timeout) {}
        @Override public void commitAsync(Map<TopicPartition, OffsetAndMetadata> offsets, OffsetCommitCallback cb) {}
        @Override public Map<MetricName, ? extends Metric> metrics() { return Map.of(); }
        @Override public void wakeup() {}
        @Override public void close() { closed.set(true); }
    }

    private static long registerProducerInstance(LocalWorker worker, String name) throws Exception {
        Method m = LocalWorker.class.getDeclaredMethod("registerProducerInstance", String.class);
        m.setAccessible(true);
        return (Long) m.invoke(worker, name);
    }

    private static void recordProducerFailureIfCurrent(LocalWorker worker, String name,
                                                       long generation, Throwable failure)
            throws Exception {
        Method m = LocalWorker.class.getDeclaredMethod(
                "recordProducerFailureIfCurrent",
                String.class, long.class, String.class, Throwable.class);
        m.setAccessible(true);
        m.invoke(worker, name, generation, "topic", failure);
    }

    private static void setField(Object target, String fieldName, Object value) throws Exception {
        Field f = target.getClass().getDeclaredField(fieldName);
        f.setAccessible(true);
        f.set(target, value);
    }

    private static class FakeRawProducer implements RawProducer<String, Object> {
        final CountDownLatch firstSend = new CountDownLatch(1);
        final AtomicInteger sendCount = new AtomicInteger(0);
        final AtomicBoolean closed = new AtomicBoolean(false);
        final AtomicBoolean sendAfterClose = new AtomicBoolean(false);

        @Override
        public Future<RecordMetadata> send(ProducerRecord<String, Object> record, Callback callback) {
            if (closed.get()) {
                sendAfterClose.set(true);
                throw new IllegalStateException("Cannot perform operation after producer has been closed");
            }
            sendCount.incrementAndGet();
            firstSend.countDown();
            return new CompletableFuture<>();
        }

        @Override public void flush() {}
        @Override public void initTransactions() {}
        @Override public void beginTransaction() {}
        @Override public void commitTransaction() {}
        @Override public void abortTransaction() {}
        @Override public Map<MetricName, ? extends Metric> metrics() { return Map.of(); }
        @Override public void close() { closed.set(true); }
    }

    /** Completes sends via Kafka's Callback (failing every 25th send with TimeoutException), with optional gating. */
    private static class CompletingRawProducer implements RawProducer<String, Object> {
        final CountDownLatch reachedTarget;
        final AtomicInteger sendCount = new AtomicInteger(0);
        final AtomicInteger flushCount = new AtomicInteger(0);
        final AtomicBoolean closed = new AtomicBoolean(false);
        private final CountDownLatch sendEntered;
        private final CountDownLatch releaseSend;

        CompletingRawProducer(int target) {
            this(target, null, null);
        }

        CompletingRawProducer(int target, CountDownLatch sendEntered, CountDownLatch releaseSend) {
            this.reachedTarget = new CountDownLatch(target);
            this.sendEntered = sendEntered;
            this.releaseSend = releaseSend;
        }

        @Override
        public Future<RecordMetadata> send(ProducerRecord<String, Object> record, Callback callback) {
            int n = sendCount.incrementAndGet();
            if (n == 1 && sendEntered != null && releaseSend != null) {
                sendEntered.countDown();
                try {
                    releaseSend.await(5, TimeUnit.SECONDS);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }
            if (callback != null) {
                if (n % 25 == 0) {
                    callback.onCompletion(null, new org.apache.kafka.common.errors.TimeoutException("synthetic"));
                } else {
                    int p = record.partition() != null ? record.partition() : 0;
                    var tp = new org.apache.kafka.common.TopicPartition(record.topic(), p);
                    callback.onCompletion(new RecordMetadata(tp, 0, n, System.currentTimeMillis(), 0,
                            RecordValues.sizeOf(record.value())), null);
                }
            }
            reachedTarget.countDown();
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public void flush() {
            flushCount.incrementAndGet();
        }

        @Override public void initTransactions() {}
        @Override public void beginTransaction() {}
        @Override public void commitTransaction() {}
        @Override public void abortTransaction() {}
        @Override public Map<MetricName, ? extends Metric> metrics() { return Map.of(); }
        @Override public void close() { closed.set(true); }
    }
}
