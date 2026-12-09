package dev.dimster.engines.correctness;

import java.nio.ByteBuffer;
import java.time.Instant;

import dev.dimster.datagen.RecordValues;
import dev.dimster.datagen.spec.DatasetFormat;
import dev.dimster.kafka.ConsumerCallback;
import dev.dimster.stats.StatsCollector;

/**
 * ConsumerCallback wrapper that delegates performance stats to StatsCollector
 * and correctness tracking to ModelChecker.
 */
public class CorrectnessTracker implements ConsumerCallback {

    private final StatsCollector stats;
    private final ModelChecker checker;

    public CorrectnessTracker(StatsCollector stats, ModelChecker checker) {
        this.stats = stats;
        this.checker = checker;
    }

    @Override
    public void messageReceived(Object payload, DatasetFormat format, String topic, int partition,
                                long publishTimestampMillis, Instant deliveryTime, Instant processingStartTime) {
        stats.messageReceived(payload, format, topic, partition, publishTimestampMillis, deliveryTime, processingStartTime);

        // The correctness fields live in Dimster's header, which the record
        // format locates (the leading bytes for RAW, the _dimster field otherwise).
        // RAW ByteBuffer decodes straight from the buffer with zero copy.
        var msg = (format == DatasetFormat.RAW && payload instanceof ByteBuffer buf)
                ? CorrectnessPayload.decodeBuffer(buf)
                : CorrectnessPayload.decode(RecordValues.header(format, payload));
        if (msg.producerId() >= 0) {
            checker.messageReceived(msg.producerId(), msg.sequence(), topic, partition, msg.crcValid());
        }
    }

    @Override
    public void flinkRecordReceived(Object payload, DatasetFormat format, long publishTimestampMillis,
                                    long flinkEmitMicros, Instant processingStartTime) {
        stats.flinkRecordReceived(payload, format, publishTimestampMillis, flinkEmitMicros, processingStartTime);
    }

    @Override
    public void messageReceived(int payloadSize, long publishTimestampMillis, Instant deliveryTime, Instant processingStartTime) {
        stats.messageReceived(payloadSize, publishTimestampMillis, deliveryTime, processingStartTime);
    }

    @Override
    public void error() {
        stats.error();
    }

    @Override
    public void pollCompleted(int messageCount) {
        stats.pollCompleted(messageCount);
    }

    @Override
    public void commitSyncCompleted(long latencyMicros) {
        stats.commitSyncCompleted(latencyMicros);
    }

    @Override
    public void commitAsyncCompleted() {
        stats.commitAsyncCompleted();
    }

    @Override
    public void processingTimeCompleted(long latencyMicros) {
        stats.processingTimeCompleted(latencyMicros);
    }

    @Override
    public void batchReceived(String consumerName, int messageCount) {
        stats.batchReceived(consumerName, messageCount);
    }

    @Override
    public void partitionsAssigned(int partitionCount) {
        stats.partitionsAssigned(partitionCount);
    }

    @Override
    public void partitionsRevoked(int partitionCount) {
        stats.partitionsRevoked(partitionCount);
    }

    public StatsCollector stats() {
        return stats;
    }

    public ModelChecker checker() {
        return checker;
    }
}
