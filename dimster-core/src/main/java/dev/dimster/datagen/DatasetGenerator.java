package dev.dimster.datagen;

import dev.dimster.MessageType;
import dev.dimster.datagen.generate.RankSampler;
import dev.dimster.datagen.generate.ValueGenerator;
import dev.dimster.datagen.spec.DatasetFormat;
import dev.dimster.datagen.spec.FieldSpec;
import dev.dimster.datagen.spec.ResolvedDataset;

import java.util.SplittableRandom;

/**
 * The worker-side entry point for generating a dataset's records: built once
 * per worker when a test point's {@link ResolvedDataset} arrives, then asked
 * for one {@link RecordGenerator} per producer thread.
 *
 * <p>It puts the two layers together: a {@link ValueGenerator}, which
 * generates field values and knows nothing about formats, and the record
 * generators, which turn each record's values into what the producer sends.
 * Thread-safe; per-thread state lives in the record generators.
 */
public final class DatasetGenerator {

    private final ResolvedDataset dataset;
    private final ValueGenerator values;
    /** Whole records of the payload dataset, shared by all producers; null for other datasets. */
    private final PrebuiltRecords prebuilt;

    public DatasetGenerator(ResolvedDataset dataset) {
        this.dataset = dataset;
        this.values = new ValueGenerator(dataset);
        this.prebuilt = PrebuiltRecords.applies(dataset) ? new PrebuiltRecords(dataset, values) : null;
    }

    public ResolvedDataset dataset() {
        return dataset;
    }

    /**
     * The record generator of one producer thread, for the dataset's format.
     *
     * @param producerName the producer's stable name, unique across the test;
     *                     seeds the producer's random stream
     * @param producerIdx  the producer's index within its topic, unique per
     *                     topic across workers; makes SEQUENCE values unique
     *                     within a topic
     */
    public RecordGenerator newRecordGenerator(String producerName, int producerIdx) {
        return newEncodedGenerator(producerName, producerIdx);
    }

    /** An encoded record generator; the dataset's format must be encoded as bytes. */
    public EncodedRecordGenerator newEncodedGenerator(String producerName, int producerIdx) {
        return new EncodedRecordGenerator(dataset, values.newStream(producerName, producerIdx), prebuilt);
    }

    /**
     * A row generator, whatever the dataset's format. With the same producer
     * name and index it generates the same values as the encoded generator.
     */
    public RowRecordGenerator newRowGenerator(String producerName, int producerIdx) {
        return new RowRecordGenerator(dataset, values.newStream(producerName, producerIdx));
    }

    /**
     * Average size of a normal record ({@link RecordValues#sizeOf}),
     * estimated from {@code rows} generated records. Engines and results that
     * convert message counts to bytes use this as the test point's message
     * size when a dataset is set.
     */
    public static int estimateAverageRecordSize(ResolvedDataset dataset, int rows) {
        RecordGenerator gen = new DatasetGenerator(dataset).newRecordGenerator("size-estimate", 0);
        byte[] header = {MessageType.NORMAL};
        long total = 0;
        for (int i = 0; i < rows; i++) {
            total += RecordValues.sizeOf(gen.next(header));
        }
        return (int) Math.max(1, Math.round((double) total / rows));
    }

    /**
     * The payload dataset's normal records, so that the default path sends
     * prebuilt arrays as the old payload pool did, with no per-record
     * allocation or copying. A normal record is the NORMAL header byte
     * followed by a payload, so it depends only on the payload's rank: every
     * record is built once, up front, and shared by all producer threads.
     * Normal records are nearly all the traffic; probes (a handful per test
     * point) and correctness records (whose header differs per record) are
     * encoded per row.
     *
     * <p>Records are shared and must never be modified; Kafka producers only
     * read them. The array is fully built before the generator is published
     * to producer threads.
     */
    static final class PrebuiltRecords {
        /** Indexed by rank: {@code {NORMAL, payload(rank)...}}. */
        private final byte[][] records;
        private final RankSampler ranks;

        PrebuiltRecords(ResolvedDataset dataset, ValueGenerator values) {
            byte[][] payloads = values.allBytesValues(0);
            records = new byte[payloads.length][];
            for (int rank = 0; rank < records.length; rank++) {
                byte[] record = new byte[payloads[rank].length + 1];
                record[0] = MessageType.NORMAL;
                System.arraycopy(payloads[rank], 0, record, 1, payloads[rank].length);
                records[rank] = record;
            }
            // Reuse ValueGenerator's prebuilt RankSampler instead of rebuilding an identical alias table.
            ranks = values.rankSampler(0);
        }

        /**
         * Only the payload dataset's shape qualifies: RAW, one non-null BYTES
         * field with a cacheable number of values and no run lengths (a
         * held value would need per-producer state).
         */
        static boolean applies(ResolvedDataset dataset) {
            if (dataset.format() != DatasetFormat.RAW || dataset.fields().size() != 1) {
                return false;
            }
            ResolvedDataset.Field c = dataset.fields().get(0);
            return c.type() == FieldSpec.Type.BYTES && c.categorical() && !c.nullable()
                    && c.runLength() == 1 && ValueGenerator.cacheable(c);
        }

        /** A normal record with a payload sampled from the producer's random stream. */
        byte[] next(SplittableRandom rnd) {
            return records[(int) ranks.next(rnd)];
        }
    }
}
