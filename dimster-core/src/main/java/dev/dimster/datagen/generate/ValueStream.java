package dev.dimster.datagen.generate;

import java.util.SplittableRandom;

/**
 * Generates the values of one producer thread's records.
 *
 * <p>Each call to {@link #next} generates one record: the given Dimster
 * header, then one value per field, streamed into a {@link FieldSink}. The
 * producer's random stream is seeded from the dataset seed and the producer
 * name, so a run is reproducible, while rank-to-value mappings are shared by
 * all producers (see {@link ValueGenerator}).
 *
 * <p>Not thread-safe: the producer loop owns one instance per producer thread.
 */
public final class ValueStream {

    private final SplittableRandom rnd;
    private final FieldGenerator[] fields;
    private final int keyField;

    ValueStream(long seed, FieldGenerator[] fields, int keyField) {
        this.rnd = new SplittableRandom(seed);
        this.fields = fields;
        this.keyField = keyField;
    }

    /** Generates the next record into {@code out}. */
    public void next(byte[] header, FieldSink out) {
        out.begin(header);
        for (FieldGenerator f : fields) {
            f.next(rnd, out);
        }
    }

    /**
     * The key-field value of the record last generated, or null when the
     * dataset has no key field or the value was null.
     */
    public String key() {
        return keyField >= 0 ? fields[keyField].lastKey() : null;
    }

    /** The producer's random stream, for samplers that sit beside the fields (prebuilt payloads). */
    public SplittableRandom random() {
        return rnd;
    }
}
