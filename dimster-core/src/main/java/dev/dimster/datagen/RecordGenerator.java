package dev.dimster.datagen;

/**
 * Generates the record values one producer thread gives the Kafka client:
 * the dataset's generated values in the form its format calls for, encoded
 * bytes ({@link EncodedRecordGenerator}) or rows
 * ({@link RowRecordGenerator}). Made by {@link DatasetGenerator}.
 *
 * <p>Not thread-safe: the producer loop owns one instance per producer thread.
 */
public interface RecordGenerator {

    /**
     * Generates the next record with the given {@code _dimster} header and
     * returns its value: a {@code byte[]} or a
     * {@link dev.dimster.datagen.row.DatasetRow}.
     */
    Object next(byte[] header);

    /**
     * The key-field value of the record last generated, or null when the
     * dataset has no key field or the value was null.
     */
    String key();
}
