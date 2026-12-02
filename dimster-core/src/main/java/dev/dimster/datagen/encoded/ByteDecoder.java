package dev.dimster.datagen.encoded;

import dev.dimster.datagen.generate.FieldSink;
import dev.dimster.datagen.spec.ResolvedDataset;

/**
 * Decodes AVRO and JSON records, the inverse of their {@link ByteEncoder}s,
 * by streaming each record's header and fields into a {@link FieldSink}:
 * consumers decode into rows, and the record printer decodes Avro into JSON.
 */
public final class ByteDecoder {

    private ByteDecoder() {
    }

    /**
     * Decodes {@code value} as a record of {@code dataset} into {@code out}.
     *
     * @throws IllegalArgumentException if the bytes are not such a record, or
     *                                  the dataset's format has no decoder
     */
    public static void decode(ResolvedDataset dataset, byte[] value, FieldSink out) {
        switch (dataset.format()) {
            case AVRO -> AvroDecoder.decode(value, dataset, out);
            case JSON -> JsonDecoder.decode(value, dataset, out);
            default -> throw new IllegalArgumentException(dataset.format() + " records cannot be decoded");
        }
    }
}
