package dev.dimster.datagen.encoded;

import dev.dimster.datagen.generate.FieldSink;
import dev.dimster.datagen.spec.ResolvedDataset;

/**
 * A {@link FieldSink} that encodes each record as bytes in its dataset's
 * format: the producer sends the bytes to Kafka as an opaque value.
 *
 * <p>Implementations reuse an internal buffer and are not thread-safe; each
 * producer thread owns one. {@link #finish} returns a fresh array because the
 * Kafka producer keeps a reference to the value until the send completes.
 */
public interface ByteEncoder extends FieldSink {

    /** Ends the record and returns its encoded bytes. */
    byte[] finish();

    /** An encoder for records of {@code dataset}. */
    static ByteEncoder of(ResolvedDataset dataset) {
        return switch (dataset.format()) {
            case RAW -> new RawEncoder();
            case AVRO -> new AvroEncoder(dataset);
            case JSON -> new JsonEncoder(dataset);
        };
    }
}
