package dev.dimster.datagen;

import dev.dimster.MessageType;
import dev.dimster.datagen.encoded.ByteEncoder;
import dev.dimster.datagen.generate.ValueStream;
import dev.dimster.datagen.spec.ResolvedDataset;

/**
 * Generates records encoded as bytes in the dataset's format (AVRO, JSON, or
 * RAW for the payload dataset), which producers send as opaque values.
 *
 * <p>For the payload dataset, normal records come from
 * {@link DatasetGenerator.PrebuiltRecords}: shared arrays that callers must
 * not modify.
 */
public final class EncodedRecordGenerator implements RecordGenerator {

    private final ValueStream values;
    private final ByteEncoder encoder;
    /** The payload dataset's prebuilt normal records, or null. */
    private final DatasetGenerator.PrebuiltRecords prebuilt;

    EncodedRecordGenerator(ResolvedDataset dataset, ValueStream values, DatasetGenerator.PrebuiltRecords prebuilt) {
        this.values = values;
        this.encoder = ByteEncoder.of(dataset);
        this.prebuilt = prebuilt;
    }

    /**
     * Generates the next record and returns its bytes. The array may be
     * shared (see the class comment) and must not be modified.
     */
    @Override
    public byte[] next(byte[] header) {
        if (prebuilt != null && header.length == 1 && header[0] == MessageType.NORMAL) {
            return prebuilt.next(values.random());
        }
        values.next(header, encoder);
        return encoder.finish();
    }

    @Override
    public String key() {
        return values.key();
    }
}
