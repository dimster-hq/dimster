package dev.dimster.datagen.row;

import dev.dimster.datagen.spec.ResolvedDataset;

/**
 * Sizes of values in Avro binary encoding, so that a {@link DatasetRow} can
 * report a logical size without being encoded.
 */
public final class RowSize {

    private RowSize() {
    }

    /** Bytes of a zig-zag varint (Avro int and long). */
    public static int varLong(long value) {
        long n = (value << 1) ^ (value >> 63);
        if ((n & ~0x7FL) == 0) {
            return 1;
        }
        return (63 - Long.numberOfLeadingZeros(n)) / 7 + 1;
    }

    /** Bytes of a length-prefixed bytes or string value. */
    public static int bytes(int length) {
        return varLong(length) + length;
    }

    /**
     * Bytes of a non-null value of {@code field}, including the union branch
     * index of nullable fields (one byte).
     */
    public static int value(ResolvedDataset.Field field, DatasetRow row, int i) {
        int size = field.nullable() ? 1 : 0;
        return size + switch (field.type()) {
            case LONG, SEQUENCE, TIMESTAMP, INT -> varLong(row.getLong(i));
            case DOUBLE -> 8;
            case BOOLEAN -> 1;
            case STRING, BYTES -> bytes(row.getBytes(i).length);
        };
    }

    /** The Avro record size of the row's header and present fields. */
    public static int row(DatasetRow row) {
        int size = bytes(row.header().length);
        var fields = row.dataset().fields();
        for (int i = 0; i < fields.size(); i++) {
            if (!row.isPresent(i)) {
                continue;
            }
            // A null is just the union branch index.
            size += row.isNull(i) ? 1 : value(fields.get(i), row, i);
        }
        return size;
    }
}
