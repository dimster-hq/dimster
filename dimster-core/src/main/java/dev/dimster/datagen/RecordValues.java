package dev.dimster.datagen;

import dev.dimster.datagen.encoded.EncodedHeader;
import dev.dimster.datagen.row.DatasetRow;
import dev.dimster.datagen.spec.DatasetFormat;

import java.nio.ByteBuffer;

/**
 * What producers and consumers need from a record value, whether it is
 * encoded bytes ({@code byte[]} or zero-copy {@link ByteBuffer}) or a
 * {@link DatasetRow} (AVRO or JSON records a consumer decoded): its message
 * type, its header for correctness checking, and its size for byte rates.
 */
public final class RecordValues {

    private RecordValues() {
    }

    /**
     * The {@code MessageType} marker of a record value (the header's first
     * byte), or -1 when the value is empty or malformed. Cheap enough for
     * every record.
     */
    public static int typeOf(DatasetFormat format, Object value) {
        if (value instanceof DatasetRow row) {
            return row.type();
        }
        if (value instanceof ByteBuffer buf) {
            return EncodedHeader.typeOfBuffer(format, buf);
        }
        return EncodedHeader.typeOf(format, (byte[]) value);
    }

    /**
     * The record's header bytes, for decoding type-specific fields. May return
     * a longer array whose leading bytes are the header (RAW), or an empty one
     * when the value is malformed.
     */
    public static byte[] header(DatasetFormat format, Object value) {
        if (value instanceof DatasetRow row) {
            return row.header();
        }
        if (value instanceof ByteBuffer buf) {
            return EncodedHeader.headerFromBuffer(format, buf);
        }
        return EncodedHeader.header(format, (byte[]) value);
    }

    /**
     * The size Dimster reports for a record value in its byte rates: the
     * encoded length, or a row's {@link DatasetRow#encodedSize}.
     */
    public static int sizeOf(Object value) {
        if (value instanceof DatasetRow row) {
            return row.encodedSize();
        }
        if (value instanceof ByteBuffer buf) {
            return buf.remaining();
        }
        return value == null ? 0 : ((byte[]) value).length;
    }
}
