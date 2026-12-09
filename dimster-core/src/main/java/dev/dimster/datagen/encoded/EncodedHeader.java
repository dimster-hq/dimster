package dev.dimster.datagen.encoded;

import dev.dimster.datagen.spec.DatasetFormat;

import java.nio.ByteBuffer;
import java.util.Arrays;

/**
 * Finds Dimster's {@code _dimster} header in an encoded record without
 * decoding the rest of it. Every record starts with the header, whose first
 * byte is the {@code MessageType} marker, followed by type-specific fields
 * (for example the correctness producer id, sequence and CRC). Where the
 * header sits depends on the format:
 * <ul>
 *   <li>RAW (the payload dataset): the leading bytes of the value, followed
 *       by the payload bytes with no framing.</li>
 *   <li>AVRO: the first field, a length-prefixed {@code bytes}; headers are
 *       at most 26 bytes, so the length is always one varint byte and the
 *       type is at offset 1.</li>
 *   <li>JSON: the first member, {@code "_dimster":"<hex>"}, so the type is
 *       two hex characters at a fixed offset.</li>
 * </ul>
 * Cheap enough for every consumed record.
 */
public final class EncodedHeader {

    private EncodedHeader() {
    }

    /** The MessageType marker of an encoded record, or -1 when it is empty or malformed. */
    public static int typeOf(DatasetFormat format, byte[] value) {
        return switch (format) {
            case RAW -> value != null && value.length > 0 ? value[0] : -1;
            // value[0] is the zig-zag varint length of the header bytes; a
            // header of at least one byte means value[0] >= 2.
            case AVRO -> value != null && value.length > 1 && value[0] >= 2 ? value[1] : -1;
            case JSON -> jsonType(value);
        };
    }

    /**
     * The header bytes of an encoded record. May return a longer array whose
     * leading bytes are the header (RAW), or an empty one when the value is
     * malformed.
     */
    public static byte[] header(DatasetFormat format, byte[] value) {
        return switch (format) {
            // The header decoders read fixed layouts from offset 0 and ignore
            // the trailing payload, so the value itself serves as the header.
            case RAW -> value;
            case AVRO -> avroHeader(value);
            case JSON -> jsonHeader(value);
        };
    }

    private static byte[] avroHeader(byte[] value) {
        if (value == null || value.length < 2 || value[0] < 2 || (value[0] & 1) != 0) {
            return new byte[0];
        }
        int len = value[0] >> 1;
        return len + 1 <= value.length ? Arrays.copyOfRange(value, 1, 1 + len) : new byte[0];
    }

    private static int jsonType(byte[] value) {
        int i = JsonEncoder.HEADER_PREFIX.length;
        if (value == null || value.length < i + 2) {
            return -1;
        }
        int hi = hexValue(value[i]);
        int lo = hexValue(value[i + 1]);
        return hi < 0 || lo < 0 ? -1 : (byte) ((hi << 4) | lo);
    }

    private static byte[] jsonHeader(byte[] value) {
        int start = JsonEncoder.HEADER_PREFIX.length;
        if (value == null || value.length < start) {
            return new byte[0];
        }
        int end = start;
        while (end < value.length && value[end] != '"') {
            end++;
        }
        int len = (end - start) / 2;
        byte[] header = new byte[len];
        for (int i = 0; i < len; i++) {
            int hi = hexValue(value[start + 2 * i]);
            int lo = hexValue(value[start + 2 * i + 1]);
            if (hi < 0 || lo < 0) {
                return new byte[0];
            }
            header[i] = (byte) ((hi << 4) | lo);
        }
        return header;
    }

    /**
     * Zero-copy {@link ByteBuffer} variant of {@link #typeOf(DatasetFormat, byte[])}
     * that reads relative to {@code value.position()} without mutating buffer cursors.
     */
    public static int typeOfBuffer(DatasetFormat format, ByteBuffer value) {
        if (value == null) {
            return -1;
        }
        int pos = value.position();
        int rem = value.remaining();
        return switch (format) {
            case RAW -> rem > 0 ? value.get(pos) : -1;
            case AVRO -> rem > 1 && value.get(pos) >= 2 ? value.get(pos + 1) : -1;
            case JSON -> jsonTypeBuffer(value, pos, rem);
        };
    }

    /**
     * Zero-copy {@link ByteBuffer} variant of {@link #header(DatasetFormat, byte[])}
     * that reads relative to {@code value.position()} without mutating buffer cursors.
     */
    public static byte[] headerFromBuffer(DatasetFormat format, ByteBuffer value) {
        if (value == null) {
            return new byte[0];
        }
        int pos = value.position();
        int rem = value.remaining();
        return switch (format) {
            case RAW -> toByteArray(value);
            case AVRO -> avroHeaderBuffer(value, pos, rem);
            case JSON -> jsonHeaderBuffer(value, pos, rem);
        };
    }

    /** Copies the remaining bytes of {@code value} into a new {@code byte[]} without mutating cursors. */
    public static byte[] toByteArray(ByteBuffer value) {
        if (value == null) {
            return null;
        }
        int rem = value.remaining();
        byte[] out = new byte[rem];
        value.get(value.position(), out, 0, rem);
        return out;
    }

    private static byte[] avroHeaderBuffer(ByteBuffer value, int pos, int rem) {
        if (rem < 2) {
            return new byte[0];
        }
        byte first = value.get(pos);
        if (first < 2 || (first & 1) != 0) {
            return new byte[0];
        }
        int len = first >> 1;
        if (len + 1 > rem) {
            return new byte[0];
        }
        byte[] out = new byte[len];
        value.get(pos + 1, out, 0, len);
        return out;
    }

    private static int jsonTypeBuffer(ByteBuffer value, int pos, int rem) {
        int i = JsonEncoder.HEADER_PREFIX.length;
        if (rem < i + 2) {
            return -1;
        }
        int hi = hexValue(value.get(pos + i));
        int lo = hexValue(value.get(pos + i + 1));
        return hi < 0 || lo < 0 ? -1 : (byte) ((hi << 4) | lo);
    }

    private static byte[] jsonHeaderBuffer(ByteBuffer value, int pos, int rem) {
        int start = JsonEncoder.HEADER_PREFIX.length;
        if (rem < start) {
            return new byte[0];
        }
        int end = start;
        while (end < rem && value.get(pos + end) != '"') {
            end++;
        }
        int len = (end - start) / 2;
        byte[] header = new byte[len];
        for (int i = 0; i < len; i++) {
            int hi = hexValue(value.get(pos + start + 2 * i));
            int lo = hexValue(value.get(pos + start + 2 * i + 1));
            if (hi < 0 || lo < 0) {
                return new byte[0];
            }
            header[i] = (byte) ((hi << 4) | lo);
        }
        return header;
    }

    private static int hexValue(byte b) {
        if (b >= '0' && b <= '9') return b - '0';
        if (b >= 'a' && b <= 'f') return b - 'a' + 10;
        return -1;
    }
}
