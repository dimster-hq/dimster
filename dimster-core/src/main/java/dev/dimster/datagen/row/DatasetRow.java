package dev.dimster.datagen.row;

import dev.dimster.datagen.generate.FieldSink;
import dev.dimster.datagen.spec.ResolvedDataset;

/**
 * A dataset record as an object rather than encoded bytes: the {@code _dimster}
 * header plus one value per field of {@link #dataset()}.
 *
 * <p>Consumers of AVRO and JSON datasets decode the bytes they receive into
 * rows when {@code dimster.decode} is on.
 *
 * <p>{@link GeneratedRow} (built by {@link RowBuilder}, from generated or
 * decoded values) is the standard implementation. Fields not present in a
 * row report {@link #isPresent} as false.
 *
 * <p>Value accessors follow the field type: {@link #getLong} for LONG, INT,
 * SEQUENCE and TIMESTAMP; {@link #getDouble} for DOUBLE; {@link #getBoolean}
 * for BOOLEAN; {@link #getBytes} (UTF-8 for strings) for STRING and BYTES. They
 * must not be called for null or absent values.
 */
public interface DatasetRow {

    ResolvedDataset dataset();

    /** The {@code _dimster} header; its first byte is the MessageType. */
    byte[] header();

    /** The MessageType marker, or -1 for an empty header. */
    default int type() {
        byte[] header = header();
        return header.length > 0 ? header[0] : -1;
    }

    /** False when the field was not read (projected away by the consumer). */
    boolean isPresent(int field);

    boolean isNull(int field);

    long getLong(int field);

    double getDouble(int field);

    boolean getBoolean(int field);

    /** UTF-8 for STRING fields. The caller must not modify the array. */
    byte[] getBytes(int field);

    /**
     * The size Dimster reports for the row in its byte rates: the length of
     * the bytes it was decoded from, else its size as an Avro record of its
     * present fields ({@link RowSize}), so results compare logical bytes
     * (wire bytes come from client and broker metrics).
     */
    int encodedSize();

    /**
     * Replays the row into {@code out}: the header, then every field in
     * schema order. All fields must be present.
     */
    default void writeTo(FieldSink out) {
        out.begin(header());
        for (int i = 0; i < dataset().fields().size(); i++) {
            writeField(this, i, out);
        }
    }

    /** Writes field {@code i} of {@code row}, which must be present, into {@code out}. */
    static void writeField(DatasetRow row, int i, FieldSink out) {
        if (!row.isPresent(i)) {
            throw new IllegalStateException("field " + row.dataset().fields().get(i).name() + " was not read");
        }
        if (row.isNull(i)) {
            out.writeNull();
            return;
        }
        switch (row.dataset().fields().get(i).type()) {
            case LONG, SEQUENCE, TIMESTAMP -> out.writeLong(row.getLong(i));
            case INT -> out.writeInt((int) row.getLong(i));
            case DOUBLE -> out.writeDouble(row.getDouble(i));
            case BOOLEAN -> out.writeBoolean(row.getBoolean(i));
            case STRING -> out.writeString(row.getBytes(i));
            case BYTES -> out.writeBytes(row.getBytes(i));
        }
    }
}
