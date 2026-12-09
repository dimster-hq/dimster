package dev.dimster.datagen.generate;

/**
 * Receives one record's values at a time, as a {@link ValueStream} generates
 * them: {@link #begin} with the Dimster header, then one write call per field
 * in schema order. Generation knows nothing about formats; what a record
 * becomes depends on the sink: the encoders in {@code datagen.encoded} build
 * {@code byte[]}, and {@code datagen.row.RowBuilder} builds a row. Decoders
 * stream decoded records into a sink the same way.
 *
 * <p>Sinks track which field they are on, so they know each field's name
 * (JSON) and whether it is nullable (Avro unions). Implementations are not
 * thread-safe; each producer thread owns its own.
 */
public interface FieldSink {

    /** Starts a record whose {@code _dimster} field holds {@code header}. */
    void begin(byte[] header);

    /** Writes null for the current field, which must be nullable. */
    void writeNull();

    void writeLong(long value);

    void writeInt(int value);

    void writeDouble(double value);

    void writeBoolean(boolean value);

    /** Writes a string given as UTF-8 bytes. */
    void writeString(byte[] utf8);

    /** Writes opaque bytes. */
    void writeBytes(byte[] bytes);
}
