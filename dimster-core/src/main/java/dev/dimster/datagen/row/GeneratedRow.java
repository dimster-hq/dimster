package dev.dimster.datagen.row;

import dev.dimster.datagen.spec.ResolvedDataset;

/**
 * A complete {@link DatasetRow} holding its values in primitive arrays, with no
 * boxing: integral, timestamp, double (as raw bits) and boolean (0/1) values in
 * one {@code long[]}, string and bytes values in a {@code byte[][]}, indexed by
 * field. Built by {@link RowBuilder}, so generators and decoders fill it
 * through the same {@code FieldSink} calls that encoders receive. Every field
 * is present.
 *
 * <p>Immutable once built; safe to hand to the Kafka producer.
 */
public final class GeneratedRow implements DatasetRow {

    private final ResolvedDataset dataset;
    final byte[] header;
    final long[] fixed;
    final byte[][] variable;
    final boolean[] nulls;
    int encodedSize;

    GeneratedRow(ResolvedDataset dataset, byte[] header) {
        int n = dataset.fields().size();
        this.dataset = dataset;
        this.header = header;
        this.fixed = new long[n];
        this.variable = new byte[n][];
        this.nulls = new boolean[n];
    }

    @Override
    public ResolvedDataset dataset() {
        return dataset;
    }

    @Override
    public byte[] header() {
        return header;
    }

    @Override
    public boolean isPresent(int field) {
        return true;
    }

    @Override
    public boolean isNull(int field) {
        return nulls[field];
    }

    @Override
    public long getLong(int field) {
        return fixed[field];
    }

    @Override
    public double getDouble(int field) {
        return Double.longBitsToDouble(fixed[field]);
    }

    @Override
    public boolean getBoolean(int field) {
        return fixed[field] != 0;
    }

    @Override
    public byte[] getBytes(int field) {
        return variable[field];
    }

    @Override
    public int encodedSize() {
        return encodedSize;
    }
}
