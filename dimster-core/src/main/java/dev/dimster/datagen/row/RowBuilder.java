package dev.dimster.datagen.row;

import dev.dimster.datagen.generate.FieldSink;
import dev.dimster.datagen.spec.ResolvedDataset;

/**
 * A {@link FieldSink} that captures a record as a {@link GeneratedRow},
 * tracking the row's Avro-encoded size as it goes. Generated values and
 * decoded records are streamed into it, so rows are filled exactly as records
 * are encoded. Not thread-safe; reusable across records.
 */
public final class RowBuilder implements FieldSink {

    private final ResolvedDataset dataset;
    private final boolean[] nullable;
    private GeneratedRow row;
    private int field;
    private int size;

    public RowBuilder(ResolvedDataset dataset) {
        this.dataset = dataset;
        this.nullable = new boolean[dataset.fields().size()];
        for (int i = 0; i < nullable.length; i++) {
            nullable[i] = dataset.fields().get(i).nullable();
        }
    }

    @Override
    public void begin(byte[] header) {
        row = new GeneratedRow(dataset, header);
        field = 0;
        size = RowSize.bytes(header.length);
    }

    @Override
    public void writeNull() {
        if (!nullable[field]) {
            throw new IllegalStateException("field " + field + " is not nullable");
        }
        row.nulls[field++] = true;
        size += 1;
    }

    @Override
    public void writeLong(long value) {
        size += RowSize.varLong(value);
        setFixed(value);
    }

    @Override
    public void writeInt(int value) {
        writeLong(value);
    }

    @Override
    public void writeDouble(double value) {
        size += 8;
        setFixed(Double.doubleToRawLongBits(value));
    }

    @Override
    public void writeBoolean(boolean value) {
        size += 1;
        setFixed(value ? 1 : 0);
    }

    @Override
    public void writeString(byte[] utf8) {
        writeBytes(utf8);
    }

    @Override
    public void writeBytes(byte[] bytes) {
        size += RowSize.bytes(bytes.length) + unionBranch();
        row.variable[field++] = bytes;
    }

    /** Ends the record and returns it, sized as an Avro record. */
    public GeneratedRow finishRow() {
        return finishRow(-1);
    }

    /**
     * Ends the record and returns it, sized as {@code encodedSize} bytes
     * (the length of the bytes it was decoded from), or as an Avro record
     * when that is negative.
     */
    public GeneratedRow finishRow(int encodedSize) {
        if (field != nullable.length) {
            throw new IllegalStateException("row has " + field + " of " + nullable.length + " fields");
        }
        GeneratedRow done = row;
        done.encodedSize = encodedSize >= 0 ? encodedSize : size;
        row = null;
        return done;
    }

    private void setFixed(long value) {
        size += unionBranch();
        row.fixed[field++] = value;
    }

    /** The union branch byte of a non-null value of a nullable field. */
    private int unionBranch() {
        return nullable[field] ? 1 : 0;
    }
}
