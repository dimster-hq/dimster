package dev.dimster.datagen;

import dev.dimster.datagen.generate.ValueStream;
import dev.dimster.datagen.row.DatasetRow;
import dev.dimster.datagen.row.RowBuilder;
import dev.dimster.datagen.spec.ResolvedDataset;

/**
 * Generates records as {@link DatasetRow}s: a way to look at any dataset's
 * generated values without decoding. Each row is a new object.
 */
public final class RowRecordGenerator implements RecordGenerator {

    private final ValueStream values;
    private final RowBuilder rows;

    RowRecordGenerator(ResolvedDataset dataset, ValueStream values) {
        this.values = values;
        this.rows = new RowBuilder(dataset);
    }

    @Override
    public DatasetRow next(byte[] header) {
        values.next(header, rows);
        return rows.finishRow();
    }

    @Override
    public String key() {
        return values.key();
    }
}
