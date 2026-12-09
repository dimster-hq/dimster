package dev.dimster.datagen.row;

import dev.dimster.MessageType;
import dev.dimster.datagen.DatasetGenerator;
import dev.dimster.datagen.EncodedRecordGenerator;
import dev.dimster.datagen.RecordPrinter;
import dev.dimster.datagen.RecordValues;
import dev.dimster.datagen.RowRecordGenerator;
import dev.dimster.datagen.TestSpecs;
import dev.dimster.datagen.encoded.ByteEncoder;
import dev.dimster.datagen.spec.DatasetFormat;
import dev.dimster.datagen.spec.DatasetResolver;
import dev.dimster.datagen.spec.FieldSpec;
import dev.dimster.datagen.spec.ResolvedDataset;
import dev.dimster.engines.correctness.CorrectnessPayload;
import dev.dimster.kafka.serde.DatasetDeserializer;
import dev.dimster.kafka.serde.DatasetSerde;
import org.junit.Test;

import java.util.List;
import java.util.Map;

import static dev.dimster.datagen.TestSpecs.field;
import static dev.dimster.datagen.TestSpecs.fields;
import static dev.dimster.datagen.TestSpecs.spec;
import static org.junit.Assert.*;

/**
 * Checks that rows ({@link DatasetRow}) are the same records as Dimster's
 * encoded bytes: a generated row encodes byte for byte to the record the
 * encoded generator produces for the same values, its reported size is the
 * Avro encoding's length, and the consumer's decoding deserializer reads AVRO
 * and JSON records back into equal rows.
 */
public class DatasetRowTest {

    private static final byte[] HEADER = {MessageType.NORMAL};

    /** Every field type, nullable and not; no TIMESTAMP, so rows are reproducible. */
    private static ResolvedDataset allTypes() {
        return DatasetResolver.resolve(spec(DatasetFormat.AVRO, fields(
                "id", field(FieldSpec.Type.SEQUENCE, c -> { }),
                "n", field(FieldSpec.Type.LONG, c -> { c.min = -1e12; c.max = 1e12; }),
                "small", field(FieldSpec.Type.INT, c -> { c.min = -5.0; c.max = 5.0; c.nullRate = 0.3; }),
                "x", field(FieldSpec.Type.DOUBLE, c -> c.nullRate = 0.2),
                "flag", field(FieldSpec.Type.BOOLEAN, c -> c.trueRate = 0.5),
                "name", field(FieldSpec.Type.STRING, c -> { c.kind = FieldSpec.Kind.FULL_NAME; c.cardinality = 100L; }),
                "maybe", field(FieldSpec.Type.STRING, c -> { c.kind = FieldSpec.Kind.CITY; c.nullRate = 0.5; }),
                "blob", field(FieldSpec.Type.BYTES, c -> { c.length = List.of(1, 40); c.randomRatio = 0.5; }))));
    }

    @Test
    public void generatedRowsEncodeToTheEncodedRecords() {
        ResolvedDataset dataset = allTypes();
        EncodedRecordGenerator bytes = new DatasetGenerator(dataset).newEncodedGenerator("producer-1", 1);
        RowRecordGenerator rows = new DatasetGenerator(dataset).newRowGenerator("producer-1", 1);
        ByteEncoder encoder = ByteEncoder.of(dataset);
        for (int i = 0; i < 2000; i++) {
            byte[] expected = bytes.next(HEADER);
            DatasetRow row = rows.next(HEADER);
            row.writeTo(encoder);
            assertArrayEquals(expected, encoder.finish());
            assertEquals(expected.length, row.encodedSize());
            assertEquals(expected.length, RowSize.row(row));
        }
    }

    @Test
    public void varLongMatchesBitLoopAcrossBoundaries() {
        long[] values = {
                0L, 1L, -1L, 63L, -64L, 64L, -65L,
                8191L, -8192L, 8192L, -8193L,
                (1L << 20) - 1, -(1L << 20), 1L << 20, -(1L << 20) - 1,
                (1L << 27) - 1, -(1L << 27), 1L << 27,
                (1L << 34) - 1, -(1L << 34), 1L << 34,
                (1L << 41) - 1, -(1L << 41), 1L << 41,
                (1L << 48) - 1, -(1L << 48), 1L << 48,
                (1L << 55) - 1, -(1L << 55), 1L << 55,
                (1L << 62) - 1, -(1L << 62), 1L << 62,
                Integer.MIN_VALUE, Integer.MAX_VALUE,
                Long.MIN_VALUE, Long.MAX_VALUE
        };
        for (long v : values) {
            long n = (v << 1) ^ (v >> 63);
            int expected = 1;
            while ((n & ~0x7FL) != 0) {
                n >>>= 7;
                expected++;
            }
            assertEquals("varLong(" + v + ")", expected, RowSize.varLong(v));
        }
    }

    @Test
    public void decodedRowsEqualTheGeneratedRows() {
        for (DatasetFormat format : List.of(DatasetFormat.AVRO, DatasetFormat.JSON)) {
            for (String preset : List.of("clicks", "orders", "taxi", "wide50")) {
                ResolvedDataset dataset = TestSpecs.resolve(preset, format);
                DatasetDeserializer deserializer = new DatasetDeserializer();
                deserializer.configure(Map.of(DatasetSerde.DATASET_CONFIG, dataset), false);
                RowRecordGenerator rows = new DatasetGenerator(dataset).newRowGenerator("producer-1", 0);
                ByteEncoder encoder = ByteEncoder.of(dataset);
                RecordPrinter printer = new RecordPrinter(dataset);
                for (int i = 0; i < 500; i++) {
                    String context = format + " " + preset;
                    DatasetRow row = rows.next(HEADER);
                    row.writeTo(encoder);
                    byte[] value = encoder.finish();
                    DatasetRow read = (DatasetRow) deserializer.deserialize("topic", value);
                    assertRowsEqual(context, row, read);
                    // A decoded row is sized as the bytes it was decoded from.
                    assertEquals(context, value.length, read.encodedSize());
                    // Rows print exactly as their encoded records do.
                    assertEquals(context, printer.render(value), printer.render(read));
                }
            }
        }
    }

    @Test
    public void malformedRecordsAreRejected() {
        for (DatasetFormat format : List.of(DatasetFormat.AVRO, DatasetFormat.JSON)) {
            ResolvedDataset dataset = TestSpecs.resolve("clicks", format);
            DatasetDeserializer deserializer = new DatasetDeserializer();
            deserializer.configure(Map.of(DatasetSerde.DATASET_CONFIG, dataset), false);
            byte[] value = new DatasetGenerator(dataset).newEncodedGenerator("producer-1", 0).next(HEADER);
            byte[] truncated = java.util.Arrays.copyOf(value, value.length - 3);
            assertThrows(format.toString(), IllegalArgumentException.class,
                    () -> deserializer.deserialize("topic", truncated));
        }
        ResolvedDataset other = TestSpecs.resolve("orders", DatasetFormat.JSON);
        byte[] clicks = new DatasetGenerator(TestSpecs.resolve("clicks", DatasetFormat.JSON))
                .newEncodedGenerator("producer-1", 0).next(HEADER);
        DatasetDeserializer deserializer = new DatasetDeserializer();
        deserializer.configure(Map.of(DatasetSerde.DATASET_CONFIG, other), false);
        assertThrows(IllegalArgumentException.class, () -> deserializer.deserialize("topic", clicks));
    }

    @Test
    public void headersAndTypesComeFromTheRow() {
        ResolvedDataset dataset = allTypes();
        RowRecordGenerator gen = new DatasetGenerator(dataset).newRowGenerator("producer-1", 0);
        byte[] header = CorrectnessPayload.header(3, 42, 1000L, true);
        DatasetRow row = gen.next(header);
        assertEquals(MessageType.CORRECTNESS, RecordValues.typeOf(DatasetFormat.AVRO, row));
        assertArrayEquals(header, RecordValues.header(DatasetFormat.AVRO, row));
        assertEquals(42, CorrectnessPayload.decode(RecordValues.header(DatasetFormat.AVRO, row)).sequence());
        assertEquals(row.encodedSize(), RecordValues.sizeOf(row));
        assertEquals(MessageType.PROBE, RecordValues.typeOf(DatasetFormat.AVRO, gen.next(new byte[]{MessageType.PROBE})));
    }

    @Test
    public void recordGeneratorsFollowTheFormat() {
        for (DatasetFormat format : List.of(DatasetFormat.AVRO, DatasetFormat.JSON)) {
            DatasetGenerator generator = new DatasetGenerator(TestSpecs.resolve("clicks", format));
            assertTrue(generator.newRecordGenerator("p", 0).next(HEADER) instanceof byte[]);
            // Any dataset's values can be looked at as rows.
            assertNotNull(generator.newRowGenerator("p", 0).next(HEADER));
        }
    }

    static void assertRowsEqual(String context, DatasetRow expected, DatasetRow actual) {
        assertArrayEquals(context, expected.header(), actual.header());
        var fields = expected.dataset().fields();
        for (int i = 0; i < fields.size(); i++) {
            String col = context + "." + fields.get(i).name();
            assertEquals(col, expected.isNull(i), actual.isNull(i));
            if (expected.isNull(i)) {
                continue;
            }
            switch (fields.get(i).type()) {
                case LONG, INT, SEQUENCE, TIMESTAMP -> assertEquals(col, expected.getLong(i), actual.getLong(i));
                case DOUBLE -> assertEquals(col, expected.getDouble(i), actual.getDouble(i), 0.0);
                case BOOLEAN -> assertEquals(col, expected.getBoolean(i), actual.getBoolean(i));
                case STRING, BYTES -> assertArrayEquals(col, expected.getBytes(i), actual.getBytes(i));
            }
        }
    }
}
