package dev.dimster.datagen.encoded;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import dev.dimster.MessageType;
import dev.dimster.datagen.DatasetGenerator;
import dev.dimster.datagen.EncodedRecordGenerator;
import dev.dimster.datagen.spec.DatasetFormat;
import dev.dimster.datagen.spec.DatasetResolver;
import dev.dimster.datagen.spec.FieldSpec;
import dev.dimster.datagen.spec.ResolvedDataset;
import dev.dimster.engines.correctness.CorrectnessPayload;
import org.apache.avro.Schema;
import org.apache.avro.generic.GenericDatumReader;
import org.apache.avro.generic.GenericRecord;
import org.apache.avro.io.BinaryDecoder;
import org.apache.avro.io.DecoderFactory;
import org.junit.Test;

import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;

import static dev.dimster.datagen.TestSpecs.field;
import static dev.dimster.datagen.TestSpecs.fields;
import static dev.dimster.datagen.TestSpecs.resolve;
import static dev.dimster.datagen.TestSpecs.spec;
import static org.junit.Assert.*;

/**
 * Checks that dataset records are valid in their format and that Dimster can
 * find its header in them again. Avro records are decoded with the Apache
 * Avro reference implementation against {@link ResolvedDataset#avroSchema()},
 * so the hand-written encoder is held to the specification rather than to
 * itself; JSON records are parsed with Jackson.
 */
public class EncodingTest {

    private static final List<String> PRESETS = List.of("clicks", "orders", "taxi", "wide50");
    private static final ObjectMapper JSON = new ObjectMapper();

    @Test
    public void avroRecordsDecodeWithTheReferenceImplementation() throws Exception {
        for (String preset : PRESETS) {
            ResolvedDataset dataset = resolve(preset, DatasetFormat.AVRO);
            Schema schema = new Schema.Parser().parse(dataset.avroSchema());
            GenericDatumReader<GenericRecord> reader = new GenericDatumReader<>(schema);
            EncodedRecordGenerator gen = new DatasetGenerator(dataset).newEncodedGenerator("producer-1", 1);
            byte[] header = {MessageType.NORMAL};
            for (int i = 0; i < 2000; i++) {
                byte[] value = gen.next(header);
                BinaryDecoder decoder = DecoderFactory.get().binaryDecoder(value, null);
                GenericRecord record = reader.read(null, decoder);
                assertTrue(preset + ": trailing bytes after record " + i, decoder.isEnd());
                assertArrayEquals(header, bytes((ByteBuffer) record.get(ResolvedDataset.HEADER_FIELD)));
                assertEquals(schema.getFields().size(), dataset.fields().size() + 1);
            }
        }
    }

    @Test
    public void avroEncodesEachTypeAsTheSchemaSays() throws Exception {
        ResolvedDataset dataset = DatasetResolver.resolve(spec(DatasetFormat.AVRO, fields(
                "l", field(FieldSpec.Type.LONG, c -> { c.min = -5.0; c.max = -5.0; }),
                "i", field(FieldSpec.Type.INT, c -> { c.min = 300.0; c.max = 300.0; }),
                "d", field(FieldSpec.Type.DOUBLE, c -> { c.min = 2.5; c.max = 2.5; }),
                "b", field(FieldSpec.Type.BOOLEAN, c -> c.trueRate = 1.0),
                "s", field(FieldSpec.Type.STRING, c -> c.values = List.of("héllo")),
                "n", field(FieldSpec.Type.LONG, c -> c.nullRate = 0.5))));
        Schema schema = new Schema.Parser().parse(dataset.avroSchema());
        GenericDatumReader<GenericRecord> reader = new GenericDatumReader<>(schema);
        EncodedRecordGenerator gen = new DatasetGenerator(dataset).newEncodedGenerator("producer-1", 1);
        boolean sawNull = false;
        boolean sawValue = false;
        for (int i = 0; i < 200; i++) {
            GenericRecord r = reader.read(null, DecoderFactory.get().binaryDecoder(gen.next(new byte[]{0}), null));
            assertEquals(-5L, r.get("l"));
            assertEquals(300, r.get("i"));
            assertEquals(2.5, (double) r.get("d"), 0);
            assertEquals(true, r.get("b"));
            assertEquals("héllo", r.get("s").toString());
            sawNull |= r.get("n") == null;
            sawValue |= r.get("n") != null;
        }
        assertTrue("nullable field produced both nulls and values", sawNull && sawValue);
    }

    @Test
    public void bytesFieldsAreAvroBytesAndJsonHex() throws Exception {
        LinkedHashMap<String, FieldSpec> cols = fields(
                "y", field(FieldSpec.Type.BYTES, c -> { c.length = List.of(8, 8); c.randomRatio = 0.5; c.cardinality = 3L; }),
                "ny", field(FieldSpec.Type.BYTES, c -> { c.length = List.of(2, 6); c.nullRate = 0.5; }));

        ResolvedDataset avro = DatasetResolver.resolve(spec(DatasetFormat.AVRO, cols));
        GenericDatumReader<GenericRecord> reader =
                new GenericDatumReader<>(new Schema.Parser().parse(avro.avroSchema()));
        EncodedRecordGenerator gen = new DatasetGenerator(avro).newEncodedGenerator("producer-1", 1);
        java.util.Set<String> distinct = new java.util.HashSet<>();
        boolean sawNull = false;
        for (int i = 0; i < 500; i++) {
            GenericRecord r = reader.read(null, DecoderFactory.get().binaryDecoder(gen.next(new byte[]{0}), null));
            byte[] y = bytes((ByteBuffer) r.get("y"));
            assertEquals(8, y.length);
            // round(8 * 0.5) = 4 random bytes, then zeros.
            assertArrayEquals(new byte[4], Arrays.copyOfRange(y, 4, 8));
            distinct.add(Arrays.toString(y));
            Object ny = r.get("ny");
            sawNull |= ny == null;
            if (ny != null) {
                int length = bytes((ByteBuffer) ny).length;
                assertTrue("length " + length, length >= 2 && length <= 6);
            }
        }
        assertTrue("cardinality 3: " + distinct.size(), distinct.size() <= 3);
        assertTrue(sawNull);

        ResolvedDataset json = DatasetResolver.resolve(spec(DatasetFormat.JSON, cols));
        JsonNode node = JSON.readTree(new DatasetGenerator(json).newEncodedGenerator("producer-1", 1)
                .next(new byte[]{0}));
        String hex = node.get("y").asText();
        assertTrue(hex, hex.matches("[0-9a-f]{8}00000000"));
    }

    @Test
    public void payloadRecordsAreTheHeaderThenPayloadsSharedByAllProducers() {
        ResolvedDataset payload = DatasetResolver.payloadDataset(99, 0.5, 5, null);
        DatasetGenerator generator = new DatasetGenerator(payload);
        java.util.Set<String> distinct = new java.util.HashSet<>();
        for (String producer : List.of("producer-1", "producer-2")) {
            EncodedRecordGenerator gen = generator.newEncodedGenerator(producer, 0);
            for (int i = 0; i < 200; i++) {
                byte[] value = gen.next(new byte[]{MessageType.NORMAL});
                assertEquals(100, value.length);
                assertEquals(MessageType.NORMAL, EncodedHeader.typeOf(DatasetFormat.RAW, value));
                distinct.add(Arrays.toString(value));
            }
        }
        // Payloads are a function of their rank, so both producers draw from the same 5.
        assertEquals(5, distinct.size());
    }

    @Test
    public void jsonRecordsParseWithHeaderFirst() throws Exception {
        for (String preset : PRESETS) {
            ResolvedDataset dataset = resolve(preset, DatasetFormat.JSON);
            EncodedRecordGenerator gen = new DatasetGenerator(dataset).newEncodedGenerator("producer-1", 1);
            for (int i = 0; i < 2000; i++) {
                JsonNode node = JSON.readTree(gen.next(new byte[]{MessageType.NORMAL}));
                Iterator<String> names = node.fieldNames();
                assertEquals(ResolvedDataset.HEADER_FIELD, names.next());
                assertEquals("00", node.get(ResolvedDataset.HEADER_FIELD).asText());
                for (ResolvedDataset.Field c : dataset.fields()) {
                    assertEquals(preset + " field order", c.name(), names.next());
                    JsonNode v = node.get(c.name());
                    if (v.isNull()) {
                        assertTrue(c.name() + " is null but not nullable", c.nullable());
                    } else if (c.type() == FieldSpec.Type.STRING) {
                        assertTrue(v.isTextual());
                    } else if (c.type() == FieldSpec.Type.BOOLEAN) {
                        assertTrue(v.isBoolean());
                    } else {
                        assertTrue(c.name() + " should be numeric: " + v, v.isNumber());
                    }
                }
                assertFalse(names.hasNext());
            }
        }
    }

    @Test
    public void jsonEscapesQuotesBackslashesAndControlCharacters() throws Exception {
        String tricky = "a\"b\\c\nd\u0001é";
        ResolvedDataset dataset = DatasetResolver.resolve(spec(DatasetFormat.JSON, fields(
                "s", field(FieldSpec.Type.STRING, c -> c.values = List.of(tricky)))));
        JsonNode node = JSON.readTree(new DatasetGenerator(dataset).newEncodedGenerator("producer-1", 1).next(new byte[]{0}));
        assertEquals(tricky, node.get("s").asText());
    }

    @Test
    public void typeAndHeaderAreFoundInEveryFormat() {
        byte[] correctness = new byte[CorrectnessPayload.HEADER_WITH_CRC_SIZE];
        CorrectnessPayload.encode(correctness, 9, 1234L, 5678L, true);
        byte[] correctnessNoCrc = new byte[CorrectnessPayload.HEADER_SIZE];
        CorrectnessPayload.encode(correctnessNoCrc, 9, 1234L, 5678L, false);
        List<byte[]> headers = List.of(new byte[]{MessageType.NORMAL}, new byte[]{MessageType.PROBE},
                correctness, correctnessNoCrc);

        for (DatasetFormat format : List.of(DatasetFormat.AVRO, DatasetFormat.JSON)) {
            EncodedRecordGenerator gen = new DatasetGenerator(resolve("orders", format)).newEncodedGenerator("producer-3", 3);
            for (byte[] header : headers) {
                byte[] value = gen.next(header);
                assertEquals(format + " type", header[0], EncodedHeader.typeOf(format, value));
                assertArrayEquals(format + " header", header, EncodedHeader.header(format, value));
            }
            var decoded = CorrectnessPayload.decode(EncodedHeader.header(format, gen.next(correctness)));
            assertEquals(9, decoded.producerId());
            assertEquals(1234L, decoded.sequence());
            assertTrue(decoded.crcValid());
        }

        // RAW is today's pool layout: header bytes, then payload.
        byte[] raw = Arrays.copyOf(correctness, 100);
        assertEquals(MessageType.CORRECTNESS, EncodedHeader.typeOf(DatasetFormat.RAW, raw));
        assertEquals(1234L, CorrectnessPayload.decode(EncodedHeader.header(DatasetFormat.RAW, raw)).sequence());
    }

    @Test
    public void malformedValuesHaveNoType() {
        for (DatasetFormat format : List.of(DatasetFormat.RAW, DatasetFormat.AVRO, DatasetFormat.JSON)) {
            assertEquals(-1, EncodedHeader.typeOf(format, new byte[0]));
            assertEquals(-1, EncodedHeader.typeOf(format, null));
        }
        assertEquals(-1, EncodedHeader.typeOf(DatasetFormat.AVRO, new byte[]{0, 0}));
        assertEquals(-1, EncodedHeader.typeOf(DatasetFormat.JSON, "{\"x\":1}".getBytes()));
        assertEquals(0, EncodedHeader.header(DatasetFormat.AVRO, new byte[]{40, 1}).length);
    }

    @Test
    public void byteBufferHelpersMatchByteArrayMethodsWithoutMutatingCursors() {
        byte[] correctness = CorrectnessPayload.header(9, 1234L, 1_700_000_000_000L, true);
        List<byte[]> headers = List.of(
                new byte[]{MessageType.NORMAL},
                new byte[]{MessageType.PROBE},
                correctness);

        for (DatasetFormat format : List.of(DatasetFormat.AVRO, DatasetFormat.JSON)) {
            EncodedRecordGenerator gen = new DatasetGenerator(resolve("orders", format)).newEncodedGenerator("producer-3", 3);
            for (byte[] header : headers) {
                byte[] value = gen.next(header);
                byte[] padded = new byte[value.length + 13];
                System.arraycopy(value, 0, padded, 5, value.length);
                ByteBuffer slice = ByteBuffer.wrap(padded, 5, value.length);

                assertEquals(format + " type", EncodedHeader.typeOf(format, value), EncodedHeader.typeOfBuffer(format, slice));
                assertArrayEquals(format + " header", EncodedHeader.header(format, value), EncodedHeader.headerFromBuffer(format, slice));
                assertArrayEquals(format + " toByteArray", value, EncodedHeader.toByteArray(slice));
                assertEquals(5, slice.position());
                assertEquals(5 + value.length, slice.limit());
            }
        }

        // RAW with heap slice and direct ByteBuffer (exercises non-array CRC path in decodeBuffer).
        byte[] raw = Arrays.copyOf(correctness, 100);
        ByteBuffer direct = ByteBuffer.allocateDirect(raw.length + 4);
        direct.position(4);
        direct.put(raw);
        direct.position(4);
        direct.limit(4 + raw.length);

        assertEquals(MessageType.CORRECTNESS, EncodedHeader.typeOfBuffer(DatasetFormat.RAW, direct));
        var decoded = CorrectnessPayload.decodeBuffer(direct);
        assertEquals(9, decoded.producerId());
        assertEquals(1234L, decoded.sequence());
        assertTrue(decoded.crcValid());
        assertEquals(4, direct.position());
        assertEquals(4 + raw.length, direct.limit());

        for (DatasetFormat format : List.of(DatasetFormat.RAW, DatasetFormat.AVRO, DatasetFormat.JSON)) {
            assertEquals(-1, EncodedHeader.typeOfBuffer(format, null));
            assertEquals(-1, EncodedHeader.typeOfBuffer(format, ByteBuffer.allocate(0)));
        }
    }

    @Test
    public void jsonEncoderFormatsIntegerAndLongBoundaryValuesExactly() throws Exception {
        ResolvedDataset dataset = DatasetResolver.resolve(spec(DatasetFormat.JSON, fields(
                "i", field(FieldSpec.Type.INT, c -> {}),
                "l", field(FieldSpec.Type.LONG, c -> {}))));
        JsonEncoder writer = new JsonEncoder(dataset);
        long[] values = {0L, 1L, -1L, 42L, -42L, Integer.MIN_VALUE, Integer.MAX_VALUE,
                Long.MIN_VALUE, Long.MAX_VALUE};
        for (long v : values) {
            writer.begin(new byte[]{MessageType.NORMAL});
            writer.writeInt((int) v);
            writer.writeLong(v);
            JsonNode node = JSON.readTree(writer.finish());
            assertEquals((int) v, node.get("i").asInt());
            assertEquals(v, node.get("l").asLong());
        }
    }

    private static byte[] bytes(ByteBuffer buffer) {
        byte[] out = new byte[buffer.remaining()];
        buffer.duplicate().get(out);
        return out;
    }
}
