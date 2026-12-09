package dev.dimster.datagen;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import dev.dimster.datagen.spec.DatasetFormat;
import dev.dimster.datagen.spec.DatasetResolver;
import dev.dimster.datagen.spec.DatasetSpec;
import dev.dimster.datagen.spec.FieldSpec;
import dev.dimster.datagen.spec.ResolvedDataset;
import org.junit.Test;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static dev.dimster.datagen.TestSpecs.field;
import static dev.dimster.datagen.TestSpecs.fields;
import static dev.dimster.datagen.TestSpecs.spec;
import static org.junit.Assert.*;

/**
 * Checks the statistical and determinism properties that the data generator
 * promises: global cardinality, distributions, null rates, run lengths,
 * sequences and keys. Rows are generated as JSON and parsed back, which keeps
 * the assertions about values rather than about bytes.
 */
public class RecordGeneratorTest {

    private static final ObjectMapper JSON = new ObjectMapper();
    private static final byte[] HEADER = {0};

    @Test
    public void normalPayloadRecordsArePrebuiltAndShared() {
        DatasetGenerator generator = new DatasetGenerator(DatasetResolver.payloadDataset(99, 0.5, 4, null));
        byte[] normal = {dev.dimster.MessageType.NORMAL};
        Map<String, byte[]> byContent = new HashMap<>();
        for (String producer : List.of("producer-1", "producer-2")) {
            EncodedRecordGenerator gen = generator.newEncodedGenerator(producer, 0);
            for (int i = 0; i < 100; i++) {
                byte[] record = gen.next(normal);
                byte[] first = byContent.computeIfAbsent(java.util.Arrays.toString(record), k -> record);
                // No per-record allocation: equal records are the same array, across producers too.
                assertSame(first, record);
            }
        }
        assertEquals(4, byContent.size());

        // Probe and correctness records are built per row: the header, then
        // one of the same payloads.
        byte[] probe = generator.newEncodedGenerator("producer-1", 0).next(new byte[]{dev.dimster.MessageType.PROBE});
        assertEquals(dev.dimster.MessageType.PROBE, probe[0]);
        assertEquals(100, probe.length);
        Set<String> payloads = new HashSet<>();
        for (byte[] record : byContent.values()) {
            payloads.add(java.util.Arrays.toString(java.util.Arrays.copyOfRange(record, 1, record.length)));
        }
        byte[] header = dev.dimster.engines.correctness.CorrectnessPayload.header(1, 7, 0, false);
        EncodedRecordGenerator gen = generator.newEncodedGenerator("producer-1", 0);
        byte[] a = gen.next(header);
        byte[] b = gen.next(header);
        assertNotSame(a, b);
        assertEquals(header.length + 99, a.length);
        assertArrayEquals(header, java.util.Arrays.copyOf(a, header.length));
        assertTrue(payloads.contains(java.util.Arrays.toString(
                java.util.Arrays.copyOfRange(a, header.length, a.length))));
    }

    @Test
    public void sameSeedAndProducerGiveTheSameRows() {
        // TIMESTAMP fields read the wall clock, so this dataset has none.
        ResolvedDataset dataset = DatasetResolver.resolve(spec(DatasetFormat.AVRO, fields(
                "name", field(FieldSpec.Type.STRING, c -> { c.kind = FieldSpec.Kind.FULL_NAME; c.cardinality = 1000L; }),
                "text", field(FieldSpec.Type.STRING, c -> c.kind = FieldSpec.Kind.SENTENCE),
                "n", field(FieldSpec.Type.LONG, c -> c.cardinality = 50L),
                "x", field(FieldSpec.Type.DOUBLE, c -> c.nullRate = 0.2))));
        EncodedRecordGenerator a = new DatasetGenerator(dataset).newEncodedGenerator("producer-7", 7);
        EncodedRecordGenerator b = new DatasetGenerator(dataset).newEncodedGenerator("producer-7", 7);
        EncodedRecordGenerator otherProducer = new DatasetGenerator(dataset).newEncodedGenerator("producer-8", 8);
        int differences = 0;
        for (int i = 0; i < 500; i++) {
            byte[] row = a.next(HEADER);
            assertArrayEquals(row, b.next(HEADER));
            if (!java.util.Arrays.equals(row, otherProducer.next(HEADER))) {
                differences++;
            }
        }
        assertTrue("different producers draw different streams", differences > 450);
    }

    @Test
    public void cardinalityIsGlobalAcrossProducers() throws Exception {
        ResolvedDataset dataset = DatasetResolver.resolve(spec(DatasetFormat.JSON, fields(
                "name", field(FieldSpec.Type.STRING, c -> { c.kind = FieldSpec.Kind.FULL_NAME; c.cardinality = 300L; }),
                "id", field(FieldSpec.Type.LONG, c -> c.cardinality = 300L))));
        DatasetGenerator generator = new DatasetGenerator(dataset);
        Set<String> names = new HashSet<>();
        Set<Long> ids = new HashSet<>();
        for (int producer = 0; producer < 4; producer++) {
            EncodedRecordGenerator gen = generator.newEncodedGenerator("producer-" + producer, producer);
            for (int i = 0; i < 5000; i++) {
                JsonNode row = JSON.readTree(gen.next(HEADER));
                names.add(row.get("name").asText());
                ids.add(row.get("id").asLong());
            }
        }
        // 20k draws over 300 ranks reach every rank; names may collide, ids may not.
        assertEquals(300, ids.size());
        assertTrue("distinct names " + names.size(), names.size() <= 300 && names.size() >= 290);
    }

    @Test
    public void zipfConcentratesOnTheFirstRank() throws Exception {
        ResolvedDataset dataset = DatasetResolver.resolve(spec(DatasetFormat.JSON, fields(
                "last", field(FieldSpec.Type.STRING, c -> {
                    c.kind = FieldSpec.Kind.LAST_NAME;
                    c.cardinality = 1000L;
                    c.distribution = FieldSpec.Distribution.ZIPF;
                    c.skew = 1.0;
                }))));
        Map<String, Integer> counts = count(dataset, "last", 50_000);
        // P(rank 0) = 1 / H(1000) ≈ 0.134 for skew 1; rank 0 of the
        // frequency-ordered dictionary is "Smith".
        double share = counts.get("Smith") / 50_000.0;
        assertEquals(0.134, share, 0.01);
    }

    @Test
    public void weightedValuesFollowTheirWeights() throws Exception {
        ResolvedDataset dataset = DatasetResolver.resolve(spec(DatasetFormat.JSON, fields(
                "device", field(FieldSpec.Type.STRING, c -> {
                    c.values = List.of("mobile", "desktop", "tablet");
                    c.weights = List.of(6.0, 3.0, 1.0);
                }))));
        Map<String, Integer> counts = count(dataset, "device", 50_000);
        assertEquals(0.6, counts.get("mobile") / 50_000.0, 0.01);
        assertEquals(0.3, counts.get("desktop") / 50_000.0, 0.01);
        assertEquals(0.1, counts.get("tablet") / 50_000.0, 0.01);
    }

    @Test
    public void nullRateIsRespected() throws Exception {
        ResolvedDataset dataset = DatasetResolver.resolve(spec(DatasetFormat.JSON, fields(
                "ref", field(FieldSpec.Type.STRING, c -> { c.kind = FieldSpec.Kind.URL; c.nullRate = 0.3; }))));
        Map<String, Integer> counts = count(dataset, "ref", 20_000);
        assertEquals(0.3, counts.getOrDefault("null", 0) / 20_000.0, 0.02);
    }

    @Test
    public void runLengthHoldsEachValue() throws Exception {
        ResolvedDataset dataset = DatasetResolver.resolve(spec(DatasetFormat.JSON, fields(
                "bucket", field(FieldSpec.Type.LONG, c -> { c.cardinality = 1_000_000L; c.runLength = 50; }))));
        EncodedRecordGenerator gen = new DatasetGenerator(dataset).newEncodedGenerator("producer-1", 1);
        List<Long> values = new ArrayList<>();
        for (int i = 0; i < 1000; i++) {
            values.add(JSON.readTree(gen.next(HEADER)).get("bucket").asLong());
        }
        for (int run = 0; run < 20; run++) {
            for (int i = 1; i < 50; i++) {
                assertEquals(values.get(run * 50), values.get(run * 50 + i));
            }
        }
        assertEquals(20, new HashSet<>(values).size(), 1);
    }

    @Test
    public void sequencesAreMonotonicAndUniqueAcrossProducers() throws Exception {
        ResolvedDataset dataset = DatasetResolver.resolve(spec(DatasetFormat.JSON, fields(
                "id", field(FieldSpec.Type.SEQUENCE, c -> {}))));
        DatasetGenerator generator = new DatasetGenerator(dataset);
        Set<Long> all = new HashSet<>();
        for (int producer = 0; producer < 3; producer++) {
            EncodedRecordGenerator gen = generator.newEncodedGenerator("producer-" + producer, producer);
            long previous = -1;
            for (int i = 0; i < 1000; i++) {
                long id = JSON.readTree(gen.next(HEADER)).get("id").asLong();
                assertTrue(id > previous);
                previous = id;
                all.add(id);
            }
        }
        assertEquals(3000, all.size());
    }

    @Test
    public void rangesStayWithinBoundsAndScaleRounds() throws Exception {
        ResolvedDataset dataset = DatasetResolver.resolve(spec(DatasetFormat.JSON, fields(
                "price", field(FieldSpec.Type.DOUBLE, c -> { c.min = 1.0; c.max = 500.0; c.scale = 2; }),
                "dist", field(FieldSpec.Type.DOUBLE, c -> { c.min = 0.0; c.max = 12.0; c.distribution = FieldSpec.Distribution.NORMAL; }),
                "age", field(FieldSpec.Type.INT, c -> { c.min = 18.0; c.max = 90.0; }))));
        EncodedRecordGenerator gen = new DatasetGenerator(dataset).newEncodedGenerator("producer-1", 1);
        double distSum = 0;
        for (int i = 0; i < 5000; i++) {
            JsonNode row = JSON.readTree(gen.next(HEADER));
            double price = row.get("price").asDouble();
            assertTrue(price >= 1 && price <= 500);
            assertEquals(price, Math.round(price * 100) / 100.0, 0);
            double dist = row.get("dist").asDouble();
            assertTrue(dist >= 0 && dist <= 12);
            distSum += dist;
            int age = row.get("age").asInt();
            assertTrue(age >= 18 && age <= 90);
        }
        assertEquals(6.0, distSum / 5000, 0.2);
    }

    @Test
    public void keyIsTheKeyFieldValueOfTheLastRow() throws Exception {
        DatasetSpec spec = new DatasetSpec();
        spec.preset = "clicks";
        spec.format = DatasetFormat.JSON;
        spec.keyField = "user_id";
        EncodedRecordGenerator gen = new DatasetGenerator(DatasetResolver.resolve(spec)).newEncodedGenerator("producer-1", 1);
        for (int i = 0; i < 100; i++) {
            JsonNode row = JSON.readTree(gen.next(HEADER));
            assertEquals(row.get("user_id").asText(), gen.key());
        }
        EncodedRecordGenerator noKey = new DatasetGenerator(TestSpecs.resolve("clicks", DatasetFormat.JSON))
                .newEncodedGenerator("producer-1", 1);
        noKey.next(HEADER);
        assertNull(noKey.key());
    }

    private static Map<String, Integer> count(ResolvedDataset dataset, String field, int rows) throws Exception {
        EncodedRecordGenerator gen = new DatasetGenerator(dataset).newEncodedGenerator("producer-1", 1);
        Map<String, Integer> counts = new HashMap<>();
        for (int i = 0; i < rows; i++) {
            JsonNode v = JSON.readTree(gen.next(HEADER)).get(field);
            counts.merge(v.isNull() ? "null" : v.asText(), 1, Integer::sum);
        }
        return counts;
    }
}
