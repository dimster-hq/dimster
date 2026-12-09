package dev.dimster.datagen.spec;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.dataformat.yaml.YAMLFactory;
import dev.dimster.datagen.DatasetGenerator;
import dev.dimster.datagen.RowRecordGenerator;
import dev.dimster.datagen.generate.Dictionary;
import org.junit.Test;

import java.util.List;
import java.util.function.Consumer;

import static dev.dimster.datagen.TestSpecs.field;
import static dev.dimster.datagen.TestSpecs.fields;
import static dev.dimster.datagen.TestSpecs.spec;
import static org.junit.Assert.*;

/** Checks preset loading, merging, defaults and validation errors. */
public class DatasetResolverTest {

    @Test
    public void presetsResolveWithDefaults() {
        for (String preset : List.of("clicks", "orders", "taxi", "wide50")) {
            DatasetSpec spec = new DatasetSpec();
            spec.preset = preset;
            ResolvedDataset d = DatasetResolver.resolve(spec);
            assertEquals(DatasetFormat.AVRO, d.format());
            assertEquals(0L, d.seed());
            assertFalse(d.fields().isEmpty());
        }
    }

    @Test
    public void theWidePresetHasFiftyFieldsOfAboutSixHundredBytes() {
        DatasetSpec spec = new DatasetSpec();
        spec.preset = "wide50";
        ResolvedDataset d = DatasetResolver.resolve(spec);
        assertEquals(50, d.fields().size());
        assertEquals(List.of("event_id", "event_time", "bucket", "r01", "l01"),
                d.fields().subList(0, 5).stream().map(ResolvedDataset.Field::name).toList());
        assertEquals("t02", d.fields().get(49).name());
        // The size the preset documents (about 590 bytes as AVRO), within a margin.
        RowRecordGenerator gen = new DatasetGenerator(d).newRowGenerator("producer-1", 0);
        long total = 0;
        for (int i = 0; i < 5000; i++) {
            total += gen.next(new byte[]{0}).encodedSize();
        }
        double avg = total / 5000.0;
        assertTrue("average AVRO size " + avg, avg > 500 && avg < 700);
        // bucket is clustered (runs of runLength rows), r01 is not.
        ResolvedDataset.Field bucket = find(d, "bucket");
        assertEquals(5000, bucket.runLength());
        assertEquals(1, find(d, "r01").runLength());
    }

    @Test
    public void inlineFieldsOverridePresetFieldsByNameAndAppendNewFields() {
        DatasetSpec spec = new DatasetSpec();
        spec.preset = "clicks";
        spec.fields = fields(
                "country", field(null, c -> c.cardinality = 10L),
                "extra", field(FieldSpec.Type.BOOLEAN, c -> {}));
        ResolvedDataset d = DatasetResolver.resolve(spec);
        ResolvedDataset.Field country = find(d, "country");
        assertEquals(10L, country.cardinality());
        // Untouched fields keep the preset's values.
        assertEquals(FieldSpec.Kind.COUNTRY, country.kind());
        assertEquals(FieldSpec.Distribution.ZIPF, country.distribution());
        assertEquals("extra", d.fields().get(d.fields().size() - 1).name());
        assertEquals("event_id", d.fields().get(0).name());
    }

    @Test
    public void dictionaryKindsDefaultToTheWholeDictionaryAndOthersToUnbounded() {
        ResolvedDataset d = DatasetResolver.resolve(spec(DatasetFormat.AVRO, fields(
                "city", field(FieldSpec.Type.STRING, c -> c.kind = FieldSpec.Kind.CITY),
                "text", field(FieldSpec.Type.STRING, c -> c.kind = FieldSpec.Kind.SENTENCE),
                "code", field(FieldSpec.Type.STRING, c -> {}))));
        assertEquals(Dictionary.CITIES.size(), find(d, "city").cardinality());
        assertEquals(0L, find(d, "text").cardinality());
        assertEquals(FieldSpec.Kind.ALPHANUMERIC, find(d, "code").kind());
    }

    @Test
    public void resolvedDatasetsSurviveJsonRoundTrip() throws Exception {
        // Workers receive the resolved dataset as JSON.
        DatasetSpec spec = new DatasetSpec();
        spec.preset = "orders";
        spec.keyField = "customer_id";
        ResolvedDataset d = DatasetResolver.resolve(spec);
        ObjectMapper mapper = new ObjectMapper();
        ResolvedDataset copy = mapper.readValue(mapper.writeValueAsBytes(d), ResolvedDataset.class);
        assertEquals(d, copy);
    }

    @Test
    public void workloadYamlUsesUppercaseEnumsAndRejectsUnknownFields() throws Exception {
        ObjectMapper yaml = new ObjectMapper(new YAMLFactory())
                .configure(com.fasterxml.jackson.databind.DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES, true);
        DatasetSpec spec = yaml.readValue("""
                preset: clicks
                format: JSON
                fields:
                  country: {cardinality: 5}
                """, DatasetSpec.class);
        assertEquals(DatasetFormat.JSON, spec.format);
        assertEquals(5L, (long) spec.fields.get("country").cardinality);
        try {
            yaml.readValue("fields: {x: {type: LONG, cardinalty: 5}}", DatasetSpec.class);
            fail("typo should be rejected");
        } catch (Exception expected) {
            // FAIL_ON_UNKNOWN_PROPERTIES, as in BenchmarkRunner.
        }
    }

    @Test
    public void invalidDatasetsAreRejectedWithTheFieldName() {
        assertRejected("type is required", "x", null, c -> {});
        assertRejected("reserved", "_dimster_x", FieldSpec.Type.LONG, c -> {});
        assertRejected("must match", "bad-name", FieldSpec.Type.LONG, c -> {});
        assertRejected("ZIPF requires a cardinality", "x", FieldSpec.Type.LONG,
                c -> c.distribution = FieldSpec.Distribution.ZIPF);
        assertRejected("ZIPF requires a cardinality", "x", FieldSpec.Type.STRING,
                c -> { c.kind = FieldSpec.Kind.UUID; c.distribution = FieldSpec.Distribution.ZIPF; });
        assertRejected("exceeds", "x", FieldSpec.Type.STRING,
                c -> { c.kind = FieldSpec.Kind.CITY; c.cardinality = 10_000L; });
        assertRejected("exceeds", "x", FieldSpec.Type.INT,
                c -> { c.min = 1.0; c.max = 6.0; c.cardinality = 7L; });
        assertRejected("does not apply", "x", FieldSpec.Type.LONG, c -> c.kind = FieldSpec.Kind.CITY);
        assertRejected("does not apply", "x", FieldSpec.Type.STRING, c -> c.min = 1.0);
        assertRejected("weights must have one entry per value", "x", FieldSpec.Type.STRING,
                c -> { c.values = List.of("a", "b"); c.weights = List.of(1.0); });
        assertRejected("can't be combined", "x", FieldSpec.Type.STRING,
                c -> { c.values = List.of("a"); c.kind = FieldSpec.Kind.CITY; });
        assertRejected("nullRate", "x", FieldSpec.Type.LONG, c -> c.nullRate = 1.0);
        assertRejected("runLength", "x", FieldSpec.Type.LONG, c -> c.runLength = 0);
        assertRejected("length must be", "x", FieldSpec.Type.STRING, c -> c.length = List.of(5, 2));
        assertRejected("NORMAL", "x", FieldSpec.Type.LONG,
                c -> { c.cardinality = 5L; c.distribution = FieldSpec.Distribution.NORMAL; });
        assertRejected("whole numbers", "x", FieldSpec.Type.LONG, c -> c.min = 1.5);
        assertRejected("randomRatio must be", "x", FieldSpec.Type.BYTES, c -> c.randomRatio = 1.5);
        assertRejected("does not apply", "x", FieldSpec.Type.STRING, c -> c.randomRatio = 0.5);
        assertRejected("ZIPF requires a cardinality", "x", FieldSpec.Type.BYTES,
                c -> c.distribution = FieldSpec.Distribution.ZIPF);
        assertRejected("length must be", "x", FieldSpec.Type.BYTES, c -> c.length = List.of(0, 4));
    }

    @Test
    public void thePayloadDatasetIsOneRawBytesField() {
        ResolvedDataset payload = DatasetResolver.payloadDataset(999, 0.25, 50, null);
        assertTrue(payload.isPayloadDataset());
        assertEquals(DatasetFormat.RAW, payload.format());
        ResolvedDataset.Field c = payload.fields().get(0);
        assertEquals(DatasetResolver.PAYLOAD_FIELD, c.name());
        assertEquals(FieldSpec.Type.BYTES, c.type());
        assertEquals(999, c.minLength());
        assertEquals(999, c.maxLength());
        assertEquals(50, c.cardinality());
        assertEquals(0.25, c.randomRatio(), 0);

        // A payload file is the only value.
        byte[] file = new byte[999];
        assertEquals(1, DatasetResolver.payloadDataset(999, 0.25, 50, file).fields().get(0).cardinality());
        assertThrows(IllegalArgumentException.class, () -> DatasetResolver.payloadDataset(10, 0.25, 50, file));
        assertThrows(IllegalArgumentException.class, () -> DatasetResolver.payloadDataset(999, 2.0, 50, null));
        assertThrows(IllegalArgumentException.class, () -> DatasetResolver.payloadDataset(999, 0.5, 0, null));
    }

    @Test
    public void invalidDatasetLevelSettingsAreRejected() {
        DatasetSpec spec = new DatasetSpec();
        spec.preset = "clicks";
        spec.keyField = "nope";
        assertThrows(IllegalArgumentException.class, () -> DatasetResolver.resolve(spec));

        DatasetSpec raw = new DatasetSpec();
        raw.preset = "clicks";
        raw.format = DatasetFormat.RAW;
        assertThrows(IllegalArgumentException.class, () -> DatasetResolver.resolve(raw));

        DatasetSpec unknown = new DatasetSpec();
        unknown.preset = "nope";
        assertThrows(IllegalArgumentException.class, () -> DatasetResolver.resolve(unknown));

        DatasetSpec traversal = new DatasetSpec();
        traversal.preset = "../dict/words";
        assertThrows(IllegalArgumentException.class, () -> DatasetResolver.resolve(traversal));

        assertThrows(IllegalArgumentException.class, () -> DatasetResolver.resolve(new DatasetSpec()));
    }

    private static void assertRejected(String message, String name, FieldSpec.Type type, Consumer<FieldSpec> config) {
        try {
            DatasetResolver.resolve(spec(DatasetFormat.AVRO, fields(name, field(type, config))));
            fail("expected rejection containing '" + message + "'");
        } catch (IllegalArgumentException e) {
            assertTrue(e.getMessage(), e.getMessage().contains(message));
            assertTrue(e.getMessage(), e.getMessage().contains("'" + name + "'"));
        }
    }

    private static ResolvedDataset.Field find(ResolvedDataset d, String name) {
        return d.fields().stream().filter(c -> c.name().equals(name)).findFirst().orElseThrow();
    }
}
