package dev.dimster.datagen.generate;

import dev.dimster.datagen.DatasetGenerator;
import dev.dimster.datagen.spec.DatasetFormat;
import dev.dimster.datagen.spec.DatasetResolver;
import dev.dimster.datagen.spec.FieldSpec;
import dev.dimster.datagen.spec.ResolvedDataset;
import org.junit.Test;

import java.lang.reflect.Field;
import java.util.HashSet;
import java.util.Set;

import static dev.dimster.datagen.TestSpecs.field;
import static dev.dimster.datagen.TestSpecs.fields;
import static dev.dimster.datagen.TestSpecs.spec;
import static org.junit.Assert.*;

/** Properties of individual field generators that the record-level tests can't see. */
public class FieldGeneratorTest {

    @Test
    public void scrambledIntegersArePermutationsOfTheDomain() {
        ResolvedDataset dataset = DatasetResolver.resolve(spec(DatasetFormat.JSON, fields(
                "zone", field(FieldSpec.Type.INT, c -> { c.min = 1.0; c.max = 265.0; c.cardinality = 265L; }))));
        ResolvedDataset.Field field = dataset.fields().get(0);
        FieldGenerator.CategoricalIntegral zone = new FieldGenerator.CategoricalIntegral(
                field, Hashing.fieldSeed(0, "zone"), RankSampler.of(field));
        Set<Long> values = new HashSet<>();
        for (long rank = 0; rank < 265; rank++) {
            long v = zone.valueFor(rank);
            assertTrue(v >= 1 && v <= 265);
            values.add(v);
        }
        assertEquals(265, values.size());
        assertNotEquals("scrambled", 1L, zone.valueFor(0));
    }

    @Test
    public void valueGeneratorSharesPrebuiltRankSamplersAcrossAllStreams() throws Exception {
        ResolvedDataset dataset = DatasetResolver.resolve(spec(DatasetFormat.JSON, fields(
                "cat_int", field(FieldSpec.Type.INT, c -> {
                    c.min = 1.0; c.max = 50_000.0; c.cardinality = 50_000L;
                    c.distribution = FieldSpec.Distribution.ZIPF; c.skew = 1.1;
                }),
                "cat_str", field(FieldSpec.Type.STRING, c -> {
                    c.kind = FieldSpec.Kind.LAST_NAME; c.cardinality = 5_000L;
                    c.distribution = FieldSpec.Distribution.ZIPF; c.skew = 1.0;
                }),
                "cat_bytes", field(FieldSpec.Type.BYTES, c -> {
                    c.length = java.util.List.of(16, 16); c.cardinality = 1_000L;
                    c.distribution = FieldSpec.Distribution.ZIPF; c.skew = 0.9;
                }),
                "range_int", field(FieldSpec.Type.INT, c -> { c.min = 0.0; c.max = 100.0; }))));

        ValueGenerator vg = new ValueGenerator(dataset);
        assertNotNull(vg.rankSampler(0));
        assertNotNull(vg.rankSampler(1));
        assertNotNull(vg.rankSampler(2));
        assertNull("non-categorical integral field should not have a RankSampler", vg.rankSampler(3));

        ValueStream s1 = vg.newStream("producer-0", 0);
        ValueStream s2 = vg.newStream("producer-1", 1);

        Field fieldsField = ValueStream.class.getDeclaredField("fields");
        fieldsField.setAccessible(true);
        FieldGenerator[] g1 = (FieldGenerator[]) fieldsField.get(s1);
        FieldGenerator[] g2 = (FieldGenerator[]) fieldsField.get(s2);

        for (int i = 0; i < 3; i++) {
            Field ranksField = g1[i].getClass().getDeclaredField("ranks");
            ranksField.setAccessible(true);
            Object r1 = ranksField.get(g1[i]);
            Object r2 = ranksField.get(g2[i]);
            assertSame("stream 1 must reuse ValueGenerator's RankSampler for field " + i, vg.rankSampler(i), r1);
            assertSame("stream 2 must reuse ValueGenerator's RankSampler for field " + i, vg.rankSampler(i), r2);
        }

        // Creating 500 streams must be O(P * F) pointer wiring, not rebuilding 500 * 50k alias tables.
        long startNs = System.nanoTime();
        for (int p = 0; p < 500; p++) {
            vg.newStream("producer-" + p, p);
        }
        long elapsedMs = (System.nanoTime() - startNs) / 1_000_000L;
        assertTrue("500 newStream() calls on 50k-Zipf fields should be fast, took " + elapsedMs + "ms",
                elapsedMs < 1_000);
    }

    @Test
    public void prebuiltRecordsReusesValueGeneratorRankSampler() throws Exception {
        ResolvedDataset payload = DatasetResolver.payloadDataset(64, 0.5, 1024, null);
        DatasetGenerator dg = new DatasetGenerator(payload);

        Field valuesField = DatasetGenerator.class.getDeclaredField("values");
        valuesField.setAccessible(true);
        ValueGenerator vg = (ValueGenerator) valuesField.get(dg);

        Field prebuiltField = DatasetGenerator.class.getDeclaredField("prebuilt");
        prebuiltField.setAccessible(true);
        Object prebuilt = prebuiltField.get(dg);
        assertNotNull(prebuilt);

        Field ranksField = prebuilt.getClass().getDeclaredField("ranks");
        ranksField.setAccessible(true);
        assertSame("PrebuiltRecords must reuse ValueGenerator's RankSampler",
                vg.rankSampler(0), ranksField.get(prebuilt));
    }
}
