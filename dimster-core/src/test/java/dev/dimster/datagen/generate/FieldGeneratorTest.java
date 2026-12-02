package dev.dimster.datagen.generate;

import dev.dimster.datagen.spec.DatasetFormat;
import dev.dimster.datagen.spec.DatasetResolver;
import dev.dimster.datagen.spec.FieldSpec;
import dev.dimster.datagen.spec.ResolvedDataset;
import org.junit.Test;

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
        FieldGenerator.CategoricalIntegral zone = new FieldGenerator.CategoricalIntegral(
                dataset.fields().get(0), Hashing.fieldSeed(0, "zone"));
        Set<Long> values = new HashSet<>();
        for (long rank = 0; rank < 265; rank++) {
            long v = zone.valueFor(rank);
            assertTrue(v >= 1 && v <= 265);
            values.add(v);
        }
        assertEquals(265, values.size());
        assertNotEquals("scrambled", 1L, zone.valueFor(0));
    }
}
