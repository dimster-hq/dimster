package dev.dimster.datagen.generate;

import dev.dimster.datagen.spec.FieldSpec;
import org.junit.Test;

import java.nio.charset.StandardCharsets;
import java.util.HashSet;
import java.util.Set;
import java.util.regex.Pattern;

import static org.junit.Assert.*;

/** Checks the shape, determinism and value space of each string kind. */
public class StringValuesTest {

    private static final long SEED = Hashing.fieldSeed(42, "col");

    @Test
    public void everyKindIsDeterministicPerRankAndSeed() {
        for (FieldSpec.Kind kind : FieldSpec.Kind.values()) {
            StringValues a = StringValues.of(kind, SEED, 8, 16, 5, 15);
            StringValues b = StringValues.of(kind, SEED, 8, 16, 5, 15);
            StringValues other = StringValues.of(kind, Hashing.fieldSeed(43, "col"), 8, 16, 5, 15);
            int differing = 0;
            for (long rank = 0; rank < 20; rank++) {
                assertArrayEquals(kind + " rank " + rank, a.valueFor(rank), b.valueFor(rank));
                if (!new String(a.valueFor(rank)).equals(new String(other.valueFor(rank)))) {
                    differing++;
                }
            }
            if (a instanceof StringValues.DictionaryValues) {
                assertEquals(kind + ": dictionaries ignore the seed", 0, differing);
            } else {
                assertTrue(kind + ": the seed changes values", differing > 10);
            }
        }
    }

    @Test
    public void valuesHaveTheExpectedShape() {
        assertShape(FieldSpec.Kind.EMAIL, "[a-z]+[._]?[a-z]+[0-9]*@[a-z0-9.]+\\.[a-z]+");
        assertShape(FieldSpec.Kind.IP, "(\\d{1,3}\\.){3}\\d{1,3}");
        assertShape(FieldSpec.Kind.UUID, "[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}");
        assertShape(FieldSpec.Kind.FULL_NAME, "[A-Z][a-z]+ [A-Z][a-z'-]+");
        assertShape(FieldSpec.Kind.STREET_ADDRESS, "\\d{1,4} [A-Z][A-Za-z ]+ [A-Z][a-z]+");
        assertShape(FieldSpec.Kind.URL, "https://www\\.[a-z0-9.-]+(/[a-z]+){1,3}(\\?id=\\d+)?");
        assertShape(FieldSpec.Kind.SENTENCE, "[A-Z][a-z]*( [a-z]+){4,14}\\.");
        assertShape(FieldSpec.Kind.ALPHANUMERIC, "[A-Za-z0-9]{8,16}");

        for (long rank = 0; rank < 200; rank++) {
            String ip = string(FieldSpec.Kind.IP, rank);
            for (String octet : ip.split("\\.")) {
                assertTrue(ip, Integer.parseInt(octet) <= 255);
            }
            java.util.UUID.fromString(string(FieldSpec.Kind.UUID, rank));
        }
    }

    @Test
    public void dictionaryKindsIndexTheFrequencyOrderedDictionary() {
        assertEquals("Smith", string(FieldSpec.Kind.LAST_NAME, 0));
        assertEquals("James", string(FieldSpec.Kind.FIRST_NAME, 0));
        assertEquals("the", string(FieldSpec.Kind.WORD, 0));
        assertEquals(5000, StringValues.of(FieldSpec.Kind.LAST_NAME, SEED, 8, 16, 5, 15).valueSpace());
    }

    @Test
    public void dictionariesHaveNoDuplicates() {
        for (Dictionary d : Dictionary.values()) {
            Set<String> seen = new HashSet<>();
            for (byte[] entry : d.entries()) {
                assertTrue(d + " duplicate " + new String(entry), seen.add(new String(entry, StandardCharsets.UTF_8)));
            }
            assertTrue(d + " is empty", d.size() > 0);
        }
    }

    @Test
    public void valueSpacesReflectTheKind() {
        assertEquals(2000L * 5000, StringValues.valueSpace(FieldSpec.Kind.FULL_NAME, 8, 16, 5, 15));
        assertEquals(62L * 62, StringValues.valueSpace(FieldSpec.Kind.ALPHANUMERIC, 1, 2, 5, 15));
        assertEquals(Long.MAX_VALUE, StringValues.valueSpace(FieldSpec.Kind.ALPHANUMERIC, 8, 16, 5, 15));
        // 3000 words, at least 5 per sentence.
        assertEquals(243_000_000_000_000_000L, StringValues.valueSpace(FieldSpec.Kind.SENTENCE, 8, 16, 5, 15));
        assertEquals(Long.MAX_VALUE, StringValues.valueSpace(FieldSpec.Kind.SENTENCE, 8, 16, 6, 15));
    }

    @Test
    public void staticValueSpaceMatchesEveryKindInstanceWithoutBuildingSamplers() {
        for (FieldSpec.Kind kind : FieldSpec.Kind.values()) {
            long staticSpace = StringValues.valueSpace(kind, 8, 16, 5, 15);
            long instanceSpace = StringValues.of(kind, SEED, 8, 16, 5, 15).valueSpace();
            assertEquals("static vs instance valueSpace mismatch for " + kind, instanceSpace, staticSpace);
        }
    }

    @Test
    public void compositeKindsShareStaticPartsAcrossSeeds() throws Exception {
        StringValues fullNameA = StringValues.of(FieldSpec.Kind.FULL_NAME, SEED, 8, 16, 5, 15);
        StringValues fullNameB = StringValues.of(FieldSpec.Kind.FULL_NAME, SEED + 1, 8, 16, 5, 15);
        StringValues email = StringValues.of(FieldSpec.Kind.EMAIL, SEED + 2, 8, 16, 5, 15);
        StringValues url = StringValues.of(FieldSpec.Kind.URL, SEED + 3, 8, 16, 5, 15);
        StringValues sentence = StringValues.of(FieldSpec.Kind.SENTENCE, SEED + 4, 8, 16, 5, 15);
        StringValues addrA = StringValues.of(FieldSpec.Kind.STREET_ADDRESS, SEED + 5, 8, 16, 5, 15);
        StringValues addrB = StringValues.of(FieldSpec.Kind.STREET_ADDRESS, SEED + 6, 8, 16, 5, 15);

        assertSame(readField(fullNameA, "first"), readField(fullNameB, "first"));
        assertSame(readField(fullNameA, "first"), readField(email, "first"));
        assertSame(readField(fullNameA, "last"), readField(email, "last"));
        assertSame(readField(url, "word"), readField(sentence, "word"));
        assertSame(readField(addrA, "number"), readField(addrB, "number"));
        assertSame(readField(addrA, "street"), readField(addrB, "street"));
    }

    private static Object readField(Object target, String name) throws Exception {
        var f = target.getClass().getDeclaredField(name);
        f.setAccessible(true);
        return f.get(target);
    }

    @Test
    public void uuidFormattingMatchesJdkUuidToStringByteForByte() {
        StringValues uuids = StringValues.of(FieldSpec.Kind.UUID, SEED, 8, 16, 5, 15);
        for (long rank = 0; rank < 1_000; rank++) {
            var rnd = new java.util.SplittableRandom(Hashing.rankSeed(SEED, rank));
            long msb = (rnd.nextLong() & ~0xF000L) | 0x4000L;
            long lsb = (rnd.nextLong() & 0x3FFFFFFFFFFFFFFFL) | 0x8000000000000000L;
            String expected = new java.util.UUID(msb, lsb).toString();
            String actual = new String(uuids.valueFor(rank), StandardCharsets.UTF_8);
            assertEquals("rank " + rank, expected, actual);
        }
    }

    private static void assertShape(FieldSpec.Kind kind, String regex) {
        Pattern p = Pattern.compile(regex);
        for (long rank = 0; rank < 500; rank++) {
            String v = string(kind, rank);
            assertTrue(kind + " value '" + v + "' doesn't match " + regex, p.matcher(v).matches());
        }
    }

    private static String string(FieldSpec.Kind kind, long rank) {
        return new String(StringValues.of(kind, SEED, 8, 16, 5, 15).valueFor(rank), StandardCharsets.UTF_8);
    }
}
