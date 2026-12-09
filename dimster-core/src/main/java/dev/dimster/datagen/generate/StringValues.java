package dev.dimster.datagen.generate;

import dev.dimster.datagen.spec.DatasetResolver;
import dev.dimster.datagen.spec.FieldSpec;

import dev.dimster.utils.distributor.ZipfSampler;

import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.SplittableRandom;

/**
 * Maps a rank to a STRING field's value, one implementation per value
 * {@link FieldSpec.Kind} family.
 *
 * <p>This is where cardinality is enforced. A field samples a rank in
 * [0, cardinality) and asks for {@link #valueFor(long)}, which is a pure
 * function of the field's seed and the rank. The same rank therefore yields
 * the same value on every producer, and a field can never produce more than
 * {@code cardinality} distinct values. Two ranks may map to the same value
 * for composite and formatted kinds, which is negligible when
 * {@link #valueSpace()} is much larger than the cardinality;
 * {@link DatasetResolver} rejects a cardinality above the value space.
 *
 * <ul>
 *   <li>Dictionary kinds return entry {@code rank} directly. Dictionaries are
 *       frequency-ordered, so a Zipf rank distribution gives realistic value
 *       frequencies ("Smith" is the most common last name).</li>
 *   <li>Composite and formatted kinds seed a generator with the rank and
 *       build the value from it, picking dictionary entries with a Zipf skew
 *       so that their parts also have realistic frequencies.</li>
 * </ul>
 * Implementations are immutable and shared by all producer threads.
 */
public abstract class StringValues {

    /** Returns the value for {@code rank}; the array must not be modified. */
    abstract byte[] valueFor(long rank);

    /** Number of distinct values this kind can produce (saturating at Long.MAX_VALUE). */
    abstract long valueSpace();

    /**
     * Builds the value mapping for a STRING field with a kind.
     *
     * @param fieldSeed see {@link Hashing#fieldSeed}
     */
    static StringValues of(FieldSpec.Kind kind, long fieldSeed,
                           int minLength, int maxLength, int minWords, int maxWords) {
        return switch (kind) {
            case FIRST_NAME -> new DictionaryValues(Dictionary.FIRST_NAMES);
            case LAST_NAME -> new DictionaryValues(Dictionary.LAST_NAMES);
            case CITY -> new DictionaryValues(Dictionary.CITIES);
            case COUNTRY -> new DictionaryValues(Dictionary.COUNTRIES);
            case DOMAIN -> new DictionaryValues(Dictionary.DOMAINS);
            case USER_AGENT -> new DictionaryValues(Dictionary.USER_AGENTS);
            case WORD -> new DictionaryValues(Dictionary.WORDS);
            case FULL_NAME -> new FullName(fieldSeed);
            case STREET_ADDRESS -> new StreetAddress(fieldSeed);
            case EMAIL -> new Email(fieldSeed);
            case URL -> new Url(fieldSeed);
            case SENTENCE -> new Sentence(fieldSeed, minWords, maxWords);
            case ALPHANUMERIC -> new Alphanumeric(fieldSeed, minLength, maxLength);
            case IP -> new Ip(fieldSeed);
            case UUID -> new Uuid(fieldSeed);
        };
    }

    /**
     * The value space of a kind computed directly from dictionary sizes and kind
     * constants without instantiating samplers or alias tables (used for validation).
     */
    public static long valueSpace(FieldSpec.Kind kind, int minLength, int maxLength, int minWords, int maxWords) {
        return switch (kind) {
            case FIRST_NAME -> Dictionary.FIRST_NAMES.size();
            case LAST_NAME -> Dictionary.LAST_NAMES.size();
            case CITY -> Dictionary.CITIES.size();
            case COUNTRY -> Dictionary.COUNTRIES.size();
            case DOMAIN -> Dictionary.DOMAINS.size();
            case USER_AGENT -> Dictionary.USER_AGENTS.size();
            case WORD -> Dictionary.WORDS.size();
            case FULL_NAME -> saturatingProduct(Dictionary.FIRST_NAMES.size(), Dictionary.LAST_NAMES.size());
            case STREET_ADDRESS -> saturatingProduct(
                    StreetAddress.MAX_NUMBER, Dictionary.STREET_NAMES.size(), Dictionary.STREET_SUFFIXES.size());
            case EMAIL -> saturatingProduct(
                    Dictionary.FIRST_NAMES.size(), Dictionary.LAST_NAMES.size(),
                    Dictionary.EMAIL_DOMAINS.size(), Email.PATTERNS);
            case URL -> saturatingProduct(Dictionary.DOMAINS.size(), Dictionary.WORDS.size());
            case SENTENCE -> saturatingPower(Dictionary.WORDS.size(), minWords);
            case ALPHANUMERIC -> saturatingPower(Alphanumeric.ALPHABET.length, maxLength);
            case IP -> 223L * 256 * 256 * 256;
            case UUID -> Long.MAX_VALUE;
        };
    }

    // ─── Dictionary kinds ────────────────────────────────────────────────

    /** Entry {@code rank} of a frequency-ordered dictionary. */
    static final class DictionaryValues extends StringValues {
        private final byte[][] entries;

        DictionaryValues(Dictionary dictionary) {
            this.entries = dictionary.entries();
        }

        @Override
        byte[] valueFor(long rank) {
            return entries[(int) rank];
        }

        @Override
        long valueSpace() {
            return entries.length;
        }
    }

    // ─── Composite kinds ─────────────────────────────────────────────────

    /**
     * A dictionary plus a Zipf sampler over it, for picking parts of a
     * composite value with realistic frequencies.
     */
    private record Part(byte[][] entries, ZipfSampler sampler) {
        Part(Dictionary dictionary, double skew) {
            this(dictionary.entries(), new ZipfSampler(dictionary.size(), skew));
        }

        byte[] pick(SplittableRandom rnd) {
            return entries[sampler.sample(rnd) - 1];
        }
    }

    /**
     * Lazily initialized, JVM-wide shared {@link Part} instances for composite
     * string kinds so each dictionary's Zipf alias table is built at most once
     * instead of per field / per dataset.
     */
    private enum SharedPart {
        FIRST_NAMES(Dictionary.FIRST_NAMES, 0.8),
        LAST_NAMES(Dictionary.LAST_NAMES, 0.8),
        STREET_NAMES(Dictionary.STREET_NAMES, 0.8),
        STREET_SUFFIXES(Dictionary.STREET_SUFFIXES, 1.2),
        EMAIL_DOMAINS(Dictionary.EMAIL_DOMAINS, 1.2),
        DOMAINS(Dictionary.DOMAINS, 1.0),
        WORDS(Dictionary.WORDS, 1.0);

        private final Dictionary dictionary;
        private final double skew;
        private volatile Part part;

        SharedPart(Dictionary dictionary, double skew) {
            this.dictionary = dictionary;
            this.skew = skew;
        }

        Part get() {
            Part p = part;
            if (p == null) {
                synchronized (this) {
                    p = part;
                    if (p == null) {
                        p = new Part(dictionary, skew);
                        part = p;
                    }
                }
            }
            return p;
        }
    }

    /** Base for kinds that build a value from a per-rank random generator. */
    private abstract static class Seeded extends StringValues {
        // Reused per thread so uncached high-cardinality fields (UUID, IP, etc.)
        // avoid allocating a fresh Builder + backing buffer on every row.
        private static final ThreadLocal<Builder> LOCAL_BUILDER = ThreadLocal.withInitial(Builder::new);
        private final long fieldSeed;

        Seeded(long fieldSeed) {
            this.fieldSeed = fieldSeed;
        }

        @Override
        final byte[] valueFor(long rank) {
            Builder out = LOCAL_BUILDER.get();
            out.reset();
            build(new SplittableRandom(Hashing.rankSeed(fieldSeed, rank)), out);
            return out.toArray();
        }

        abstract void build(SplittableRandom rnd, Builder out);
    }

    /** "Mary Smith". */
    static final class FullName extends Seeded {
        private final Part first = SharedPart.FIRST_NAMES.get();
        private final Part last = SharedPart.LAST_NAMES.get();

        FullName(long fieldSeed) {
            super(fieldSeed);
        }

        @Override
        void build(SplittableRandom rnd, Builder out) {
            out.append(first.pick(rnd)).append(' ').append(last.pick(rnd));
        }

        @Override
        long valueSpace() {
            return StringValues.valueSpace(FieldSpec.Kind.FULL_NAME, 0, 0, 0, 0);
        }
    }

    /** "1234 Oak Avenue". */
    static final class StreetAddress extends Seeded {
        private static final int MAX_NUMBER = 9999;
        // Initialization-on-demand holder so the alias table is built once and never during valueSpace().
        private static final class NumberSamplerHolder {
            static final ZipfSampler INSTANCE = new ZipfSampler(MAX_NUMBER, 0.5);
        }
        private final ZipfSampler number = NumberSamplerHolder.INSTANCE;
        private final Part street = SharedPart.STREET_NAMES.get();
        private final Part suffix = SharedPart.STREET_SUFFIXES.get();

        StreetAddress(long fieldSeed) {
            super(fieldSeed);
        }

        @Override
        void build(SplittableRandom rnd, Builder out) {
            out.append(number.sample(rnd)).append(' ')
                    .append(street.pick(rnd)).append(' ')
                    .append(suffix.pick(rnd));
        }

        @Override
        long valueSpace() {
            return StringValues.valueSpace(FieldSpec.Kind.STREET_ADDRESS, 0, 0, 0, 0);
        }
    }

    /** "mary.smith@gmail.com", "msmith@...", "mary_smith1987@...", etc. */
    static final class Email extends Seeded {
        private static final int PATTERNS = 5;
        private final Part first = SharedPart.FIRST_NAMES.get();
        private final Part last = SharedPart.LAST_NAMES.get();
        private final Part domain = SharedPart.EMAIL_DOMAINS.get();

        Email(long fieldSeed) {
            super(fieldSeed);
        }

        @Override
        void build(SplittableRandom rnd, Builder out) {
            byte[] f = first.pick(rnd);
            byte[] l = last.pick(rnd);
            int pattern = rnd.nextInt(10);
            if (pattern < 4) {
                out.appendLower(f).append('.').appendLower(l);
            } else if (pattern < 6) {
                out.appendLower(f).appendLower(l);
            } else if (pattern < 8) {
                if (f.length > 0) {
                    out.appendLowerByte(f[0]);
                }
                out.appendLower(l);
            } else if (pattern < 9) {
                out.appendLower(f).append('.').appendLower(l).append(rnd.nextInt(10, 100));
            } else {
                out.appendLower(f).append('_').appendLower(l).append(rnd.nextInt(1950, 2011));
            }
            out.append('@').append(domain.pick(rnd));
        }

        @Override
        long valueSpace() {
            return StringValues.valueSpace(FieldSpec.Kind.EMAIL, 0, 0, 0, 0);
        }
    }

    /** "https://www.amazon.com/time/house?id=4821". */
    static final class Url extends Seeded {
        private final Part domain = SharedPart.DOMAINS.get();
        private final Part word = SharedPart.WORDS.get();

        Url(long fieldSeed) {
            super(fieldSeed);
        }

        @Override
        void build(SplittableRandom rnd, Builder out) {
            out.append("https://www.").append(domain.pick(rnd));
            int segments = rnd.nextInt(1, 4);
            for (int i = 0; i < segments; i++) {
                out.append('/').append(word.pick(rnd));
            }
            if (rnd.nextInt(10) < 3) {
                out.append("?id=").append(rnd.nextInt(1, 100_000));
            }
        }

        @Override
        long valueSpace() {
            return StringValues.valueSpace(FieldSpec.Kind.URL, 0, 0, 0, 0);
        }
    }

    /** "The house was not far from the old road." */
    static final class Sentence extends Seeded {
        private final Part word = SharedPart.WORDS.get();
        private final int minWords;
        private final int maxWords;

        Sentence(long fieldSeed, int minWords, int maxWords) {
            super(fieldSeed);
            this.minWords = minWords;
            this.maxWords = maxWords;
        }

        @Override
        void build(SplittableRandom rnd, Builder out) {
            int n = rnd.nextInt(minWords, maxWords + 1);
            for (int i = 0; i < n; i++) {
                byte[] w = word.pick(rnd);
                if (i == 0) {
                    out.appendCapitalised(w);
                } else {
                    out.append(' ').append(w);
                }
            }
            out.append('.');
        }

        @Override
        long valueSpace() {
            return StringValues.valueSpace(FieldSpec.Kind.SENTENCE, 0, 0, minWords, maxWords);
        }
    }

    // ─── Formatted kinds ─────────────────────────────────────────────────

    /** Random [A-Za-z0-9] of a length in [minLength, maxLength]. */
    static final class Alphanumeric extends Seeded {
        private static final byte[] ALPHABET =
                "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789".getBytes(StandardCharsets.US_ASCII);
        private final int minLength;
        private final int maxLength;

        Alphanumeric(long fieldSeed, int minLength, int maxLength) {
            super(fieldSeed);
            this.minLength = minLength;
            this.maxLength = maxLength;
        }

        @Override
        void build(SplittableRandom rnd, Builder out) {
            int n = rnd.nextInt(minLength, maxLength + 1);
            for (int i = 0; i < n; i++) {
                out.append(ALPHABET[rnd.nextInt(ALPHABET.length)]);
            }
        }

        @Override
        long valueSpace() {
            return saturatingPower(ALPHABET.length, maxLength);
        }
    }

    /** A public-looking IPv4 address, first octet in [1, 223]. */
    static final class Ip extends Seeded {
        Ip(long fieldSeed) {
            super(fieldSeed);
        }

        @Override
        void build(SplittableRandom rnd, Builder out) {
            out.append(rnd.nextInt(1, 224)).append('.')
                    .append(rnd.nextInt(256)).append('.')
                    .append(rnd.nextInt(256)).append('.')
                    .append(rnd.nextInt(256));
        }

        @Override
        long valueSpace() {
            return 223L * 256 * 256 * 256;
        }
    }

    /** A version 4 UUID in canonical form. */
    static final class Uuid extends Seeded {
        private static final byte[] HEX = "0123456789abcdef".getBytes(StandardCharsets.US_ASCII);

        Uuid(long fieldSeed) {
            super(fieldSeed);
        }

        @Override
        void build(SplittableRandom rnd, Builder out) {
            long msb = (rnd.nextLong() & ~0xF000L) | 0x4000L;                       // version 4
            long lsb = (rnd.nextLong() & 0x3FFFFFFFFFFFFFFFL) | 0x8000000000000000L; // IETF variant
            // Format directly into out (8-4-4-4-12 lowercase hex), matching UUID.toString() byte-for-byte.
            out.appendHex(msb >>> 32, 8, HEX).append('-')
                    .appendHex(msb >>> 16, 4, HEX).append('-')
                    .appendHex(msb, 4, HEX).append('-')
                    .appendHex(lsb >>> 48, 4, HEX).append('-')
                    .appendHex(lsb, 12, HEX);
        }

        @Override
        long valueSpace() {
            return Long.MAX_VALUE;
        }
    }

    // ─── Helpers ─────────────────────────────────────────────────────────

    static long saturatingProduct(long... factors) {
        long p = 1;
        for (long f : factors) {
            if (f != 0 && p > Long.MAX_VALUE / f) {
                return Long.MAX_VALUE;
            }
            p *= f;
        }
        return p;
    }

    static long saturatingPower(long base, int exponent) {
        long p = 1;
        for (int i = 0; i < exponent; i++) {
            p = saturatingProduct(p, base);
        }
        return p;
    }

    /** Minimal growable byte array for assembling ASCII/UTF-8 values. */
    static final class Builder {
        private static final byte[] INT_MIN_BYTES = "-2147483648".getBytes(StandardCharsets.US_ASCII);
        private byte[] buf = new byte[64];
        private int len;

        void reset() {
            len = 0;
        }

        Builder append(byte[] bytes) {
            ensure(bytes.length);
            System.arraycopy(bytes, 0, buf, len, bytes.length);
            len += bytes.length;
            return this;
        }

        Builder append(String ascii) {
            ensure(ascii.length());
            for (int i = 0; i < ascii.length(); i++) {
                buf[len++] = (byte) ascii.charAt(i);
            }
            return this;
        }

        Builder append(char c) {
            return append((byte) c);
        }

        Builder append(byte b) {
            ensure(1);
            buf[len++] = b;
            return this;
        }

        /** Formats a signed base-10 int directly into {@code buf} without String allocation. */
        Builder append(int n) {
            if (n == 0) {
                return append((byte) '0');
            }
            if (n == Integer.MIN_VALUE) {
                return append(INT_MIN_BYTES);
            }
            ensure(11);
            if (n < 0) {
                buf[len++] = '-';
                n = -n;
            }
            int start = len;
            while (n > 0) {
                int q = n / 10;
                buf[len++] = (byte) ('0' + (n - q * 10));
                n = q;
            }
            for (int lo = start, hi = len - 1; lo < hi; lo++, hi--) {
                byte tmp = buf[lo];
                buf[lo] = buf[hi];
                buf[hi] = tmp;
            }
            return this;
        }

        /** Appends the lowest {@code digits} hex nibbles of {@code value}, big-endian. */
        Builder appendHex(long value, int digits, byte[] hexAlphabet) {
            ensure(digits);
            for (int shift = (digits - 1) * 4; shift >= 0; shift -= 4) {
                buf[len++] = hexAlphabet[(int) ((value >>> shift) & 0xFL)];
            }
            return this;
        }

        Builder appendLowerByte(byte b) {
            ensure(1);
            buf[len++] = (b >= 'A' && b <= 'Z') ? (byte) (b + 32) : b;
            return this;
        }

        /** Appends with ASCII letters lowercased (dictionaries are ASCII). */
        Builder appendLower(byte[] bytes) {
            ensure(bytes.length);
            for (byte b : bytes) {
                buf[len++] = (b >= 'A' && b <= 'Z') ? (byte) (b + 32) : b;
            }
            return this;
        }

        /** Appends with the first ASCII letter uppercased. */
        Builder appendCapitalised(byte[] bytes) {
            int start = len;
            append(bytes);
            if (len > start && buf[start] >= 'a' && buf[start] <= 'z') {
                buf[start] -= 32;
            }
            return this;
        }

        byte[] toArray() {
            return Arrays.copyOf(buf, len);
        }

        private void ensure(int extra) {
            if (len + extra > buf.length) {
                buf = Arrays.copyOf(buf, Math.max(buf.length * 2, len + extra));
            }
        }
    }
}
