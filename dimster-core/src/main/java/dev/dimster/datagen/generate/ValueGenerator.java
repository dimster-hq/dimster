package dev.dimster.datagen.generate;

import dev.dimster.datagen.spec.FieldSpec;
import dev.dimster.datagen.spec.ResolvedDataset;

import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.SplittableRandom;
import java.util.concurrent.atomic.AtomicReferenceArray;
import java.util.function.LongFunction;

/**
 * Generates a dataset's field values, independently of how records are then
 * encoded: built once per worker when a test point's {@link ResolvedDataset}
 * arrives, then asked for one {@link ValueStream} per producer thread.
 *
 * <p>It owns what is shared by all producer threads: the immutable
 * {@link RankSampler} distribution tables (so Zipf Vose alias tables are built
 * once per dataset instead of per producer), the rank-to-value mappings of
 * STRING and BYTES fields, and — for fields with at most
 * {@link #CACHE_MAX_CARDINALITY} values — a cache of the values so that
 * composite values (names, addresses, URLs) and random payloads are built
 * once rather than per row. Values are deterministic per rank, so threads
 * racing to fill the same cache slot store equal values; the
 * {@link AtomicReferenceArray} gives safe publication. Everything here is
 * thread-safe; per-thread state lives in {@link ValueStream}.
 */
public final class ValueGenerator {

    /** Fields with more values than this compute values per row instead of caching them. */
    static final int CACHE_MAX_CARDINALITY = 100_000;
    /** BYTES fields whose values could take more than this compute them per row instead. */
    static final long CACHE_MAX_BYTES = 64L << 20;

    private final ResolvedDataset dataset;
    /**
     * Per field: rank -> value for STRING fields and categorical BYTES
     * fields, null otherwise.
     */
    private final LongFunction<byte[]>[] rankValues;
    /**
     * Per field: shared immutable rank sampler for categorical integral,
     * STRING, and categorical BYTES fields; null otherwise.
     */
    private final RankSampler[] rankSamplers;

    @SuppressWarnings("unchecked")
    public ValueGenerator(ResolvedDataset dataset) {
        this.dataset = dataset;
        List<ResolvedDataset.Field> fields = dataset.fields();
        this.rankValues = new LongFunction[fields.size()];
        this.rankSamplers = new RankSampler[fields.size()];
        for (int i = 0; i < fields.size(); i++) {
            ResolvedDataset.Field c = fields.get(i);
            switch (c.type()) {
                case LONG, INT -> {
                    if (c.categorical()) {
                        rankSamplers[i] = RankSampler.of(c);
                    }
                }
                case STRING -> {
                    rankValues[i] = stringValuesFor(c);
                    rankSamplers[i] = RankSampler.of(c);
                }
                case BYTES -> {
                    if (c.categorical()) {
                        rankValues[i] = bytesValuesFor(c);
                        rankSamplers[i] = RankSampler.of(c);
                    }
                }
                default -> { }
            }
        }
    }

    public ResolvedDataset dataset() {
        return dataset;
    }

    /** Shared immutable rank sampler for {@code field}, or null if the field does not sample ranks. */
    public RankSampler rankSampler(int field) {
        return rankSamplers[field];
    }

    /**
     * The value stream of one producer thread.
     *
     * @param producerName the producer's stable name, unique across the test;
     *                     seeds the producer's random stream
     * @param producerIdx  the producer's index within its topic, unique per
     *                     topic across workers; makes SEQUENCE values unique
     *                     within a topic
     */
    public ValueStream newStream(String producerName, int producerIdx) {
        List<ResolvedDataset.Field> fields = dataset.fields();
        FieldGenerator[] generators = new FieldGenerator[fields.size()];
        for (int i = 0; i < generators.length; i++) {
            ResolvedDataset.Field c = fields.get(i);
            long fieldSeed = Hashing.fieldSeed(dataset.seed(), c.name());
            generators[i] = switch (c.type()) {
                case LONG, INT -> c.categorical()
                        ? new FieldGenerator.CategoricalIntegral(c, fieldSeed, rankSamplers[i])
                        : new FieldGenerator.RangeIntegral(c);
                case TIMESTAMP -> new FieldGenerator.Timestamp(c);
                case SEQUENCE -> new FieldGenerator.Sequence(c, producerIdx);
                case DOUBLE -> new FieldGenerator.DoubleField(c);
                case BOOLEAN -> new FieldGenerator.BooleanField(c);
                case STRING -> new FieldGenerator.StringField(c, rankSamplers[i], rankValues[i]);
                case BYTES -> new FieldGenerator.BytesField(c, rankSamplers[i], rankValues[i]);
            };
        }
        return new ValueStream(Hashing.producerSeed(dataset.seed(), producerName.hashCode()), generators,
                dataset.keyFieldIndex());
    }

    /**
     * Every value of a categorical BYTES field, indexed by rank, built
     * without the cache. For the payload dataset's prebuilt records.
     */
    public byte[][] allBytesValues(int field) {
        ResolvedDataset.Field c = dataset.fields().get(field);
        if (c.type() != FieldSpec.Type.BYTES || !c.categorical()) {
            throw new IllegalArgumentException("field " + c.name() + " is not a categorical BYTES field");
        }
        LongFunction<byte[]> values = bytesValueFunction(c);
        byte[][] all = new byte[(int) c.cardinality()][];
        for (int rank = 0; rank < all.length; rank++) {
            all[rank] = values.apply(rank);
        }
        return all;
    }

    private LongFunction<byte[]> stringValuesFor(ResolvedDataset.Field c) {
        if (c.values() != null) {
            byte[][] encoded = new byte[c.values().size()][];
            for (int j = 0; j < encoded.length; j++) {
                encoded[j] = c.values().get(j).getBytes(StandardCharsets.UTF_8);
            }
            return rank -> encoded[(int) rank];
        }
        StringValues values = StringValues.of(c.kind(), Hashing.fieldSeed(dataset.seed(), c.name()),
                c.minLength(), c.maxLength(), c.minWords(), c.maxWords());
        if (values instanceof StringValues.DictionaryValues || !c.categorical()
                || c.cardinality() > CACHE_MAX_CARDINALITY) {
            // Dictionary lookups are already O(1); unbounded and very large
            // fields would not fit a cache.
            return values::valueFor;
        }
        return cached(c, values::valueFor);
    }

    /**
     * Rank -> value for a categorical BYTES field: the fixed value, or bytes
     * from a random stream seeded by the rank, so every producer agrees on
     * each rank's value.
     */
    private LongFunction<byte[]> bytesValuesFor(ResolvedDataset.Field c) {
        LongFunction<byte[]> values = bytesValueFunction(c);
        if (c.fixedValue() != null || !cacheable(c)) {
            return values;
        }
        return cached(c, values);
    }

    /** The uncached rank -> value function of a categorical BYTES field. */
    private LongFunction<byte[]> bytesValueFunction(ResolvedDataset.Field c) {
        if (c.fixedValue() != null) {
            byte[] fixed = c.fixedValue();
            return rank -> fixed;
        }
        long fieldSeed = Hashing.fieldSeed(dataset.seed(), c.name());
        return rank -> FieldGenerator.BytesField.randomValue(
                new SplittableRandom(Hashing.rankSeed(fieldSeed, rank)),
                c.minLength(), c.maxLength(), c.randomRatio());
    }

    /** Whether all of a BYTES field's values fit the cache limits. */
    public static boolean cacheable(ResolvedDataset.Field c) {
        return c.cardinality() <= CACHE_MAX_CARDINALITY
                && c.cardinality() * (c.maxLength() + 1L) <= CACHE_MAX_BYTES;
    }

    /** Wraps a deterministic rank -> value function with a lazily filled, shared cache. */
    private static LongFunction<byte[]> cached(ResolvedDataset.Field c, LongFunction<byte[]> values) {
        AtomicReferenceArray<byte[]> cache = new AtomicReferenceArray<>((int) c.cardinality());
        return rank -> {
            int i = (int) rank;
            byte[] v = cache.get(i);
            if (v == null) {
                v = values.apply(rank);
                cache.set(i, v);
            }
            return v;
        };
    }
}
