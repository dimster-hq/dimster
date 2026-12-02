package dev.dimster.flink.runner;

import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.catalog.DataTypeFactory;
import org.apache.flink.table.functions.FunctionDefinition;
import org.apache.flink.table.functions.ScalarFunction;
import org.apache.flink.table.types.DataType;
import org.apache.flink.table.types.inference.ArgumentCount;
import org.apache.flink.table.types.inference.CallContext;
import org.apache.flink.table.types.inference.ConstantArgumentCount;
import org.apache.flink.table.types.inference.InputTypeStrategy;
import org.apache.flink.table.types.inference.Signature;
import org.apache.flink.table.types.inference.TypeInference;
import org.apache.flink.table.types.inference.TypeStrategies;
import org.apache.flink.table.types.utils.DataTypeUtils;

import java.nio.ByteBuffer;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;

/**
 * Stamps each output record with the time the Flink job emitted it, so that
 * consumers can split end-to-end latency into producer → Flink and
 * Flink → consumer. The stamp is the {@value #HEADER} Kafka header: 8 bytes,
 * big-endian microseconds since the epoch. {@code dev.dimster.flink.FlinkEmitTime}
 * in dimster-core decodes it; the name and encoding are the contract between
 * the modules, which share no classes.
 *
 * <p>{@link DimsterSqlJob} appends it to the projection that feeds the sink,
 * so the stamp is taken after the workload's query and before the Kafka sink
 * serializes and sends the record. The record timestamp stays the producer's,
 * so end-to-end latency is unchanged.
 *
 * <p>It also takes any number of arguments of any type and ignores them. With
 * {@code outputColumns: DIMSTER_ONLY}, {@link DimsterSqlJob} passes it the
 * query's data columns, which the sink doesn't write. This is a hack: the
 * call is just a place for the columns to reach the sink. Without it the
 * planner prunes every column the sink doesn't write, both the expressions
 * that compute them and the source columns they read, and pushes only the
 * remaining few down to the source. The job would then not run the
 * workload's query, and a source with projection pushdown would read the
 * same few columns from Kafka whatever the query selects.
 */
public final class EmitTimeHeaders extends ScalarFunction {

    public static final String HEADER = "dimster-flink-emit";

    /**
     * Any arguments, passed in Flink's internal data structures (for example
     * {@code StringData} rather than {@code String}), so ignoring them costs
     * no per-row conversion.
     */
    private static final InputTypeStrategy ANY_INTERNAL = new InputTypeStrategy() {
        @Override
        public ArgumentCount getArgumentCount() {
            return ConstantArgumentCount.any();
        }

        @Override
        public Optional<List<DataType>> inferInputTypes(CallContext callContext, boolean throwOnFailure) {
            return Optional.of(callContext.getArgumentDataTypes().stream()
                    .map(DataTypeUtils::toInternalDataType)
                    .toList());
        }

        @Override
        public List<Signature> getExpectedSignatures(FunctionDefinition definition) {
            return List.of(Signature.of(Signature.Argument.of("*")));
        }
    };

    /** The sink's {@code headers} metadata column: just the emit time. */
    public Map<String, byte[]> eval(Object... ignored) {
        return Map.of(HEADER, encode(Instant.now()));
    }

    static byte[] encode(Instant time) {
        long micros = time.getEpochSecond() * 1_000_000L + time.getNano() / 1_000;
        return ByteBuffer.allocate(Long.BYTES).putLong(micros).array();
    }

    @Override
    public TypeInference getTypeInference(DataTypeFactory typeFactory) {
        return TypeInference.newBuilder()
                .inputTypeStrategy(ANY_INTERNAL)
                .outputTypeStrategy(TypeStrategies.explicit(DataTypes.MAP(DataTypes.STRING(), DataTypes.BYTES())))
                .build();
    }

    /** The planner must call it for every row, not fold it to a constant. */
    @Override
    public boolean isDeterministic() {
        return false;
    }
}
