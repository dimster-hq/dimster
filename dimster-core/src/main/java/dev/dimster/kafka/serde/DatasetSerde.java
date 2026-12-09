package dev.dimster.kafka.serde;

import dev.dimster.datagen.spec.ResolvedDataset;

import java.util.Map;

/**
 * Wiring for Dimster's dataset value deserializer ({@link DatasetDeserializer}).
 *
 * <p>Kafka instantiates deserializers by class name, so the worker passes the
 * test point's {@link ResolvedDataset} object through the client properties
 * under {@link #DATASET_CONFIG}; Kafka hands it to {@code configure()}
 * unchanged. The key deliberately does not start with {@code dimster.},
 * which the worker strips from consumer properties.
 */
public final class DatasetSerde {

    /** Client property holding the {@link ResolvedDataset} object. */
    public static final String DATASET_CONFIG = "datagen.resolved.dataset";

    /**
     * Consumers of AVRO and JSON datasets: decode each record into a row
     * ({@code true}, the default) or only read its header ({@code false}).
     * Ignored for the payload dataset, whose records are opaque bytes.
     */
    public static final String DECODE_CONFIG = "dimster.decode";

    private DatasetSerde() {
    }

    /** The dataset passed in {@code configs}. */
    public static ResolvedDataset dataset(Map<String, ?> configs) {
        Object dataset = configs.get(DATASET_CONFIG);
        if (!(dataset instanceof ResolvedDataset resolved)) {
            throw new IllegalArgumentException("The dataset deserializer needs a ResolvedDataset in " + DATASET_CONFIG
                    + ", got " + (dataset == null ? "nothing" : dataset.getClass().getName()));
        }
        return resolved;
    }

    /** Whether a consumer with these properties decodes records ({@link #DECODE_CONFIG}). */
    public static boolean decode(Map<?, ?> props) {
        Object value = props.get(DECODE_CONFIG);
        return value == null || Boolean.parseBoolean(value.toString().trim());
    }
}
