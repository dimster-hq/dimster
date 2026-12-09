package dev.dimster.datagen.spec;

/**
 * What producers give the Kafka client for each record of a dataset. Every
 * record has the schema {@code {_dimster: bytes, <fields>...}}, where
 * {@code _dimster} is Dimster's own header (see {@link ResolvedDataset}).
 * <ul>
 *   <li>{@link #AVRO} and {@link #JSON}: the record encoded as bytes, which
 *       the client sends as an opaque value. Consumers may decode them back
 *       into rows ({@code dimster.decode}).</li>
 *   <li>{@link #RAW}: the default payload dataset, the header followed by
 *       opaque payload bytes. Used only when a workload has no dataset; not
 *       selectable.</li>
 * </ul>
 */
public enum DatasetFormat {

    RAW,
    AVRO,
    JSON;
}
