package dev.dimster.datagen.spec;

import com.fasterxml.jackson.annotation.JsonInclude;

import java.util.LinkedHashMap;

/**
 * The {@code dataset} section of a workload: which synthetic rows producers
 * send instead of the default payload dataset (random opaque bytes).
 *
 * <p>A dataset is either a named preset ({@code clicks}, {@code orders},
 * {@code taxi}, {@code wide50}; YAML resources under {@code datagen/presets/}), inline
 * {@link #fields}, or a preset with inline fields merged onto it by name.
 * Every record is encoded as {@code {_dimster: bytes, <fields>...}} in
 * {@link #format}, where {@code _dimster} is Dimster's own message header
 * (message type, plus correctness fields in correctness mode).
 *
 * <p>This is configuration only. {@link DatasetResolver} turns it into an
 * immutable, validated {@link ResolvedDataset}, which is what the coordinator
 * ships to workers and what the generators read.
 */
@JsonInclude(JsonInclude.Include.NON_NULL)
public class DatasetSpec {

    /** Optional preset name; inline {@link #fields} are merged onto it. */
    public String preset;

    /** What producers send: AVRO (the default) or JSON bytes. */
    public DatasetFormat format;

    /**
     * Seed for value generation. With the same seed, a field's rank-to-value
     * mapping is identical on every producer and every run. Default 0.
     */
    public Long seed;

    /** Optional field whose value becomes the record key (with the KEY_FIELD distributor). */
    public String keyField;

    /** Field definitions in schema order. Jackson preserves YAML order in a LinkedHashMap. */
    public LinkedHashMap<String, FieldSpec> fields;

    /**
     * This dataset with a scenario's {@code override} applied: each set
     * property replaces this one's, and its fields are merged onto these by
     * name, property by property, with new fields appended. An override that
     * names a different preset is a whole dataset definition of its own and
     * is returned as is.
     */
    public DatasetSpec mergedWith(DatasetSpec override) {
        if (override.preset != null && !override.preset.equals(preset)) {
            return override;
        }
        DatasetSpec m = new DatasetSpec();
        m.preset = preset;
        m.format = override.format != null ? override.format : format;
        m.seed = override.seed != null ? override.seed : seed;
        m.keyField = override.keyField != null ? override.keyField : keyField;
        if (fields != null || override.fields != null) {
            m.fields = fields != null ? new LinkedHashMap<>(fields) : new LinkedHashMap<>();
            if (override.fields != null) {
                override.fields.forEach((name, field) -> m.fields.merge(name, field, FieldSpec::mergedWith));
            }
        }
        return m;
    }
}
