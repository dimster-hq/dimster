package dev.dimster.datagen;

import dev.dimster.datagen.spec.DatasetFormat;
import dev.dimster.datagen.spec.DatasetResolver;
import dev.dimster.datagen.spec.DatasetSpec;
import dev.dimster.datagen.spec.FieldSpec;
import dev.dimster.datagen.spec.ResolvedDataset;

import java.util.LinkedHashMap;
import java.util.function.Consumer;

/** Builders for dataset specs in tests. */
public final class TestSpecs {

    private TestSpecs() {
    }

    public static ResolvedDataset resolve(String preset, DatasetFormat format) {
        DatasetSpec spec = new DatasetSpec();
        spec.preset = preset;
        spec.format = format;
        return DatasetResolver.resolve(spec);
    }

    public static DatasetSpec spec(DatasetFormat format, LinkedHashMap<String, FieldSpec> fields) {
        DatasetSpec spec = new DatasetSpec();
        spec.format = format;
        spec.fields = fields;
        return spec;
    }

    public static LinkedHashMap<String, FieldSpec> fields(Object... nameAndSpec) {
        LinkedHashMap<String, FieldSpec> map = new LinkedHashMap<>();
        for (int i = 0; i < nameAndSpec.length; i += 2) {
            map.put((String) nameAndSpec[i], (FieldSpec) nameAndSpec[i + 1]);
        }
        return map;
    }

    public static FieldSpec field(FieldSpec.Type type, Consumer<FieldSpec> config) {
        FieldSpec c = new FieldSpec();
        c.type = type;
        config.accept(c);
        return c;
    }
}
