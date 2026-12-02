package dev.dimster.datagen.encoded;

import com.fasterxml.jackson.core.JsonFactory;
import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.core.JsonToken;
import dev.dimster.datagen.generate.FieldSink;
import dev.dimster.datagen.spec.ResolvedDataset;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.HexFormat;

/**
 * Decodes a JSON dataset record (see {@link JsonEncoder}) with Jackson's
 * streaming parser, as an application would, and streams its fields into a
 * {@link FieldSink}. Members must be in schema order, as the encoder writes
 * them; BYTES values (and the header) are hex strings.
 */
final class JsonDecoder {

    /** Thread-safe once configured; each call creates its own parser. */
    private static final JsonFactory FACTORY = new JsonFactory();

    private JsonDecoder() {
    }

    static void decode(byte[] value, ResolvedDataset dataset, FieldSink out) {
        try (JsonParser in = FACTORY.createParser(value)) {
            expect(in.nextToken() == JsonToken.START_OBJECT, "an object");
            member(in, ResolvedDataset.HEADER_FIELD);
            expect(in.nextToken() == JsonToken.VALUE_STRING, "a hex header");
            out.begin(HexFormat.of().parseHex(in.getText()));
            for (ResolvedDataset.Field c : dataset.fields()) {
                member(in, c.name());
                if (in.nextToken() == JsonToken.VALUE_NULL) {
                    out.writeNull();
                    continue;
                }
                switch (c.type()) {
                    case LONG, SEQUENCE, TIMESTAMP -> out.writeLong(in.getLongValue());
                    case INT -> out.writeInt(in.getIntValue());
                    case DOUBLE -> out.writeDouble(in.getDoubleValue());
                    case BOOLEAN -> out.writeBoolean(in.getBooleanValue());
                    case STRING -> out.writeString(in.getText().getBytes(StandardCharsets.UTF_8));
                    case BYTES -> out.writeBytes(HexFormat.of().parseHex(in.getText()));
                }
            }
            expect(in.nextToken() == JsonToken.END_OBJECT, "the end of the object");
            expect(in.nextToken() == null, "nothing after the object");
        } catch (IOException e) {
            throw new IllegalArgumentException("not a JSON record of this dataset: " + e.getMessage(), e);
        }
    }

    private static void member(JsonParser in, String name) throws IOException {
        expect(in.nextToken() == JsonToken.FIELD_NAME && name.equals(in.currentName()), "member '" + name + "'");
    }

    private static void expect(boolean condition, String what) {
        if (!condition) {
            throw new IllegalArgumentException("not a JSON record of this dataset: expected " + what);
        }
    }
}
