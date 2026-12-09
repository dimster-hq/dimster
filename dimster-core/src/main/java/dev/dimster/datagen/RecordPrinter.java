package dev.dimster.datagen;

import dev.dimster.MessageType;
import dev.dimster.datagen.encoded.ByteDecoder;
import dev.dimster.datagen.encoded.EncodedHeader;
import dev.dimster.datagen.encoded.JsonEncoder;
import dev.dimster.datagen.row.DatasetRow;
import dev.dimster.datagen.spec.DatasetFormat;
import dev.dimster.datagen.spec.ResolvedDataset;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.HexFormat;

/**
 * Renders record values as readable text for {@code engineConfig.printContents}.
 *
 * <ul>
 *   <li>JSON dataset records are printed as they are.</li>
 *   <li>Avro dataset records are decoded with the dataset's schema and
 *       printed in the same JSON form, so both formats read alike.</li>
 *   <li>Rows (records a consumer decoded) are printed in the JSON form,
 *       omitting any absent fields.</li>
 *   <li>RAW records (the payload dataset) are mostly random bytes, so only
 *       their message type, size and first bytes are shown.</li>
 *   <li>Avro records of a Flink job's output have the SQL's columns, not the
 *       dataset's, so only their message type and size are shown.</li>
 * </ul>
 * Printing is only allowed at low rates (the engines force it off above
 * 50 msg/s), so rendering allocates freely and is thread-safe by building
 * everything per call.
 */
public final class RecordPrinter {

    /** Longer renderings are cut, so a single log line stays readable. */
    static final int MAX_CHARS = 2000;
    private static final int RAW_PREFIX_BYTES = 16;

    private final ResolvedDataset dataset;
    /** False for records whose fields differ from the dataset's (a Flink job's output). */
    private final boolean schemaKnown;

    /** @param dataset the test point's dataset */
    public RecordPrinter(ResolvedDataset dataset) {
        this(dataset, true);
    }

    private RecordPrinter(ResolvedDataset dataset, boolean schemaKnown) {
        this.dataset = dataset;
        this.schemaKnown = schemaKnown;
    }

    /**
     * A printer for records in the dataset's format whose fields Dimster
     * doesn't know, such as a Flink job's output: JSON is still printed as
     * is, but Avro can't be decoded, so only the message type and size are shown.
     */
    public static RecordPrinter forTransformedRecords(ResolvedDataset dataset) {
        return new RecordPrinter(dataset, false);
    }

    /** {@code key=<key> value=<rendered value>}, for appending to a log line. */
    public String describe(String key, Object value) {
        return "key=" + key + " value=" + render(value);
    }

    /**
     * The suffix producers and consumers append to their printMessages lines:
     * a space and {@link #describe}, or an empty string when printer is null
     * (engineConfig.printContents is off).
     */
    public static String logSuffix(RecordPrinter printer, String key, Object value) {
        return printer == null ? "" : " " + printer.describe(key, value);
    }

    /** The value as text; see the class comment for the per-format forms. */
    public String render(Object value) {
        if (value == null) {
            return "null";
        }
        String text;
        if (value instanceof DatasetRow row) {
            text = renderRow(row);
        } else if (value instanceof ByteBuffer buf) {
            text = renderBytes(EncodedHeader.toByteArray(buf));
        } else {
            text = renderBytes((byte[]) value);
        }
        return text.length() > MAX_CHARS ? text.substring(0, MAX_CHARS) + "...(truncated)" : text;
    }

    private String renderBytes(byte[] value) {
        String text;
        if (dataset.format() == DatasetFormat.RAW) {
            text = renderRaw(value);
        } else if (dataset.format() == DatasetFormat.JSON) {
            text = new String(value, StandardCharsets.UTF_8);
        } else if (schemaKnown) {
            text = renderAvro(value);
        } else {
            text = "<" + MessageType.nameOf(EncodedHeader.typeOf(DatasetFormat.AVRO, value)) + ", " + value.length
                    + " bytes, Avro with the Flink SQL's output schema>";
        }
        return text;
    }

    /** A row in the JSON form, omitting fields the consumer did not read. */
    private static String renderRow(DatasetRow row) {
        JsonEncoder json = new JsonEncoder(row.dataset());
        json.begin(row.header());
        for (int i = 0; i < row.dataset().fields().size(); i++) {
            if (row.isPresent(i)) {
                DatasetRow.writeField(row, i, json);
            } else {
                json.skip();
            }
        }
        return new String(json.finish(), StandardCharsets.UTF_8);
    }

    private String renderAvro(byte[] value) {
        JsonEncoder json = new JsonEncoder(dataset);
        try {
            ByteDecoder.decode(dataset, value, json);
        } catch (IllegalArgumentException e) {
            return "<undecodable " + value.length + " bytes>";
        }
        return new String(json.finish(), StandardCharsets.UTF_8);
    }

    private static String renderRaw(byte[] value) {
        int n = Math.min(RAW_PREFIX_BYTES, value.length);
        return "<" + MessageType.nameOf(EncodedHeader.typeOf(DatasetFormat.RAW, value)) + ", " + value.length + " bytes: "
                + HexFormat.of().formatHex(value, 0, n) + (value.length > n ? "...>" : ">");
    }
}
