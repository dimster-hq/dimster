package dev.dimster.kafka.serde;

import dev.dimster.datagen.encoded.ByteDecoder;
import dev.dimster.datagen.row.RowBuilder;
import dev.dimster.datagen.spec.ResolvedDataset;
import org.apache.kafka.common.serialization.Deserializer;

import java.util.Map;

/**
 * Kafka value deserializer that decodes AVRO and JSON dataset records into
 * {@link dev.dimster.datagen.row.DatasetRow}s, as an application's
 * deserializer would. Consumers use it when {@link DatasetSerde#DECODE_CONFIG}
 * is on, so they do the per-record work of reading what they consume. Each
 * row reports the length of the bytes it was decoded from as its size, so
 * byte rates are the same whether or not consumers decode. The dataset comes
 * from {@link DatasetSerde#DATASET_CONFIG}.
 *
 * <p>A consumer deserializes on its polling thread only, so one builder is
 * enough.
 */
public class DatasetDeserializer implements Deserializer<Object> {

    private ResolvedDataset dataset;
    private RowBuilder rows;

    @Override
    public void configure(Map<String, ?> configs, boolean isKey) {
        dataset = DatasetSerde.dataset(configs);
        rows = new RowBuilder(dataset);
    }

    @Override
    public Object deserialize(String topic, byte[] data) {
        if (data == null) {
            return null;
        }
        ByteDecoder.decode(dataset, data, rows);
        return rows.finishRow(data.length);
    }
}
