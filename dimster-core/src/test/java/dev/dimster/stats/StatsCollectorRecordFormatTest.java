package dev.dimster.stats;

import static org.junit.Assert.assertEquals;

import java.time.Instant;

import dev.dimster.MessageType;
import dev.dimster.datagen.DatasetGenerator;
import dev.dimster.datagen.EncodedRecordGenerator;
import dev.dimster.datagen.spec.DatasetFormat;
import dev.dimster.datagen.spec.DatasetResolver;
import dev.dimster.datagen.spec.DatasetSpec;
import org.junit.Test;

/**
 * StatsCollector must recognise connectivity probes in every record format
 * (they are counted separately and excluded from throughput), and count the
 * full encoded record as received bytes.
 */
public class StatsCollectorRecordFormatTest {

    @Test
    public void probesAreRecognisedInEachFormat() {
        for (DatasetFormat format : new DatasetFormat[]{DatasetFormat.AVRO, DatasetFormat.JSON}) {
            StatsCollector stats = new StatsCollector();
            EncodedRecordGenerator rows = rows(format);

            byte[] normal = rows.next(new byte[]{MessageType.NORMAL});
            receive(stats, format, rows.next(new byte[]{MessageType.PROBE}));
            receive(stats, format, normal);

            assertEquals(format + " probes", 1, stats.getProbesReceived());
            assertEquals(format + " bytes", normal.length, stats.snapshotAndReset().bytesReceived);
        }
    }

    @Test
    public void probesAreRecognisedInRawPayloads() {
        StatsCollector stats = new StatsCollector();
        byte[] probe = new byte[24];
        probe[0] = MessageType.PROBE;
        receive(stats, DatasetFormat.RAW, probe);
        receive(stats, DatasetFormat.RAW, new byte[100]);
        assertEquals(1, stats.getProbesReceived());
    }

    private static void receive(StatsCollector stats, DatasetFormat format, byte[] value) {
        stats.messageReceived(value, format, "topic", 0, System.currentTimeMillis(), Instant.now(), Instant.now());
    }

    private static EncodedRecordGenerator rows(DatasetFormat format) {
        DatasetSpec spec = new DatasetSpec();
        spec.preset = "clicks";
        spec.format = format;
        return new DatasetGenerator(DatasetResolver.resolve(spec)).newEncodedGenerator("producer-0", 0);
    }
}
