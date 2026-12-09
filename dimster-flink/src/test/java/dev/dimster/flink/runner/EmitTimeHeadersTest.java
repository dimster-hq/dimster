package dev.dimster.flink.runner;

import org.apache.flink.table.api.EnvironmentSettings;
import org.apache.flink.table.api.TableEnvironment;
import org.apache.flink.types.Row;
import org.apache.flink.util.CloseableIterator;
import org.junit.Test;

import java.nio.ByteBuffer;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

public class EmitTimeHeadersTest {

    @Test
    public void encodesEpochMicrosAsEightBigEndianBytes() {
        Instant t = Instant.ofEpochSecond(1_700_000_000L, 123_456_789);
        byte[] bytes = EmitTimeHeaders.encode(t);
        assertEquals(8, bytes.length);
        assertEquals(1_700_000_000_123_456L, ByteBuffer.wrap(bytes).getLong());
    }

    @Test
    public void stampsTheCurrentTimeUnderTheHeaderName() {
        long before = System.currentTimeMillis() * 1000;
        byte[] stamp = new EmitTimeHeaders().eval().get(EmitTimeHeaders.HEADER);
        long after = (System.currentTimeMillis() + 1) * 1000;
        long micros = ByteBuffer.wrap(stamp).getLong();
        assertTrue(micros >= before && micros <= after);
    }

    @Test
    public void isEvaluatedPerRow() {
        assertFalse(new EmitTimeHeaders().isDeterministic());
    }

    /** Runs a job, so the generated code passes columns of several types to the ignored arguments. */
    @Test
    public void ignoresArgumentsOfAnyType() throws Exception {
        TableEnvironment tEnv = TableEnvironment.create(EnvironmentSettings.inBatchMode());
        tEnv.createTemporarySystemFunction("EmitTimeHeaders", EmitTimeHeaders.class);
        List<Row> rows = new ArrayList<>();
        try (CloseableIterator<Row> it = tEnv.executeSql("SELECT EmitTimeHeaders(), EmitTimeHeaders(s, i, d, b, ts, n)"
                + " FROM (VALUES ('a', 1, CAST(1.5 AS DECIMAL(10, 2)), X'01', TIMESTAMP '2026-01-01 00:00:00',"
                + " CAST(NULL AS STRING))) AS t(s, i, d, b, ts, n)").collect()) {
            it.forEachRemaining(rows::add);
        }
        assertEquals(1, rows.size());
        for (int i = 0; i < 2; i++) {
            Map<?, ?> headers = (Map<?, ?>) rows.get(0).getField(i);
            assertEquals(8, ((byte[]) headers.get(EmitTimeHeaders.HEADER)).length);
        }
    }
}
