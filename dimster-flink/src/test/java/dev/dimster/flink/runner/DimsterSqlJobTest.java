package dev.dimster.flink.runner;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.flink.table.api.ExplainDetail;
import org.apache.flink.table.api.TableEnvironment;
import org.apache.flink.table.api.ValidationException;
import org.junit.Test;

import java.nio.charset.StandardCharsets;
import java.util.Base64;
import java.util.List;
import java.util.Map;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

/**
 * Plans whole pipelines with the real planner, connector and formats. Planning
 * (explain) resolves the Kafka tables and the Avro/JSON formats but never
 * connects to Kafka, so these tests need no cluster.
 */
public class DimsterSqlJobTest {

    private static FlinkJobSpec spec(String format, String sql, int pipelines) {
        return spec(format, sql, pipelines, null);
    }

    private static FlinkJobSpec spec(String format, String sql, int pipelines, String outputColumns) {
        var columns = List.of(
                new FlinkJobSpec.Column("event_id", "BIGINT NOT NULL"),
                new FlinkJobSpec.Column("event_type", "STRING NOT NULL"),
                new FlinkJobSpec.Column("referrer", "STRING"),
                new FlinkJobSpec.Column("duration_ms", "INT NOT NULL"));
        var pairs = new java.util.ArrayList<FlinkJobSpec.Pipeline>();
        for (int i = 0; i < pipelines; i++) {
            pairs.add(new FlinkJobSpec.Pipeline("dimster-abc-000" + i, "dimster-abc-000" + i + "-out"));
        }
        return new FlinkJobSpec("dimster-abc", sql, format, columns, pairs, "dimster-grp-flink-abc",
                Map.of("bootstrap.servers", "localhost:9092"), 2, "AT_LEAST_ONCE", 10000,
                Map.of(), Map.of(), Map.of(), outputColumns);
    }

    private static String plan(FlinkJobSpec spec) {
        TableEnvironment tEnv = TableEnvironment.create(DimsterSqlJob.settings(spec));
        return DimsterSqlJob.buildStatementSet(tEnv, spec).explain();
    }

    @Test
    public void filterOverAvroPlansAsOneSourceToSinkPipeline() {
        String plan = plan(spec("AVRO",
                "SELECT * FROM source WHERE event_type = 'purchase'", 1));
        assertTrue(plan, plan.contains("Sink(table=[default_catalog.p0.sink], fields=[_dimster, event_id"));
        assertTrue(plan, plan.contains("where=[(event_type = 'purchase')]"));
    }

    @Test
    public void everyOutputRecordIsStampedWithItsEmitTime() {
        String plan = plan(spec("JSON", "SELECT * FROM source WHERE event_type = 'purchase'", 1));
        // Planned per row in the Calc that feeds the sink's headers metadata.
        assertTrue(plan, plan.contains("Calc(select=[_dimster, event_id"));
        assertTrue(plan, plan.contains("EmitTimeHeaders*() AS headers"));
    }

    @Test
    public void sourceAndSinkRunAtTheirOwnParallelism() throws Exception {
        var base = spec("AVRO", "SELECT * FROM source", 1);
        var spec = new FlinkJobSpec(base.jobName(), base.sql(), base.format(), base.columns(), base.pipelines(),
                base.sourceGroupId(), base.kafkaProperties(), 2, base.deliveryGuarantee(),
                base.checkpointIntervalMs(), base.config(),
                Map.of("scan.parallelism", "1"), Map.of("sink.parallelism", "4"), base.outputColumns());
        TableEnvironment tEnv = TableEnvironment.create(DimsterSqlJob.settings(spec));
        String plan = DimsterSqlJob.buildStatementSet(tEnv, spec).explain(ExplainDetail.JSON_EXECUTION_PLAN);
        JsonNode nodes = new ObjectMapper()
                .readTree(plan.substring(plan.indexOf('{', plan.indexOf("== Physical Execution Plan =="))))
                .get("nodes");

        // The query runs at the job's parallelism, between the two, with a
        // rebalance on each side where the parallelism changes.
        Map<String, Integer> parallelism = new java.util.HashMap<>();
        nodes.forEach(n -> parallelism.put(n.get("type").asText().replaceAll("\\[\\d+]", ""),
                n.get("parallelism").asInt()));
        assertEquals(Integer.valueOf(1), parallelism.get("Source: source"));
        assertEquals(Integer.valueOf(2), parallelism.get("Calc"));
        assertEquals(Integer.valueOf(4), parallelism.get("sink: Writer"));
    }

    @Test
    public void projectionAndTransformationOverJsonPlans() {
        String plan = plan(spec("JSON",
                "SELECT _dimster_ts, UPPER(event_type) AS event_type, duration_ms * 2 AS d, _dimster FROM source", 1));
        assertTrue(plan, plan.contains("UPPER"));
    }

    @Test
    public void dimsterOnlySinkWritesOnlyDimsterFieldsButStillFilters() {
        String plan = plan(spec("AVRO", "SELECT * FROM source WHERE event_type = 'purchase'", 1, "DIMSTER_ONLY"));
        // Metadata columns are listed by their keys: headers and timestamp.
        assertTrue(plan, plan.contains(
                "Sink(table=[default_catalog.p0.sink], fields=[_dimster, _dimster_key, headers, timestamp])"));
        assertTrue(plan, plan.contains("where=[(event_type = 'purchase')]"));
        // The unwritten columns go to the emit-time call (event_type folded by the filter).
        assertTrue(plan, plan.contains("EmitTimeHeaders*(event_id, 'purchase', referrer, duration_ms) AS headers"));
    }

    /** The query runs in full though its data columns aren't written. */
    @Test
    public void dimsterOnlyStillEvaluatesTheUnwrittenColumns() {
        String plan = plan(spec("JSON",
                "SELECT _dimster, _dimster_ts, UPPER(event_type) AS event_type FROM source", 1, "DIMSTER_ONLY"));
        assertTrue(plan, plan.contains("Sink(table=[default_catalog.p0.sink], fields=[_dimster, headers, timestamp])"));
        assertTrue(plan, plan.contains("EmitTimeHeaders*(UPPER(event_type)) AS headers"));
    }

    @Test
    public void dimsterOnlyStillRequiresTheDimsterFields() {
        var e = assertThrows(IllegalArgumentException.class,
                () -> plan(spec("AVRO", "SELECT _dimster, event_id FROM source", 1, "DIMSTER_ONLY")));
        assertTrue(e.getMessage().contains("missing _dimster_ts"));
    }

    @Test
    public void eachTopicGetsItsOwnPipelineInOneJob() {
        String plan = plan(spec("AVRO", "SELECT _dimster, _dimster_key, _dimster_ts FROM source", 3));
        for (int i = 0; i < 3; i++) {
            assertTrue(plan, plan.contains("p" + i));
        }
    }

    @Test
    public void queryWithoutDimsterFieldsFailsWithExplanation() {
        var e = assertThrows(IllegalArgumentException.class,
                () -> plan(spec("AVRO", "SELECT event_id FROM source", 1)));
        assertTrue(e.getMessage().contains("must select _dimster and _dimster_ts"));
    }

    @Test
    public void aggregationIsRejectedByTheAppendOnlySink() {
        assertThrows(org.apache.flink.table.api.TableException.class,
                () -> plan(spec("AVRO",
                        "SELECT _dimster, MAX(_dimster_ts) AS _dimster_ts FROM source GROUP BY _dimster", 1)));
    }

    @Test
    public void unknownColumnIsASqlError() {
        assertThrows(ValidationException.class,
                () -> plan(spec("AVRO", "SELECT _dimster, _dimster_ts, nope FROM source", 1)));
    }

    @Test
    public void specRoundTripsThroughBase64Json() throws Exception {
        String json = """
                {"jobName":"dimster-x","sql":"SELECT * FROM source","format":"AVRO",
                 "columns":[{"name":"a","type":"INT NOT NULL"}],
                 "pipelines":[{"sourceTopic":"t","sinkTopic":"t-out"}],
                 "sourceGroupId":"g","kafkaProperties":{"bootstrap.servers":"k:9092"},
                 "parallelism":3,"deliveryGuarantee":"NONE","checkpointIntervalMs":0,
                 "config":{},"sourceOptions":{},"sinkOptions":{}}""";
        var spec = FlinkJobSpec.fromBase64(
                Base64.getEncoder().encodeToString(json.getBytes(StandardCharsets.UTF_8)));
        assertEquals(3, spec.parallelism());
        assertEquals("t-out", spec.pipelines().get(0).sinkTopic());
        assertEquals("INT NOT NULL", spec.columns().get(0).type());
        // Absent means ALL.
        assertFalse(spec.dimsterOnly());
    }

    @Test
    public void unknownOutputColumnsIsRejected() {
        assertThrows(IllegalArgumentException.class,
                () -> spec("AVRO", "SELECT * FROM source", 1, "SOME"));
    }
}
