package dev.dimster.engines.drainbacklog;

import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.dataformat.yaml.YAMLFactory;
import dev.dimster.ScenarioExpander;
import dev.dimster.ScenarioExpander.TestPoint;
import org.junit.Test;

import java.util.List;

import static org.junit.Assert.*;

/**
 * drainIdleSeconds is a drain-side setting: scenarios may sweep it, it needs
 * paused producers, and it is not part of what a reused backlog must match.
 */
public class DrainIdleExpansionTest {

    // As BenchmarkRunner parses workloads.
    private static final ObjectMapper YAML = new ObjectMapper(new YAMLFactory())
            .configure(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES, true)
            .enable(DeserializationFeature.ACCEPT_SINGLE_VALUE_AS_ARRAY);

    private static List<TestPoint> points(String drainConfig, String scenarios) throws Exception {
        DrainBacklogWorkload wl = YAML.readValue("""
                name: w
                drainBacklogConfig:
                %s
                baseWorkload:
                  topics: 1
                  partitionsPerTopic: 1
                %s
                """.formatted(drainConfig, scenarios), DrainBacklogWorkload.class);
        return ScenarioExpander.expand(wl.baseWorkload, wl.scenarios, null, wl.drainBacklogConfig);
    }

    @Test
    public void off_by_default() throws Exception {
        assertEquals(0, points("  backlogSizeGB: 1", "").getFirst().drainBacklogConfig().drainIdleSeconds);
    }

    @Test
    public void scenarios_sweep_it_over_the_workload_default() throws Exception {
        List<TestPoint> points = points("  drainIdleSeconds: 30", """
                scenarios:
                  - name: inherits
                  - name: sweep
                    drainBacklogConfig:
                      drainIdleSeconds: [10, 60]
                """);
        assertEquals(List.of(30, 10, 60),
                points.stream().map(p -> p.drainBacklogConfig().drainIdleSeconds).toList());
    }

    @Test
    public void cannot_be_negative() {
        var e = assertThrows(IllegalArgumentException.class, () -> points("  drainIdleSeconds: -1", ""));
        assertTrue(e.getMessage(), e.getMessage().contains("drainIdleSeconds cannot be negative"));
    }

    @Test
    public void needs_paused_producers() {
        var e = assertThrows(IllegalArgumentException.class, () -> points("  drainIdleSeconds: 30", """
                scenarios:
                  - name: loaded
                    drainBacklogConfig:
                      backlogProducerRate: 100
                """));
        assertTrue(e.getMessage(), e.getMessage().contains("'loaded'"));
        assertTrue(e.getMessage(), e.getMessage().contains("requires backlogProducerRate 0"));
    }

    @Test
    public void does_not_change_the_backlog_identity() throws Exception {
        List<TestPoint> points = points("  reuseBacklog: true", """
                scenarios:
                  - name: a
                    drainBacklogConfig:
                      drainIdleSeconds: [0, 30]
                """);
        assertEquals(BacklogReuse.identity(points.get(0)), BacklogReuse.identity(points.get(1)));
    }
}
