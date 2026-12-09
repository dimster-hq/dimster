package dev.dimster;

import org.junit.Test;

import java.time.Duration;
import java.util.List;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

import java.util.ArrayList;

public class ProducerRateScheduleTest {

    @Test
    public void oscillatingScheduleStartsAtMinAndPeaksHalfwayThroughPeriod() {
        ProducerRateSchedule schedule = new ProducerRateSchedule();
        schedule.type = ProducerRateSchedule.Type.OSCILLATING;
        schedule.minRate = 1_000;
        schedule.maxRate = 100_000;
        schedule.periodSeconds = 60;

        assertEquals(1_000.0, schedule.firstRate(), 0.0001);
        assertEquals(1_000.0, schedule.rateAt(Duration.ZERO), 0.0001);
        assertEquals(100_000.0, schedule.rateAt(Duration.ofSeconds(30)), 0.0001);
        assertEquals(1_000.0, schedule.rateAt(Duration.ofSeconds(60)), 0.0001);
    }

    @Test
    public void repeatingScheduleSupportsSmoothRampsAndHolds() {
        ProducerRateSchedule schedule = repeatingExample();

        assertEquals(1_000.0, schedule.firstRate(), 0.0001);
        assertEquals(1_000.0, schedule.rateAt(Duration.ZERO), 0.0001);
        assertEquals(50_500.0, schedule.rateAt(Duration.ofSeconds(30)), 0.0001);
        assertEquals(100_000.0, schedule.rateAt(Duration.ofSeconds(60)), 0.0001);
        assertEquals(100_000.0, schedule.rateAt(Duration.ofSeconds(180)), 0.0001);
        assertEquals(50_500.0, schedule.rateAt(Duration.ofSeconds(210)), 0.0001);
        assertEquals(1_000.0, schedule.rateAt(Duration.ofSeconds(240)), 0.0001);
        assertEquals(1_000.0, schedule.rateAt(Duration.ofSeconds(540)), 0.0001);
        assertEquals(50_500.0, schedule.rateAt(Duration.ofSeconds(570)), 0.0001);
    }

    @Test
    public void copyDividedByScalesEveryRate() {
        ProducerRateSchedule divided = repeatingExample().copyDividedBy(2.0);

        assertEquals(500.0, divided.rateAt(Duration.ZERO), 0.0001);
        assertEquals(50_000.0, divided.maxConfiguredRate(), 0.0001);
        assertEquals(25_250.0, divided.rateAt(Duration.ofSeconds(30)), 0.0001);
    }

    @Test
    public void repeatingScheduleCanRampDownToZeroAndPause() {
        ProducerRateSchedule schedule = new ProducerRateSchedule();
        schedule.type = ProducerRateSchedule.Type.REPEATING;

        ProducerRateSchedule.Segment down = new ProducerRateSchedule.Segment();
        down.fromRate = 1_000.0;
        down.toRate = 0.0;
        down.durationSeconds = 10;

        ProducerRateSchedule.Segment paused = new ProducerRateSchedule.Segment();
        paused.rate = 0.0;
        paused.durationSeconds = 30;

        ProducerRateSchedule.Segment up = new ProducerRateSchedule.Segment();
        up.fromRate = 0.0;
        up.toRate = 1_000.0;
        up.durationSeconds = 10;

        schedule.segments = List.of(down, paused, up);

        assertEquals(1_000.0, schedule.maxConfiguredRate(), 0.0001);
        assertEquals(0.0, schedule.rateAt(Duration.ofSeconds(10)), 0.0001);
        assertEquals(0.0, schedule.rateAt(Duration.ofSeconds(20)), 0.0001);
        assertEquals(Duration.ofMillis(20_001), schedule.durationUntilNextPositiveRate(Duration.ofSeconds(20)));
    }

    @Test
    public void oscillatingScheduleCanStartAtZero() {
        ProducerRateSchedule schedule = new ProducerRateSchedule();
        schedule.type = ProducerRateSchedule.Type.OSCILLATING;
        schedule.minRate = 0;
        schedule.maxRate = 1_000;
        schedule.periodSeconds = 60;

        assertEquals(0.0, schedule.firstRate(), 0.0001);
        assertEquals(0.0, schedule.rateAt(Duration.ZERO), 0.0001);
        assertEquals(1_000.0, schedule.rateAt(Duration.ofSeconds(30)), 0.0001);
        assertEquals(Duration.ofMillis(1), schedule.durationUntilNextPositiveRate(Duration.ZERO));
    }

    @Test
    public void rampDownOnlyScheduleComputesExactWaitWithoutQuadraticLoop() {
        ProducerRateSchedule schedule = new ProducerRateSchedule();
        schedule.type = ProducerRateSchedule.Type.REPEATING;

        ProducerRateSchedule.Segment down = new ProducerRateSchedule.Segment();
        down.fromRate = 1_000.0;
        down.toRate = 0.0;
        down.durationSeconds = 10;

        ProducerRateSchedule.Segment paused = new ProducerRateSchedule.Segment();
        paused.rate = 0.0;
        paused.durationSeconds = 30;

        schedule.segments = List.of(down, paused);

        // At t=10s (exact end of ramp-down), must wait 30s of pause to wrap to start of ramp-down (1000 msg/s).
        assertEquals(0.0, schedule.rateAt(Duration.ofSeconds(10)), 0.0001);
        assertEquals(Duration.ofSeconds(30), schedule.durationUntilNextPositiveRate(Duration.ofSeconds(10)));
        // At t=20s (middle of pause), 20s remain until t=40s wrap where down starts at 1000 msg/s.
        assertEquals(Duration.ofSeconds(20), schedule.durationUntilNextPositiveRate(Duration.ofSeconds(20)));
        // At t=40s (wrapped to t=0), rate is immediately positive again.
        assertEquals(1_000.0, schedule.rateAt(Duration.ofSeconds(40)), 0.0001);
        assertEquals(Duration.ZERO, schedule.durationUntilNextPositiveRate(Duration.ofSeconds(40)));
    }

    @Test
    public void consecutiveZeroSegmentsAndFlatZeroRampComputeExactWait() {
        ProducerRateSchedule schedule = new ProducerRateSchedule();
        schedule.type = ProducerRateSchedule.Type.REPEATING;

        ProducerRateSchedule.Segment z1 = new ProducerRateSchedule.Segment();
        z1.rate = 0.0;
        z1.durationSeconds = 5;

        ProducerRateSchedule.Segment z2 = new ProducerRateSchedule.Segment();
        z2.fromRate = 0.0;
        z2.toRate = 0.0;
        z2.durationSeconds = 7;

        ProducerRateSchedule.Segment hold = new ProducerRateSchedule.Segment();
        hold.rate = 500.0;
        hold.durationSeconds = 10;

        schedule.segments = List.of(z1, z2, hold);

        assertEquals(Duration.ofSeconds(12), schedule.durationUntilNextPositiveRate(Duration.ZERO));
        assertEquals(Duration.ofSeconds(10), schedule.durationUntilNextPositiveRate(Duration.ofSeconds(2)));
        assertEquals(Duration.ofSeconds(4), schedule.durationUntilNextPositiveRate(Duration.ofSeconds(8)));
        assertEquals(Duration.ZERO, schedule.durationUntilNextPositiveRate(Duration.ofSeconds(15)));
    }

    @Test
    public void compiledEvaluatorMatchesLinearAndSmoothRampsAndScalesTo500Segments() {
        ProducerRateSchedule schedule = new ProducerRateSchedule();
        schedule.type = ProducerRateSchedule.Type.REPEATING;
        List<ProducerRateSchedule.Segment> segs = new ArrayList<>(500);
        for (int i = 0; i < 498; i++) {
            ProducerRateSchedule.Segment seg = new ProducerRateSchedule.Segment();
            if (i % 3 == 0) {
                seg.rate = 100.0 + i;
            } else {
                seg.fromRate = 100.0 + i;
                seg.toRate = 200.0 + i;
                seg.interpolation = (i % 2 == 0)
                        ? ProducerRateSchedule.Interpolation.LINEAR
                        : ProducerRateSchedule.Interpolation.SMOOTH;
            }
            seg.durationSeconds = 1.0;
            segs.add(seg);
        }
        // Append a ramp-down to zero and a 10s pause at the end of the 500-segment cycle.
        ProducerRateSchedule.Segment down = new ProducerRateSchedule.Segment();
        down.fromRate = 500.0;
        down.toRate = 0.0;
        down.durationSeconds = 2.0;
        segs.add(down);

        ProducerRateSchedule.Segment pause = new ProducerRateSchedule.Segment();
        pause.rate = 0.0;
        pause.durationSeconds = 10.0;
        segs.add(pause);

        schedule.segments = segs;
        ProducerRateSchedule.Compiled compiled = schedule.compile();

        // Cycle length = 498 + 2 + 10 = 510s. Verify boundary and mid-segment accuracy.
        assertEquals(100.0, compiled.rateAtSeconds(0.0), 0.0001);
        // Segment 1 (i=1, SMOOTH, 101 -> 201 over [1, 2]): midpoint at 1.5 is 151.0.
        assertEquals(151.0, compiled.rateAtSeconds(1.5), 0.0001);
        // Segment 2 (i=2, LINEAR, 102 -> 202 over [2, 3]): quarter point at 2.25 is 127.0.
        assertEquals(127.0, compiled.rateAtSeconds(2.25), 0.0001);
        // Exact boundary at 500.0s (end of ramp-down) -> 0.0, 10s until wrap to seg 0 (100.0).
        assertEquals(0.0, compiled.rateAtSeconds(500.0), 0.0001);
        assertEquals(10_000_000_000L, compiled.nanosUntilNextPositiveRate(500.0));
        // Middle of pause at 506.0s -> 4s remaining.
        assertEquals(4_000_000_000L, compiled.nanosUntilNextPositiveRate(506.0));
        // Next cycle at 510.0s wraps cleanly to segment 0.
        assertEquals(100.0, compiled.rateAtSeconds(510.0), 0.0001);

        // 100,000 compiled evaluations on 500 segments must complete rapidly (< 500ms).
        long startNanos = System.nanoTime();
        double checksum = 0.0;
        for (int i = 0; i < 100_000; i++) {
            checksum += compiled.rateAtSeconds((i * 0.017) % 1_020.0);
        }
        long elapsedMs = (System.nanoTime() - startNanos) / 1_000_000L;
        assertTrue("checksum should be positive: " + checksum, checksum > 0.0);
        assertTrue("100k evaluations on 500 segments took too long: " + elapsedMs + "ms", elapsedMs < 500);
    }

    private static ProducerRateSchedule repeatingExample() {
        ProducerRateSchedule schedule = new ProducerRateSchedule();
        schedule.type = ProducerRateSchedule.Type.REPEATING;

        ProducerRateSchedule.Segment up = new ProducerRateSchedule.Segment();
        up.fromRate = 1_000.0;
        up.toRate = 100_000.0;
        up.durationSeconds = 60;

        ProducerRateSchedule.Segment high = new ProducerRateSchedule.Segment();
        high.rate = 100_000.0;
        high.durationSeconds = 120;

        ProducerRateSchedule.Segment down = new ProducerRateSchedule.Segment();
        down.fromRate = 100_000.0;
        down.toRate = 1_000.0;
        down.durationSeconds = 60;

        ProducerRateSchedule.Segment low = new ProducerRateSchedule.Segment();
        low.rate = 1_000.0;
        low.durationSeconds = 300;

        schedule.segments = List.of(up, high, down, low);
        return schedule;
    }
}
