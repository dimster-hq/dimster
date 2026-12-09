package dev.dimster.utils;

import dev.dimster.ProducerRateSchedule;
import org.junit.Test;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

public class ScheduledRateLimiterTest {

    @Test
    public void zeroToPositiveRampDoesNotReserveFarFutureSendTimes() {
        ProducerRateSchedule schedule = new ProducerRateSchedule();
        schedule.type = ProducerRateSchedule.Type.REPEATING;

        ProducerRateSchedule.Segment ramp = new ProducerRateSchedule.Segment();
        ramp.fromRate = 0.0;
        ramp.toRate = 1_000.0;
        ramp.durationSeconds = 1;

        ProducerRateSchedule.Segment hold = new ProducerRateSchedule.Segment();
        hold.rate = 1_000.0;
        hold.durationSeconds = 10;

        schedule.segments = List.of(ramp, hold);

        ScheduledRateLimiter limiter = new ScheduledRateLimiter(schedule);
        long before = System.nanoTime();
        long first = limiter.acquire();
        long second = limiter.acquire();

        assertTrue("first send should not be parked far into the future",
                first - before < TimeUnit.SECONDS.toNanos(1));
        assertTrue("near-zero ramp rate should not poison the next reservation",
                second - first < TimeUnit.SECONDS.toNanos(1));
    }

    @Test
    public void repeatingScheduleTracksHoldsRampAndPauseAcrossMultipleThreads() throws Exception {
        // 0.0..0.3s: hold 2000/s (~600 msgs)
        // 0.3..0.6s: pause 0/s (0 msgs; exercises zero-rate wait + clean resume)
        // 0.6..0.9s: smooth ramp 1000 -> 3000/s (~600 msgs)
        // 0.9..1.2s: hold 4000/s (~1200 msgs)
        ProducerRateSchedule schedule = new ProducerRateSchedule();
        schedule.type = ProducerRateSchedule.Type.REPEATING;

        ProducerRateSchedule.Segment hold1 = new ProducerRateSchedule.Segment();
        hold1.rate = 2_000.0;
        hold1.durationSeconds = 0.3;

        ProducerRateSchedule.Segment pause = new ProducerRateSchedule.Segment();
        pause.rate = 0.0;
        pause.durationSeconds = 0.3;

        ProducerRateSchedule.Segment ramp = new ProducerRateSchedule.Segment();
        ramp.fromRate = 1_000.0;
        ramp.toRate = 3_000.0;
        ramp.durationSeconds = 0.3;

        ProducerRateSchedule.Segment hold2 = new ProducerRateSchedule.Segment();
        hold2.rate = 4_000.0;
        hold2.durationSeconds = 0.3;

        schedule.segments = List.of(hold1, pause, ramp, hold2);

        ScheduledRateLimiter limiter = new ScheduledRateLimiter(schedule);
        long t0 = limiter.acquire(); // anchors startNanos at t=0
        long endDeadline = t0 + TimeUnit.MILLISECONDS.toNanos(1_200);

        int threads = 4;
        List<Long> acquired = new CopyOnWriteArrayList<>();
        acquired.add(t0);
        CountDownLatch startGate = new CountDownLatch(1);
        CountDownLatch done = new CountDownLatch(threads);
        for (int i = 0; i < threads; i++) {
            Thread worker = new Thread(() -> {
                try {
                    startGate.await();
                    while (true) {
                        long ts = limiter.acquire();
                        if (ts >= endDeadline) {
                            break;
                        }
                        acquired.add(ts);
                        // Pace like LocalWorker so virtual reservations stay aligned with wall-clock time.
                        long waitNs = ts - System.nanoTime();
                        if (waitNs > 0) {
                            java.util.concurrent.locks.LockSupport.parkNanos(waitNs);
                        }
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                } finally {
                    done.countDown();
                }
            });
            worker.start();
        }
        startGate.countDown();
        assertTrue("worker threads did not finish in time", done.await(5, TimeUnit.SECONDS));

        List<Long> sorted = new ArrayList<>(acquired);
        Collections.sort(sorted);

        // Every reserved timestamp must be strictly monotonic (no duplicate slots).
        for (int i = 1; i < sorted.size(); i++) {
            assertTrue("timestamps must strictly increase", sorted.get(i) > sorted.get(i - 1));
        }

        long hold1Count = 0;
        long pauseInteriorCount = 0;
        long rampCount = 0;
        long hold2Count = 0;
        for (long ts : sorted) {
            double sec = (ts - t0) / 1_000_000_000.0;
            if (sec < 0.3) {
                hold1Count++;
            } else if (sec >= 0.32 && sec <= 0.58) {
                pauseInteriorCount++;
            } else if (sec >= 0.6 && sec < 0.9) {
                rampCount++;
            } else if (sec >= 0.9 && sec < 1.2) {
                hold2Count++;
            }
        }

        // Hold 1 (~600 msgs), pause interior (0 msgs), ramp (~600 msgs), hold 2 (~1200 msgs, ~2x hold 1).
        assertTrue("hold1 expected ~600 msgs, got " + hold1Count, hold1Count >= 450 && hold1Count <= 750);
        assertEquals("no sends should be scheduled inside the zero-rate pause", 0L, pauseInteriorCount);
        assertTrue("ramp expected ~600 msgs, got " + rampCount, rampCount >= 450 && rampCount <= 750);
        assertTrue("hold2 expected ~1200 msgs, got " + hold2Count, hold2Count >= 900 && hold2Count <= 1_450);
        assertTrue("hold2 should be ~2x hold1 (hold1=" + hold1Count + ", hold2=" + hold2Count + ")",
                hold2Count > hold1Count * 1.5);
    }

    @Test
    public void oscillatingScheduleMatchesIntegralAndPeaksAtMidPeriod() {
        // min=500, max=4500, period=0.6s -> mean rate = 2500/s, integral over 0.6s = 1500 msgs.
        ProducerRateSchedule schedule = new ProducerRateSchedule();
        schedule.type = ProducerRateSchedule.Type.OSCILLATING;
        schedule.minRate = 500.0;
        schedule.maxRate = 4_500.0;
        schedule.periodSeconds = 0.6;

        ScheduledRateLimiter limiter = new ScheduledRateLimiter(schedule);
        long t0 = limiter.acquire();
        long end = t0 + TimeUnit.MILLISECONDS.toNanos(600);
        long troughCount = 0; // [0.0..0.15s) + [0.45..0.6s)
        long peakCount = 0;   // [0.15..0.45s)
        long total = 1;
        troughCount++;

        while (true) {
            long ts = limiter.acquire();
            if (ts >= end) break;
            total++;
            double sec = (ts - t0) / 1_000_000_000.0;
            if (sec >= 0.15 && sec < 0.45) {
                peakCount++;
            } else {
                troughCount++;
            }
        }

        // Expected total ~1500; expected peak half ~1132, trough half ~368 (peak > 2x trough).
        assertTrue("expected ~1500 msgs over full period, got " + total, total >= 1_250 && total <= 1_750);
        assertTrue("peak half (" + peakCount + ") should far exceed trough half (" + troughCount + ")",
                peakCount > troughCount * 2);
    }

    @Test
    public void rampDownOnlyScheduleResumesPromptlyAfterPause() {
        // Cycle: [0..0.2s] ramp 2000->0, [0.2..0.5s] pause 0. Total cycle = 0.5s.
        ProducerRateSchedule schedule = new ProducerRateSchedule();
        schedule.type = ProducerRateSchedule.Type.REPEATING;

        ProducerRateSchedule.Segment down = new ProducerRateSchedule.Segment();
        down.fromRate = 2_000.0;
        down.toRate = 0.0;
        down.durationSeconds = 0.2;

        ProducerRateSchedule.Segment pause = new ProducerRateSchedule.Segment();
        pause.rate = 0.0;
        pause.durationSeconds = 0.3;

        schedule.segments = List.of(down, pause);

        // Anchor wall-clock 300ms into the cycle (inside the 300ms pause, 200ms before wrap to 2000/s).
        long startEpoch = System.currentTimeMillis() - 300L;
        ScheduledRateLimiter limiter = new ScheduledRateLimiter(schedule, startEpoch);
        long beforeMs = System.currentTimeMillis();
        long first = limiter.acquire();
        long waitedMs = System.currentTimeMillis() - beforeMs;
        long second = limiter.acquire();

        // Must have waited ~200ms until the cycle wrapped at 500ms, then resumed at ~2000/s (0.5ms interval).
        assertTrue("expected ~200ms wait until pause ended, waited " + waitedMs + "ms",
                waitedMs >= 150 && waitedMs <= 450);
        long intervalMicros = TimeUnit.NANOSECONDS.toMicros(second - first);
        assertTrue("after wrap to ramp-down start (2000/s), interval should be ~500us, got " + intervalMicros + "us",
                intervalMicros >= 200 && intervalMicros < 5_000);
    }

    @Test
    public void startEpochMillisAlignsScheduleToElapsedWallClock() {
        ProducerRateSchedule schedule = new ProducerRateSchedule();
        schedule.type = ProducerRateSchedule.Type.REPEATING;

        ProducerRateSchedule.Segment slow = new ProducerRateSchedule.Segment();
        slow.rate = 10.0; // 100ms interval
        slow.durationSeconds = 5.0;

        ProducerRateSchedule.Segment fast = new ProducerRateSchedule.Segment();
        fast.rate = 10_000.0; // 0.1ms interval
        fast.durationSeconds = 5.0;

        schedule.segments = List.of(slow, fast);

        // Start wall-clock 6 seconds in the past so the limiter enters the fast segment immediately.
        ScheduledRateLimiter limiter = new ScheduledRateLimiter(schedule, System.currentTimeMillis() - 6_000L);
        long first = limiter.acquire();
        long second = limiter.acquire();
        long intervalMicros = TimeUnit.NANOSECONDS.toMicros(second - first);
        assertTrue("expected ~100us interval in fast segment, got " + intervalMicros + "us",
                intervalMicros >= 50 && intervalMicros < 5_000);
    }

    @Test
    public void highSegmentCountScheduleAcquiresRapidlyWithoutQuadraticOverhead() {
        ProducerRateSchedule schedule = new ProducerRateSchedule();
        schedule.type = ProducerRateSchedule.Type.REPEATING;
        List<ProducerRateSchedule.Segment> segs = new ArrayList<>(500);
        for (int i = 0; i < 500; i++) {
            ProducerRateSchedule.Segment seg = new ProducerRateSchedule.Segment();
            seg.rate = 1_000_000_000.0; // 1ns interval so acquire() never sleeps
            seg.durationSeconds = 1.0;
            segs.add(seg);
        }
        schedule.segments = segs;

        ScheduledRateLimiter limiter = new ScheduledRateLimiter(schedule);
        long start = System.nanoTime();
        long prev = limiter.acquire();
        for (int i = 0; i < 100_000; i++) {
            long ts = limiter.acquire();
            assertTrue(ts >= prev);
            prev = ts;
        }
        long elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);
        assertTrue("100k acquisitions across 500 segments took too long: " + elapsedMs + "ms", elapsedMs < 1_000);
    }
}
