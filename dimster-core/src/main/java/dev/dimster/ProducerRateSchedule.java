package dev.dimster;

import com.fasterxml.jackson.annotation.JsonInclude;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

/**
 * Describes a time-varying producer rate for run-mode producer load.
 *
 * The schedule exists beside the historical scalar {@code producerRate} field:
 * {@code producerRate} remains the nominal/max rate used by older workloads
 * and resource estimation, while this object controls the live rate when it
 * is present on a test point.
 */
@JsonInclude(JsonInclude.Include.NON_NULL)
public class ProducerRateSchedule {

    /** The high-level schedule shape the worker evaluates at send time. */
    public enum Type {
        /**
         * Smooth cosine wave starting at {@code minRate}, reaching
         * {@code maxRate} halfway through the period, then returning to
         * {@code minRate}.
         */
        OSCILLATING,

        /** Ordered list of fixed-rate holds and optional smooth ramps. */
        REPEATING
    }

    /** Interpolation style used by ramping repeating segments. */
    public enum Interpolation {
        LINEAR,
        SMOOTH
    }

    public Type type;

    // OSCILLATING fields.
    public double minRate;
    public double maxRate;
    public double periodSeconds;

    // REPEATING fields. The segment sequence always repeats.
    public List<Segment> segments;

    /**
     * One piece of a repeating schedule. If {@code rate} is set, the segment
     * is a hold. Otherwise {@code fromRate} and {@code toRate} define a ramp.
     */
    @JsonInclude(JsonInclude.Include.NON_NULL)
    public static class Segment {
        public Double rate;
        public Double fromRate;
        public Double toRate;
        public double durationSeconds;
        public Interpolation interpolation = Interpolation.SMOOTH;

        public Segment copyDividedBy(double divisor) {
            Segment copy = new Segment();
            copy.rate = rate == null ? null : rate / divisor;
            copy.fromRate = fromRate == null ? null : fromRate / divisor;
            copy.toRate = toRate == null ? null : toRate / divisor;
            copy.durationSeconds = durationSeconds;
            copy.interpolation = interpolation;
            return copy;
        }

        @Override
        public boolean equals(Object o) {
            if (this == o) return true;
            if (!(o instanceof Segment segment)) return false;
            return Double.compare(durationSeconds, segment.durationSeconds) == 0
                    && Objects.equals(rate, segment.rate)
                    && Objects.equals(fromRate, segment.fromRate)
                    && Objects.equals(toRate, segment.toRate)
                    && interpolation == segment.interpolation;
        }

        @Override
        public int hashCode() {
            return Objects.hash(rate, fromRate, toRate, durationSeconds, interpolation);
        }
    }

    /**
     * Validate user input before the worker starts using the schedule. This
     * catches YAML mistakes close to workload expansion and keeps the hot send
     * loop free of defensive shape checks.
     */
    public void validate() {
        if (type == null) {
            throw new IllegalArgumentException("producerRateSchedule.type is required");
        }

        switch (type) {
            case OSCILLATING -> validateOscillating();
            case REPEATING -> validateRepeating();
        }
    }

    /**
     * Precompiled, immutable evaluator for a validated {@link ProducerRateSchedule}.
     *
     * <p>Built once via {@link #compile()} so hot send loops ({@code ScheduledRateLimiter})
     * can evaluate rates and zero-rate wait times in {@code O(log S)} using flat
     * primitive arrays with zero allocations and no repeated validation.
     */
    public static final class Compiled {
        private final Type type;
        private final double minRate;
        private final double maxRate;
        private final double periodSeconds;
        private final double cycleSeconds;
        private final double[] segEndSeconds;
        private final double[] segDurationSeconds;
        private final double[] segFromRate;
        private final double[] segToRate;
        private final boolean[] segIsHold;
        private final boolean[] segIsSmooth;
        // Precomputed seconds from the start of each segment until rate > 0.
        private final double[] waitFromSegStart;

        private Compiled(double minRate, double maxRate, double periodSeconds) {
            this.type = Type.OSCILLATING;
            this.minRate = minRate;
            this.maxRate = maxRate;
            this.periodSeconds = periodSeconds;
            this.cycleSeconds = periodSeconds;
            this.segEndSeconds = null;
            this.segDurationSeconds = null;
            this.segFromRate = null;
            this.segToRate = null;
            this.segIsHold = null;
            this.segIsSmooth = null;
            this.waitFromSegStart = null;
        }

        private Compiled(List<Segment> segments) {
            int n = segments.size();
            this.type = Type.REPEATING;
            this.minRate = 0.0;
            this.maxRate = 0.0;
            this.periodSeconds = 0.0;
            this.segEndSeconds = new double[n];
            this.segDurationSeconds = new double[n];
            this.segFromRate = new double[n];
            this.segToRate = new double[n];
            this.segIsHold = new boolean[n];
            this.segIsSmooth = new boolean[n];
            this.waitFromSegStart = new double[n];

            double cumulative = 0.0;
            int positiveAnchor = -1;
            for (int i = 0; i < n; i++) {
                Segment s = segments.get(i);
                segDurationSeconds[i] = s.durationSeconds;
                cumulative += s.durationSeconds;
                segEndSeconds[i] = cumulative;
                if (s.rate != null) {
                    segIsHold[i] = true;
                    segFromRate[i] = s.rate;
                    segToRate[i] = s.rate;
                    segIsSmooth[i] = false;
                } else {
                    segIsHold[i] = false;
                    segFromRate[i] = s.fromRate;
                    segToRate[i] = s.toRate;
                    segIsSmooth[i] = s.interpolation == Interpolation.SMOOTH;
                }
                if (positiveAnchor < 0 && (segFromRate[i] > 0.0 || (!segIsHold[i] && segToRate[i] > 0.0))) {
                    positiveAnchor = i;
                }
            }
            this.cycleSeconds = cumulative;

            // Backward cyclic pass from a positive-rate segment fills waitFromSegStart in O(S).
            double running = 0.0;
            for (int step = 0; step < n; step++) {
                int j = (positiveAnchor - step + n) % n;
                if (segFromRate[j] > 0.0) {
                    // Hold with rate > 0 or ramp starting positive: positive right at segment start.
                    running = 0.0;
                } else if (!segIsHold[j] && segToRate[j] > 0.0) {
                    // Ramp from 0 to positive: positive just after segment start.
                    running = 0.001;
                } else {
                    // Zero-rate segment: must wait out its duration to reach segment (j + 1) % n.
                    running += segDurationSeconds[j];
                }
                waitFromSegStart[j] = running;
            }
        }

        /** Evaluate the schedule rate at {@code elapsedSeconds} without allocating. */
        public double rateAtSeconds(double elapsedSeconds) {
            double seconds = Math.max(0.0, elapsedSeconds);
            if (type == Type.OSCILLATING) {
                double phase = (seconds % periodSeconds) / periodSeconds;
                double wave = (1.0 - Math.cos(2.0 * Math.PI * phase)) / 2.0;
                return minRate + (maxRate - minRate) * wave;
            }
            double position = seconds % cycleSeconds;
            int idx = findSegment(position);
            return segmentRateAt(idx, position);
        }

        /**
         * Return nanoseconds until the next positive-rate point from {@code elapsedSeconds},
         * or {@code 0} if the rate is already positive.
         */
        public long nanosUntilNextPositiveRate(double elapsedSeconds) {
            double seconds = Math.max(0.0, elapsedSeconds);
            if (rateAtSeconds(seconds) > 0.0) {
                return 0L;
            }
            if (type == Type.OSCILLATING) {
                return 1_000_000L;
            }
            double position = seconds % cycleSeconds;
            int idx = findSegment(position);
            double segStart = idx == 0 ? 0.0 : segEndSeconds[idx - 1];
            double offsetInSeg = Math.max(0.0, position - segStart);
            double waitSeconds;
            if (!segIsHold[idx] && segToRate[idx] > 0.0 && offsetInSeg < segDurationSeconds[idx]) {
                // Sitting at the 0-rate start of a ramp-up segment; positive just inside it.
                waitSeconds = 0.001;
            } else {
                double remaining = Math.max(0.0, segDurationSeconds[idx] - offsetInSeg);
                int next = (idx + 1) % segEndSeconds.length;
                waitSeconds = remaining + waitFromSegStart[next];
            }
            return Math.max(1L, Math.round(waitSeconds * 1_000_000_000.0));
        }

        /** First segment index {@code i} with {@code position <= segEndSeconds[i]} (matches {@code <=} scan). */
        private int findSegment(double position) {
            int lo = 0;
            int hi = segEndSeconds.length - 1;
            while (lo < hi) {
                int mid = (lo + hi) >>> 1;
                if (position <= segEndSeconds[mid]) {
                    hi = mid;
                } else {
                    lo = mid + 1;
                }
            }
            return lo;
        }

        private double segmentRateAt(int idx, double position) {
            if (segIsHold[idx]) {
                return segFromRate[idx];
            }
            double segStart = idx == 0 ? 0.0 : segEndSeconds[idx - 1];
            double rawProgress = (position - segStart) / segDurationSeconds[idx];
            double progress = Math.max(0.0, Math.min(1.0, rawProgress));
            if (segIsSmooth[idx]) {
                progress = progress * progress * (3.0 - 2.0 * progress);
            }
            return segFromRate[idx] + (segToRate[idx] - segFromRate[idx]) * progress;
        }
    }

    /**
     * Validate and compile this schedule into an immutable, allocation-free evaluator
     * suitable for per-message hot loops.
     */
    public Compiled compile() {
        validate();
        return switch (type) {
            case OSCILLATING -> new Compiled(minRate, maxRate, periodSeconds);
            case REPEATING -> new Compiled(segments);
        };
    }

    /** Return the rate that should apply at the given elapsed schedule time. */
    public double rateAt(Duration elapsed) {
        double seconds = Math.max(0.0, elapsed.toNanos() / 1_000_000_000.0);
        return compile().rateAtSeconds(seconds);
    }

    /**
     * Maximum rate the schedule can produce. Engines use this as the effective
     * target when they need one scalar for logs, result metadata, or sizing.
     */
    public double maxConfiguredRate() {
        validate();
        if (type == Type.OSCILLATING) {
            return maxRate;
        }
        double max = 0.0;
        for (Segment s : segments) {
            if (s.rate != null) {
                max = Math.max(max, s.rate);
            } else {
                max = Math.max(max, Math.max(s.fromRate, s.toRate));
            }
        }
        return max;
    }

    /**
     * First rate produced when the schedule starts. Run-mode ramp-up uses this
     * as its target so a scheduled workload can warm producers up gently before
     * the schedule clock begins.
     */
    public double firstRate() {
        validate();
        return switch (type) {
            case OSCILLATING -> minRate;
            case REPEATING -> segmentRateAt(segments.getFirst(), 0.0);
        };
    }

    /** Return a deep copy whose rates are divided for per-worker fan-out. */
    public ProducerRateSchedule copyDividedBy(double divisor) {
        if (divisor <= 0.0) {
            throw new IllegalArgumentException("divisor must be > 0");
        }
        ProducerRateSchedule copy = new ProducerRateSchedule();
        copy.type = type;
        copy.minRate = minRate / divisor;
        copy.maxRate = maxRate / divisor;
        copy.periodSeconds = periodSeconds;
        if (segments != null) {
            copy.segments = new ArrayList<>(segments.size());
            for (Segment segment : segments) {
                copy.segments.add(segment.copyDividedBy(divisor));
            }
        }
        return copy;
    }

    private void validateOscillating() {
        requireNonNegative("producerRateSchedule.minRate", minRate);
        requirePositive("producerRateSchedule.maxRate", maxRate);
        requirePositive("producerRateSchedule.periodSeconds", periodSeconds);
        if (maxRate < minRate) {
            throw new IllegalArgumentException("producerRateSchedule.maxRate must be >= minRate");
        }
    }

    private void validateRepeating() {
        if (segments == null || segments.isEmpty()) {
            throw new IllegalArgumentException("producerRateSchedule.segments must not be empty");
        }
        boolean hasPositiveRate = false;
        for (int i = 0; i < segments.size(); i++) {
            Segment segment = segments.get(i);
            String prefix = "producerRateSchedule.segments[" + i + "]";
            requirePositive(prefix + ".durationSeconds", segment.durationSeconds);

            boolean hold = segment.rate != null;
            boolean ramp = segment.fromRate != null || segment.toRate != null;
            if (hold == ramp) {
                throw new IllegalArgumentException(prefix + " must define either rate or fromRate/toRate");
            }
            if (hold) {
                requireNonNegative(prefix + ".rate", segment.rate);
                hasPositiveRate |= segment.rate > 0.0;
            } else {
                if (segment.fromRate == null || segment.toRate == null) {
                    throw new IllegalArgumentException(prefix + " ramp requires both fromRate and toRate");
                }
                requireNonNegative(prefix + ".fromRate", segment.fromRate);
                requireNonNegative(prefix + ".toRate", segment.toRate);
                hasPositiveRate |= segment.fromRate > 0.0 || segment.toRate > 0.0;
            }
        }
        if (!hasPositiveRate) {
            throw new IllegalArgumentException("producerRateSchedule must contain at least one positive rate");
        }
    }

    private static double segmentRateAt(Segment segment, double rawProgress) {
        if (segment.rate != null) {
            return segment.rate;
        }
        double progress = Math.max(0.0, Math.min(1.0, rawProgress));
        if (segment.interpolation == Interpolation.SMOOTH) {
            progress = progress * progress * (3.0 - 2.0 * progress);
        }
        return segment.fromRate + (segment.toRate - segment.fromRate) * progress;
    }

    /**
     * Return how long a zero-rate schedule position should wait before the
     * next positive-rate point. Zero is allowed as a deliberate pause, but the
     * producer loop still needs a concrete next send time.
     */
    public Duration durationUntilNextPositiveRate(Duration elapsed) {
        double seconds = Math.max(0.0, elapsed.toNanos() / 1_000_000_000.0);
        long nanos = compile().nanosUntilNextPositiveRate(seconds);
        return nanos == 0L ? Duration.ZERO : Duration.ofNanos(nanos);
    }

    private static void requirePositive(String field, double value) {
        if (Double.isNaN(value) || Double.isInfinite(value) || value <= 0.0) {
            throw new IllegalArgumentException(field + " must be > 0");
        }
    }

    private static void requireNonNegative(String field, double value) {
        if (Double.isNaN(value) || Double.isInfinite(value) || value < 0.0) {
            throw new IllegalArgumentException(field + " must be >= 0");
        }
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) return true;
        if (!(o instanceof ProducerRateSchedule that)) return false;
        return Double.compare(minRate, that.minRate) == 0
                && Double.compare(maxRate, that.maxRate) == 0
                && Double.compare(periodSeconds, that.periodSeconds) == 0
                && type == that.type
                && Objects.equals(segments, that.segments);
    }

    @Override
    public int hashCode() {
        return Objects.hash(type, minRate, maxRate, periodSeconds, segments);
    }
}
