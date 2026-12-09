package dev.dimster.engines.drainbacklog;

import com.fasterxml.jackson.databind.MapperFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.databind.json.JsonMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;

import dev.dimster.ConsumerType;
import dev.dimster.ScenarioExpander.TestPoint;
import dev.dimster.kafka.KafkaCluster;
import org.apache.kafka.common.TopicPartition;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

/**
 * The rules for draining one built backlog across several test points
 * ({@code drainBacklogConfig.reuseBacklog}). Pure functions, so the engine
 * keeps only the sequencing.
 *
 * Test points may share a backlog when they differ only in drain-side
 * settings: the {@link #DRAIN_SIDE_FIELDS} allowlist. Everything else
 * (topics, partitions, message size, dataset, producer config, topic config,
 * backlog size, build rate...) shapes what is on disk, so any difference
 * there means a rebuild. An allowlist rather than a list of build fields so
 * that a field added later defaults to forcing a rebuild.
 *
 * With {@code reuseTopic}, the identity also names the backlog's topics
 * ({@link #persistentTopicPrefix}), so equal build settings find the same
 * topics in any workload or run.
 */
public final class BacklogReuse {

    /** Topic configs forced on a reusable backlog, so retention cannot shrink it between drains. */
    public static final Map<String, String> RETENTION_OVERRIDES = Map.of(
            "retention.ms", "-1",
            "retention.bytes", "-1");

    /** TestPoint fields that only affect the drain (consumer side), or only label the point. */
    static final Set<String> DRAIN_SIDE_FIELDS = Set.of(
            "scenarioName", "scenarioIndex", "totalScenarios", "label", "dimensionIndex", "totalDimensions",
            "consumersPerGroup", "consumerType",
            "consumerProcMsMin", "consumerProcMsMax", "consumerProcParallelism", "consumerProcMode",
            "consumerProcCapacity",
            // The Flink job runs only in the drain and writes fresh output topics.
            "flink",
            // Settings of other modes, unused in drain-backlog.
            "exploreConfig", "runConfig");

    /** KafkaConfig fields that only affect the drain, or only label the config. */
    static final Set<String> DRAIN_SIDE_KAFKA_FIELDS = Set.of(
            "name", "classicConsumerConfig", "shareConsumerConfig");

    /** DrainBacklogConfig fields that only affect the drain. */
    static final Set<String> DRAIN_SIDE_DRAIN_FIELDS = Set.of(
            "sampleRateMillis", "drainTimeoutMinutes", "drainIdleSeconds", "backlogProducerRate",
            // Workload-level settings, not properties of the backlog.
            "warmup", "reuseBacklog", "reuseTopic", "preBuildBacklogs",
            "preBuildBacklogCooldownSeconds", "settleTimeoutMinutes");

    /**
     * commonConfig keys that only say how to reach the cluster. The CLI
     * injects them and TLS secrets rotate, so they would otherwise change a
     * persistent backlog's name from one deploy to the next.
     */
    static final Set<String> CONNECTION_KEYS = Set.of("bootstrap.servers");
    static final List<String> CONNECTION_KEY_PREFIXES = List.of("security.", "ssl.", "sasl.");

    /** Hex digits of the identity's SHA-256 in a persistent backlog's topic names. */
    static final int NAME_HASH_LENGTH = 16;

    private static final ObjectMapper CANONICAL = JsonMapper.builder()
            .enable(MapperFeature.SORT_PROPERTIES_ALPHABETICALLY)
            .enable(SerializationFeature.ORDER_MAP_ENTRIES_BY_KEYS)
            .build();

    private BacklogReuse() {}

    /** Canonical form of a test point's build-side settings. Equal identities may share a backlog. */
    public static String identity(TestPoint point) {
        ObjectNode tree = CANONICAL.valueToTree(point);
        tree.remove(DRAIN_SIDE_FIELDS);
        if (tree.get("kafkaConfig") instanceof ObjectNode kafka) {
            kafka.remove(DRAIN_SIDE_KAFKA_FIELDS);
            if (kafka.get("commonConfig") instanceof ObjectNode common) {
                List<String> connection = new ArrayList<>();
                common.fieldNames().forEachRemaining(key -> {
                    if (CONNECTION_KEYS.contains(key) || CONNECTION_KEY_PREFIXES.stream().anyMatch(key::startsWith)) {
                        connection.add(key);
                    }
                });
                common.remove(connection);
            }
        }
        if (tree.get("drainBacklogConfig") instanceof ObjectNode drain) {
            drain.remove(DRAIN_SIDE_DRAIN_FIELDS);
            // Keep only the active sizing target so existing backlogSizeGB hashes stay
            // unchanged and backlogMessages workloads ignore an unused backlogSizeGB.
            if (point.drainBacklogConfig().backlogMessages > 0) {
                drain.remove("backlogSizeGB");
            } else {
                drain.remove("backlogMessages");
            }
        }
        try {
            // Via plain maps, so map-valued settings (e.g. topicConfig) are key-sorted too.
            return CANONICAL.writeValueAsString(CANONICAL.treeToValue(tree, Object.class));
        } catch (Exception e) {
            throw new IllegalStateException("Cannot compute the backlog identity of test point " + point.label(), e);
        }
    }

    /**
     * Prefix of the topics a persistent backlog ({@code reuseTopic}) with this
     * identity lives in: {@code <keptPrefix>-<hash>}, numbered like any test
     * topic. {@code keptPrefix} is the env's {@link KafkaCluster#persistentTopicPrefix()},
     * outside the test-topic prefix so cleanup never deletes it.
     */
    public static String persistentTopicPrefix(String keptPrefix, String identity) {
        try {
            byte[] digest = MessageDigest.getInstance("SHA-256").digest(identity.getBytes(StandardCharsets.UTF_8));
            return keptPrefix + "-"
                    + HexFormat.of().formatHex(digest).substring(0, NAME_HASH_LENGTH);
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }

    /** One distinct backlog to ensure upfront, paired with the first test point that uses it. */
    public record PreBuildEntry(String identity, int firstTestPoint) {}

    /**
     * Distinct backlogs needed by test points from {@code startIndex} onward,
     * in first-appearance order. Used by {@code preBuildBacklogs} to build
     * every distinct backlog once before any warm-up or test point runs.
     */
    public static List<PreBuildEntry> preBuildPlan(List<String> identities, int startIndex) {
        List<PreBuildEntry> plan = new ArrayList<>();
        Set<String> seen = new HashSet<>();
        for (int i = Math.max(0, startIndex); i < identities.size(); i++) {
            String id = identities.get(i);
            if (seen.add(id)) {
                plan.add(new PreBuildEntry(id, i));
            }
        }
        return plan;
    }

    /**
     * Backlog identities to keep on the cluster after test point {@code completedIndex}
     * finishes. Without {@code preBuild}, only the just-used backlog is kept and only
     * when the immediately following point shares it. With {@code preBuild}, every
     * identity needed by any later test point is kept until its last drain finishes.
     */
    public static Set<String> retainedIdentitiesAfter(List<String> identities, int completedIndex, boolean preBuild) {
        int next = completedIndex + 1;
        if (next >= identities.size()) {
            return Set.of();
        }
        if (!preBuild) {
            String current = identities.get(completedIndex);
            return current.equals(identities.get(next)) ? Set.of(current) : Set.of();
        }
        Set<String> needed = new LinkedHashSet<>();
        for (int j = next; j < identities.size(); j++) {
            needed.add(identities.get(j));
        }
        return needed;
    }

    /**
     * Rejects workloads that cannot reuse a backlog correctly. Producing
     * during the drain would grow the backlog from one test point to the next,
     * and classic consumers must start from the beginning of the topic. With
     * reuseTopic, a kept backlog's record count is read from its offsets,
     * which transaction markers would inflate.
     */
    public static void validate(List<TestPoint> points, boolean reuseTopic) {
        String setting = reuseTopic ? "reuseTopic" : "reuseBacklog";
        for (TestPoint p : points) {
            if (p.drainBacklogConfig().backlogProducerRate > 0) {
                throw new IllegalArgumentException(("Test point '%s': %s requires backlogProducerRate 0, "
                        + "since producing during the drain would grow the backlog for later test points")
                        .formatted(p.label(), setting));
            }
            if (reuseTopic && p.kafkaConfig().transactionsEnabled()) {
                throw new IllegalArgumentException(("Test point '%s': reuseTopic does not support transactional "
                        + "producers, since transaction markers would make a kept backlog's offsets overstate its "
                        + "records").formatted(p.label()));
            }
            if (p.consumerType() == ConsumerType.CONSUMER_GROUP && p.flink() == null) {
                Object reset = p.kafkaConfig().classicConsumerConfig != null
                        ? p.kafkaConfig().classicConsumerConfig.get("auto.offset.reset") : null;
                if (reset == null || !"earliest".equals(reset.toString())) {
                    throw new IllegalArgumentException(("Test point '%s': %s requires "
                            + "classicConsumerConfig auto.offset.reset: earliest (got %s), "
                            + "or consumers would skip the reused backlog").formatted(p.label(), setting, reset));
                }
            }
        }
    }

    /**
     * Records appended to a backlog after it was recorded that still leave it
     * fit to drain, as a fraction of its recorded records. Covers any late
     * arrivals (for example replication catching up under {@code acks=1})
     * after the backlog is recorded. Anything more means something else wrote
     * to the backlog's topics.
     */
    static final double MAX_APPENDED_FRACTION = 0.01;

    /** Whether a recorded backlog can still be drained: see {@link #checkIntact}. */
    public sealed interface Integrity {}

    /**
     * Fit to drain. {@code appended} records were added since it was
     * recorded (within {@link #MAX_APPENDED_FRACTION}), and its partitions
     * now end at {@code endOffsets}.
     */
    public record Intact(long appended, Map<TopicPartition, Long> endOffsets) implements Integrity {}

    /** Can no longer be drained as-is, for {@code reason}. */
    public record NotIntact(String reason) implements Integrity {}

    /**
     * Whether a recorded backlog can still be drained: its topics exist,
     * nothing was deleted from their heads (start offsets 0), no partition
     * ends before its recorded end, and at most {@link #MAX_APPENDED_FRACTION}
     * of its records were appended since. Appended offsets are counted as
     * records, which they are without transactions.
     */
    public static Integrity checkIntact(ReusableBacklog backlog, Set<String> existingTopics,
                                        Map<TopicPartition, Long> startOffsets,
                                        Map<TopicPartition, Long> endOffsets) {
        for (String topic : backlog.topics) {
            if (!existingTopics.contains(topic)) {
                return new NotIntact("topic " + topic + " no longer exists");
            }
        }
        Optional<String> head = whyHeadDeleted(startOffsets);
        if (head.isPresent()) {
            return new NotIntact(head.get());
        }
        if (endOffsets.size() != backlog.endOffsets.size()) {
            return new NotIntact("partition count changed");
        }
        long appended = 0;
        for (var e : endOffsets.entrySet()) {
            Long recorded = backlog.endOffsets.get(e.getKey().toString());
            if (recorded == null) {
                return new NotIntact("partition " + e.getKey() + " was not part of it when it was recorded");
            }
            if (e.getValue() < recorded) {
                return new NotIntact("partition " + e.getKey() + " ends at offset " + e.getValue()
                        + ", before the recorded " + recorded);
            }
            appended += e.getValue() - recorded;
        }
        long allowed = (long) (backlog.records * MAX_APPENDED_FRACTION);
        if (appended > allowed) {
            return new NotIntact(appended + " records were appended since it was recorded, more than the "
                    + allowed + " allowed (" + formatPercent(MAX_APPENDED_FRACTION)
                    + "% of its " + backlog.records + " records)");
        }
        return new Intact(appended, endOffsets);
    }

    private static String formatPercent(double fraction) {
        double pct = fraction * 100.0;
        return pct == Math.rint(pct)
                ? String.format(Locale.ROOT, "%.0f", pct)
                : String.format(Locale.ROOT, "%.2f", pct);
    }

    /** Why records are missing from the start of a backlog's partitions, or empty when none are. */
    static Optional<String> whyHeadDeleted(Map<TopicPartition, Long> startOffsets) {
        for (var e : startOffsets.entrySet()) {
            if (e.getValue() != 0) {
                return Optional.of("partition " + e.getKey() + " starts at offset " + e.getValue()
                        + " (records were deleted, e.g. by retention)");
            }
        }
        return Optional.empty();
    }
}
