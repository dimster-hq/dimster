package dev.dimster.kafka;

import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.junit.Test;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

/**
 * Coverage for the producer-transactions wiring on KafkaConfig:
 *
 * <ul>
 *   <li>Sweep semantics: list-valued {@code dimster.transactions.messages.per.txn}
 *       resolves correctly across scenario indices via the existing
 *       {@code resolveAtIndex} machinery (it is just a value inside
 *       producerConfig, so this test guards against accidental special-casing).</li>
 *   <li>Consumer auto-defaulting: when transactions are enabled, classic and
 *       share consumer Properties get {@code isolation.level=read_committed}
 *       unless the user explicitly sets it.</li>
 *   <li>Producer idempotence safety net: when transactions are enabled,
 *       producerProperties() injects {@code enable.idempotence=true} when the
 *       user hasn't set it, but never overrides a user-specified value.</li>
 * </ul>
 */
public class KafkaConfigTest {

    @Test
    public void messagesPerTxnSweepResolvesPerIndex() {
        var cfg = new KafkaConfig();
        cfg.producerConfig = new LinkedHashMap<>();
        cfg.producerConfig.put(KafkaConfig.DIMSTER_TRANSACTIONS_ENABLED, true);
        cfg.producerConfig.put(KafkaConfig.DIMSTER_TRANSACTIONS_MESSAGES_PER_TXN,
                List.of(10, 100, 1000));

        assertEquals("dimensionSize should reflect list length", 3, cfg.dimensionSize());

        assertEquals(10, cfg.resolveAtIndex(0).producerConfig
                .get(KafkaConfig.DIMSTER_TRANSACTIONS_MESSAGES_PER_TXN));
        assertEquals(100, cfg.resolveAtIndex(1).producerConfig
                .get(KafkaConfig.DIMSTER_TRANSACTIONS_MESSAGES_PER_TXN));
        assertEquals(1000, cfg.resolveAtIndex(2).producerConfig
                .get(KafkaConfig.DIMSTER_TRANSACTIONS_MESSAGES_PER_TXN));
    }

    @Test
    public void maxDurationMsSweepResolvesPerIndex() {
        var cfg = new KafkaConfig();
        cfg.producerConfig = new LinkedHashMap<>();
        cfg.producerConfig.put(KafkaConfig.DIMSTER_TRANSACTIONS_ENABLED, true);
        cfg.producerConfig.put(KafkaConfig.DIMSTER_TRANSACTIONS_MAX_DURATION_MS,
                List.of(50, 100, 500));

        assertEquals("dimensionSize should reflect list length", 3, cfg.dimensionSize());

        assertEquals(50, cfg.resolveAtIndex(0).producerConfig
                .get(KafkaConfig.DIMSTER_TRANSACTIONS_MAX_DURATION_MS));
        assertEquals(100, cfg.resolveAtIndex(1).producerConfig
                .get(KafkaConfig.DIMSTER_TRANSACTIONS_MAX_DURATION_MS));
        assertEquals(500, cfg.resolveAtIndex(2).producerConfig
                .get(KafkaConfig.DIMSTER_TRANSACTIONS_MAX_DURATION_MS));
    }

    @Test
    public void consumerIsolationLevelDefaultedToReadCommittedWhenTransactional() {
        var cfg = new KafkaConfig();
        cfg.producerConfig = new LinkedHashMap<>();
        cfg.producerConfig.put(KafkaConfig.DIMSTER_TRANSACTIONS_ENABLED, true);
        // Note: the user has NOT set isolation.level on either consumer config.
        cfg.classicConsumerConfig = new LinkedHashMap<>();
        cfg.shareConsumerConfig = new LinkedHashMap<>();

        assertEquals("read_committed",
                cfg.classicConsumerProperties().getProperty(ConsumerConfig.ISOLATION_LEVEL_CONFIG));
        assertEquals("read_committed",
                cfg.shareConsumerProperties().getProperty(ConsumerConfig.ISOLATION_LEVEL_CONFIG));
    }

    @Test
    public void consumerIsolationLevelLeftAloneWhenUserSetsIt() {
        var cfg = new KafkaConfig();
        cfg.producerConfig = new LinkedHashMap<>();
        cfg.producerConfig.put(KafkaConfig.DIMSTER_TRANSACTIONS_ENABLED, true);
        cfg.classicConsumerConfig = new LinkedHashMap<>();
        cfg.classicConsumerConfig.put(ConsumerConfig.ISOLATION_LEVEL_CONFIG, "read_uncommitted");

        assertEquals("user override must win",
                "read_uncommitted",
                cfg.classicConsumerProperties().getProperty(ConsumerConfig.ISOLATION_LEVEL_CONFIG));
    }

    @Test
    public void consumerIsolationLevelUntouchedWhenTransactionsDisabled() {
        var cfg = new KafkaConfig();
        cfg.producerConfig = new LinkedHashMap<>();
        // dimster.transactions absent -> feature inert.
        cfg.classicConsumerConfig = new LinkedHashMap<>();

        assertNull("read_committed must NOT be auto-set when transactions are off",
                cfg.classicConsumerProperties().getProperty(ConsumerConfig.ISOLATION_LEVEL_CONFIG));
    }

    @Test
    public void producerIdempotenceAutoEnabledWhenTransactional() {
        var cfg = new KafkaConfig();
        cfg.producerConfig = new LinkedHashMap<>();
        cfg.producerConfig.put(KafkaConfig.DIMSTER_TRANSACTIONS_ENABLED, true);

        assertEquals("true",
                cfg.producerProperties().getProperty(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG));
    }

    @Test
    public void producerIdempotenceUserOverrideWins() {
        var cfg = new KafkaConfig();
        cfg.producerConfig = new LinkedHashMap<>();
        cfg.producerConfig.put(KafkaConfig.DIMSTER_TRANSACTIONS_ENABLED, true);
        cfg.producerConfig.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, "false");

        // Even though Kafka will reject this combination at producer-construction
        // time, KafkaConfig itself must not silently overwrite the user's value
        // — the explicit error from the Kafka client is more informative than
        // a quiet override.
        assertEquals("false",
                cfg.producerProperties().getProperty(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG));
    }

    @Test
    public void transactionsEnabledFalseByDefault() {
        var cfg = new KafkaConfig();
        assertFalse("no producerConfig at all -> transactions disabled",
                cfg.transactionsEnabled());

        cfg.producerConfig = new LinkedHashMap<>();
        assertFalse("empty producerConfig -> transactions disabled",
                cfg.transactionsEnabled());

        cfg.producerConfig.put(KafkaConfig.DIMSTER_TRANSACTIONS_ENABLED, false);
        assertFalse("explicit false -> transactions disabled",
                cfg.transactionsEnabled());

        cfg.producerConfig.put(KafkaConfig.DIMSTER_TRANSACTIONS_ENABLED, "true");
        assertTrue("string \"true\" parses as enabled",
                cfg.transactionsEnabled());
    }

    @Test
    public void nullElementInSweepOmitsPropertyAtThatIndex() {
        var cfg = new KafkaConfig();
        cfg.topicConfig = new LinkedHashMap<>();
        cfg.topicConfig.put("min.insync.replicas", 2);
        cfg.topicConfig.put("cleanup.policy", Arrays.asList("delete", "compact", "compact"));
        cfg.topicConfig.put("min.compaction.lag.ms", Arrays.asList(null, 10000, 60000));

        cfg.producerConfig = new LinkedHashMap<>();
        cfg.producerConfig.put("compression.type", Arrays.asList("none", "zstd", "zstd"));
        cfg.producerConfig.put("compression.zstd.level", Arrays.asList(null, 1, 6));

        cfg.commonConfig = new LinkedHashMap<>();
        cfg.commonConfig.put("client.rack", Arrays.asList(null, "az1", "az2"));

        cfg.classicConsumerConfig = new LinkedHashMap<>();
        cfg.classicConsumerConfig.put("group.remote.assignor", Arrays.asList(null, "", "uniform"));

        cfg.shareConsumerConfig = new LinkedHashMap<>();
        cfg.shareConsumerConfig.put("share.acquire.mode", Arrays.asList(null, "batch_optimized", "record_limit"));

        assertEquals(3, cfg.dimensionSize());
        cfg.validateDimensions("sweep", 3);

        KafkaConfig p0 = cfg.resolveAtIndex(0);
        assertEquals(Map.of("min.insync.replicas", 2, "cleanup.policy", "delete"), p0.topicConfig);
        assertFalse(p0.topicConfig.containsKey("min.compaction.lag.ms"));
        assertEquals(Map.of("min.insync.replicas", "2", "cleanup.policy", "delete"), p0.topicProperties());
        assertEquals(Map.of("compression.type", "none"), p0.producerConfig);
        assertNull(p0.producerProperties().getProperty("compression.zstd.level"));
        assertEquals("none", p0.producerProperties().getProperty("compression.type"));
        assertFalse(p0.commonConfig.containsKey("client.rack"));
        assertFalse(p0.classicConsumerConfig.containsKey("group.remote.assignor"));
        assertFalse(p0.shareConsumerConfig.containsKey("share.acquire.mode"));

        KafkaConfig p1 = cfg.resolveAtIndex(1);
        assertEquals("10000", p1.topicProperties().get("min.compaction.lag.ms"));
        assertEquals("1", p1.producerProperties().getProperty("compression.zstd.level"));
        assertEquals("az1", p1.commonProperties().getProperty("client.rack"));
        assertEquals("", p1.classicConsumerProperties().getProperty("group.remote.assignor"));
        assertEquals("batch_optimized", p1.shareConsumerProperties().getProperty("share.acquire.mode"));

        KafkaConfig p2 = cfg.resolveAtIndex(2);
        assertEquals("60000", p2.topicProperties().get("min.compaction.lag.ms"));
        assertEquals("6", p2.producerProperties().getProperty("compression.zstd.level"));
        assertEquals("zstd", p2.producerProperties().getProperty("compression.type"));
        assertEquals("uniform", p2.classicConsumerProperties().getProperty("group.remote.assignor"));
    }

    @Test
    public void singletonNullListOmitsProperty() {
        var cfg = new KafkaConfig();
        cfg.topicConfig = new LinkedHashMap<>();
        cfg.topicConfig.put("min.insync.replicas", 2);
        cfg.topicConfig.put("min.compaction.lag.ms", Arrays.asList((Object) null));

        assertEquals(1, cfg.dimensionSize());
        KafkaConfig resolved = cfg.resolveAtIndex(0);
        assertEquals(Map.of("min.insync.replicas", 2), resolved.topicConfig);
        assertFalse(resolved.topicConfig.containsKey("min.compaction.lag.ms"));
    }

    @Test
    public void mergeScalarNullUnsetsInheritedPropertyWithoutMutatingInputs() {
        var base = new KafkaConfig();
        base.name = "base";
        base.replicationFactor = 3;
        base.topicConfig = new LinkedHashMap<>();
        base.topicConfig.put("min.insync.replicas", 2);
        base.topicConfig.put("cleanup.policy", "compact");
        base.topicConfig.put("min.compaction.lag.ms", 60000);

        var override = new KafkaConfig();
        override.topicConfig = new LinkedHashMap<>();
        override.topicConfig.put("cleanup.policy", "delete");
        override.topicConfig.put("min.compaction.lag.ms", null);

        KafkaConfig merged = KafkaConfig.merge(base, override);
        assertNotNull(merged);
        assertEquals(Map.of("min.insync.replicas", 2, "cleanup.policy", "delete"), merged.topicConfig);
        assertFalse(merged.topicConfig.containsKey("min.compaction.lag.ms"));
        // Base and override maps remain unmodified.
        assertEquals(60000, base.topicConfig.get("min.compaction.lag.ms"));
        assertTrue(override.topicConfig.containsKey("min.compaction.lag.ms"));

        // Single-sided merge also strips scalar nulls and keeps absent maps null.
        KafkaConfig baseOnly = KafkaConfig.merge(override, null);
        assertEquals(Map.of("cleanup.policy", "delete"), baseOnly.topicConfig);
        assertNull(baseOnly.producerConfig);

        KafkaConfig overrideOnly = KafkaConfig.merge(null, override);
        assertEquals(Map.of("cleanup.policy", "delete"), overrideOnly.topicConfig);
        assertNull(overrideOnly.producerConfig);

        assertNull(KafkaConfig.merge(null, null));
    }

    @Test
    public void propertiesSkipNullValuesDirectlyAndKeepTransactionalConsumerDefault() {
        var cfg = new KafkaConfig();
        cfg.topicConfig = new LinkedHashMap<>();
        cfg.topicConfig.put("min.insync.replicas", 2);
        cfg.topicConfig.put("min.compaction.lag.ms", null);

        cfg.commonConfig = new LinkedHashMap<>();
        cfg.commonConfig.put("bootstrap.servers", "kafka:9092");
        cfg.commonConfig.put("client.rack", null);

        cfg.producerConfig = new LinkedHashMap<>();
        cfg.producerConfig.put(KafkaConfig.DIMSTER_TRANSACTIONS_ENABLED, true);
        cfg.producerConfig.put("compression.zstd.level", null);

        cfg.classicConsumerConfig = new LinkedHashMap<>();
        cfg.classicConsumerConfig.put(ConsumerConfig.ISOLATION_LEVEL_CONFIG, null);

        cfg.shareConsumerConfig = new LinkedHashMap<>();
        cfg.shareConsumerConfig.put(ConsumerConfig.ISOLATION_LEVEL_CONFIG, null);

        assertEquals(Map.of("min.insync.replicas", "2"), cfg.topicProperties());
        assertNull(cfg.commonProperties().getProperty("client.rack"));
        assertNull(cfg.producerProperties().getProperty("compression.zstd.level"));
        assertEquals("read_committed",
                cfg.classicConsumerProperties().getProperty(ConsumerConfig.ISOLATION_LEVEL_CONFIG));
        assertEquals("read_committed",
                cfg.shareConsumerProperties().getProperty(ConsumerConfig.ISOLATION_LEVEL_CONFIG));
    }
}
