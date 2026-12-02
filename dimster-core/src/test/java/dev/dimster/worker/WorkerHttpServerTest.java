package dev.dimster.worker;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

import java.io.File;
import java.io.IOException;
import java.util.ArrayList;
import java.util.List;

import org.junit.Test;

import dev.dimster.kafka.KafkaConfig;
import dev.dimster.worker.commands.ClientHealth;
import dev.dimster.worker.commands.CountersStats;
import dev.dimster.worker.commands.PeriodStats;
import dev.dimster.worker.commands.ProducerWorkAssignment;
import dev.dimster.worker.topology.ConsumerSet;
import dev.dimster.worker.topology.TopologyPlanner;
import dev.dimster.worker.topology.VirtualProducer;

/**
 * Covers HTTP-server edge cases that should remain local to WorkerHttpServer.
 * The worker endpoints share one response wrapper, so validating its
 * disconnect classifier protects noisy health/stat polling without needing a
 * broker-backed LocalWorker.
 */
public class WorkerHttpServerTest {

    @Test
    public void classifiesBrokenPipeAsClientDisconnect() {
        assertTrue(WorkerHttpServer.isClientDisconnect(new IOException("Broken pipe")));
    }

    @Test
    public void classifiesConnectionResetByPeerAsClientDisconnect() {
        assertTrue(WorkerHttpServer.isClientDisconnect(new IOException("Connection reset by peer")));
    }

    @Test
    public void classifiesConnectionResetAsClientDisconnect() {
        assertTrue(WorkerHttpServer.isClientDisconnect(new IOException("Connection reset")));
    }

    @Test
    public void searchesCausesForWrappedClientDisconnect() {
        RuntimeException wrapped = new RuntimeException(
                "write failed",
                new IOException("Connection reset by peer"));

        assertTrue(WorkerHttpServer.isClientDisconnect(wrapped));
    }

    @Test
    public void searchesSuppressedExceptionsFromResponseClose() {
        IOException writeFailure = new IOException("insufficient bytes written to stream");
        writeFailure.addSuppressed(new IOException("Connection reset by peer"));

        assertTrue(WorkerHttpServer.isClientDisconnect(writeFailure));
    }

    @Test
    public void rejectsUnrelatedIoFailures() {
        assertFalse(WorkerHttpServer.isClientDisconnect(new IOException("disk write failed")));
    }

    @Test
    public void routesPauseFlushAndResumeOverHttp() throws Exception {
        List<String> calls = new ArrayList<>();
        Worker fake = new Worker() {
            @Override public void pauseProducers() { calls.add("pause"); }
            @Override public void flushProducers() { calls.add("flush"); }
            @Override public void resumeProducers() { calls.add("resume"); }
            @Override public void setKafkaConfig(File f) {}
            @Override public void setKafkaConfig(KafkaConfig c) {}
            @Override public void createProducers(List<VirtualProducer> p) {}
            @Override public void createConsumers(ConsumerSet c) {}
            @Override public void probeProducers() {}
            @Override public void startLoad(ProducerWorkAssignment a) {}
            @Override public void adjustPublishRate(double r) {}
            @Override public CountersStats getCountersStats() { return new CountersStats(0, 0); }
            @Override public long getProbesReceived() { return 0; }
            @Override public PeriodStats getPeriodStats() { return new PeriodStats(); }
            @Override public void resetStats() {}
            @Override public void stopAll() {}
            @Override public boolean isStopComplete() { return true; }
            @Override public ClientHealth getHealth() { return ClientHealth.empty(); }
            @Override public void close() {}
        };

        WorkerHttpServer server = new WorkerHttpServer(0, fake);
        try {
            String url = "http://127.0.0.1:" + server.port();
            TopologyPlanner planner = new TopologyPlanner(List.of(url),
                    TopologyPlanner.WorkerMode.MIXED, new TopologyPlanner.RatioSplit(1, 1));
            try (RemoteWorkerClient client = new RemoteWorkerClient(planner)) {
                client.pauseProducers();
                client.flushProducers();
                client.resumeProducers();
            }
        } finally {
            server.stop();
        }

        assertEquals(List.of("pause", "flush", "resume"), calls);
    }
}
