package dev.dimster.worker;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.sun.net.httpserver.HttpServer;
import dev.dimster.ConsumerProcMode;
import dev.dimster.ConsumerType;
import dev.dimster.worker.topology.ConsumerSet;
import dev.dimster.worker.topology.TopologyPlanner;
import dev.dimster.worker.topology.VirtualConsumer;
import dev.dimster.worker.topology.VirtualProducer;
import org.junit.Test;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;

import static org.junit.Assert.*;

/**
 * Verifies that {@link RemoteWorkerClient} routes {@code removeProducers} and
 * {@code removeConsumers} only to the workers that own those clients (instead
 * of broadcasting every name to every worker), while falling back to broadcast
 * for unmapped names.
 */
public class RemoteWorkerClientRoutingTest {

    private static final ObjectMapper JSON = new ObjectMapper();

    @Test
    public void removeProducersAndConsumersRoutePerWorkerAndFallbackForUnmappedNames() throws Exception {
        RecordingWorkerServer w0 = new RecordingWorkerServer();
        RecordingWorkerServer w1 = new RecordingWorkerServer();
        RecordingWorkerServer w2 = new RecordingWorkerServer();
        try {
            List<String> urls = List.of(w0.url(), w1.url(), w2.url());
            TopologyPlanner planner = new TopologyPlanner(
                    urls, TopologyPlanner.WorkerMode.MIXED, new TopologyPlanner.RatioSplit(1, 1));
            RemoteWorkerClient client = new RemoteWorkerClient(planner);

            // Seed producers across all 3 workers (w0: i0,i1; w1: i2,i3; w2: i4).
            client.createProducers(List.of(
                    new VirtualProducer(w0.url(), "orders", 0, new int[0]),
                    new VirtualProducer(w0.url(), "orders", 1, new int[0]),
                    new VirtualProducer(w1.url(), "orders", 2, new int[0]),
                    new VirtualProducer(w1.url(), "orders", 3, new int[0])));
            client.addProducers(List.of(
                    new VirtualProducer(w2.url(), "orders", 4, new int[0])));

            // Remove one producer on w0 and one on w2 — w1 must receive ZERO remove requests.
            client.removeProducers(List.of("producer-orders-i1", "producer-orders-i4"));

            assertEquals(List.of(List.of("producer-orders-i1")), w0.removedProducers());
            assertTrue("unaffected worker w1 must receive no /remove-producers call",
                    w1.removedProducers().isEmpty());
            assertEquals(List.of(List.of("producer-orders-i4")), w2.removedProducers());

            // Seed consumers across all 3 workers, then remove only on w1.
            client.createConsumers(new ConsumerSet(
                    List.of(
                            new VirtualConsumer(w0.url(), "orders", "g0", 0, List.of()),
                            new VirtualConsumer(w1.url(), "orders", "g0", 1, List.of()),
                            new VirtualConsumer(w2.url(), "orders", "g0", 2, List.of())),
                    ConsumerType.CONSUMER_GROUP, 0, 0, 1, ConsumerProcMode.BLOCKING, 0));
            client.addConsumers(new ConsumerSet(
                    List.of(new VirtualConsumer(w1.url(), "orders", "g0", 3, List.of())),
                    ConsumerType.CONSUMER_GROUP, 0, 0, 1, ConsumerProcMode.BLOCKING, 0));

            client.removeConsumers(List.of("consumer-orders-g0-i1", "consumer-orders-g0-i3"));

            assertTrue("unaffected worker w0 must receive no /remove-consumers call",
                    w0.removedConsumers().isEmpty());
            assertEquals(List.of(List.of("consumer-orders-g0-i1", "consumer-orders-g0-i3")),
                    w1.removedConsumers());
            assertTrue("unaffected worker w2 must receive no /remove-consumers call",
                    w2.removedConsumers().isEmpty());

            // After stopAll clears ownership maps, removing an unknown name falls back to broadcast.
            client.stopAll();
            w0.clear(); w1.clear(); w2.clear();

            client.removeProducers(List.of("producer-unknown-i99"));
            assertEquals(List.of(List.of("producer-unknown-i99")), w0.removedProducers());
            assertEquals(List.of(List.of("producer-unknown-i99")), w1.removedProducers());
            assertEquals(List.of(List.of("producer-unknown-i99")), w2.removedProducers());

            client.removeConsumers(List.of("consumer-unknown-i99"));
            assertEquals(List.of(List.of("consumer-unknown-i99")), w0.removedConsumers());
            assertEquals(List.of(List.of("consumer-unknown-i99")), w1.removedConsumers());
            assertEquals(List.of(List.of("consumer-unknown-i99")), w2.removedConsumers());
        } finally {
            w0.close();
            w1.close();
            w2.close();
        }
    }

    /** Minimal loopback HTTP stub that accepts worker POSTs and records remove payloads. */
    private static final class RecordingWorkerServer implements AutoCloseable {
        private final HttpServer server;
        private final Map<String, List<List<String>>> payloadsByPath = new ConcurrentHashMap<>();

        RecordingWorkerServer() throws IOException {
            this.server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
            server.createContext("/", exchange -> {
                String path = exchange.getRequestURI().getPath();
                byte[] body = exchange.getRequestBody().readAllBytes();
                if ("/remove-producers".equals(path) || "/remove-consumers".equals(path)) {
                    List<String> names = JSON.readValue(body, new TypeReference<>() {});
                    payloadsByPath.computeIfAbsent(path, k -> new CopyOnWriteArrayList<>()).add(names);
                }
                exchange.sendResponseHeaders(200, -1);
                exchange.close();
            });
            server.start();
        }

        String url() {
            return "http://127.0.0.1:" + server.getAddress().getPort();
        }

        List<List<String>> removedProducers() {
            return new ArrayList<>(payloadsByPath.getOrDefault("/remove-producers", List.of()));
        }

        List<List<String>> removedConsumers() {
            return new ArrayList<>(payloadsByPath.getOrDefault("/remove-consumers", List.of()));
        }

        void clear() {
            payloadsByPath.clear();
        }

        @Override
        public void close() {
            server.stop(0);
        }
    }
}
