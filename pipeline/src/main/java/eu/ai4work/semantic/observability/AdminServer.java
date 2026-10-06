/*
 * SPDX-FileCopyrightText: 2026 Unparallel Innovation, Lda.
 * SPDX-License-Identifier: MIT
 */
package eu.ai4work.semantic.observability;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import eu.ai4work.semantic.config.ArtefactManifest;
import eu.ai4work.semantic.routing.Route;
import eu.ai4work.semantic.routing.RoutingRegistry;
import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.function.Supplier;
import org.apache.kafka.streams.KafkaStreams;

/**
 * Health, metrics and artefact reporting.
 *
 * <p>{@code /artefacts} is the P0 exit criterion of spec §10: the running
 * application states which ontology, mapping and shapes versions it is pinned
 * to (S10) and which topics it is therefore subscribed to (S14).
 */
public final class AdminServer implements AutoCloseable {

    private static final ObjectMapper JSON = new ObjectMapper();

    private final HttpServer server;

    public AdminServer(int port,
                       PipelineMetrics metrics,
                       ArtefactManifest manifest,
                       RoutingRegistry registry,
                       String pipelineVersion,
                       Supplier<KafkaStreams.State> state) throws IOException {
        this.server = HttpServer.create(new InetSocketAddress(port), 0);
        server.createContext("/metrics", exchange ->
                respond(exchange, 200, "text/plain; version=0.0.4; charset=utf-8", metrics.scrape()));
        server.createContext("/healthz", exchange -> {
            KafkaStreams.State current = state.get();
            boolean healthy = current != KafkaStreams.State.ERROR
                    && current != KafkaStreams.State.NOT_RUNNING;
            respond(exchange, healthy ? 200 : 503, "application/json",
                    "{\"state\":\"" + current + "\"}");
        });
        server.createContext("/readyz", exchange -> {
            KafkaStreams.State current = state.get();
            boolean ready = current == KafkaStreams.State.RUNNING;
            respond(exchange, ready ? 200 : 503, "application/json",
                    "{\"state\":\"" + current + "\"}");
        });
        server.createContext("/artefacts", exchange ->
                respond(exchange, 200, "application/json",
                        artefacts(manifest, registry, pipelineVersion, state.get())));
    }

    public void start() {
        server.start();
    }

    @Override
    public void close() {
        server.stop(0);
    }

    public int port() {
        return server.getAddress().getPort();
    }

    private static String artefacts(ArtefactManifest manifest, RoutingRegistry registry,
                                    String pipelineVersion, KafkaStreams.State state) {
        ObjectNode root = JSON.createObjectNode();
        root.put("pipelineVersion", pipelineVersion);
        root.put("state", state.toString());
        ObjectNode versions = root.putObject("artefacts");
        versions.put("artefactsVersion", manifest.artefactsVersion());
        versions.put("ontologyVersion", manifest.ontologyVersion());
        versions.put("mappingsVersion", manifest.mappingsVersion());
        versions.put("shapesVersion", manifest.shapesVersion());
        root.put("routingRegistryVersion", registry.version());
        ArrayNode routes = root.putArray("routes");
        for (Route route : registry.routes()) {
            ObjectNode node = routes.addObject();
            node.put("id", route.id());
            node.put("enabled", route.enabled());
            node.put("sourceTopic", route.sourceTopic());
            node.put("semanticTopic", route.semanticTopic());
            node.put("deadLetterTopic", route.deadLetterTopic());
            node.put("mapping", route.mappingFile().getFileName().toString());
            node.put("shapes", route.shapesFile().getFileName().toString());
        }
        return root.toPrettyString();
    }

    private static void respond(HttpExchange exchange, int status, String contentType, String body)
            throws IOException {
        byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
        exchange.getResponseHeaders().add("Content-Type", contentType);
        exchange.sendResponseHeaders(status, bytes.length);
        try (OutputStream out = exchange.getResponseBody()) {
            out.write(bytes);
        }
    }
}
