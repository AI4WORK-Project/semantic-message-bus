/*
 * SPDX-FileCopyrightText: 2026 Unparallel Innovation, Lda.
 * SPDX-License-Identifier: MIT
 */
package eu.ai4work.semantic.routing;

import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import org.yaml.snakeyaml.Yaml;

/**
 * The routing registry of spec SEM-01 §4.2, loaded from {@code routing.yaml}.
 *
 * <p>Loading is strict on purpose: a typo in a topic name or a mapping path is
 * a deployment-time failure, not a silent no-op at runtime. Onboarding a
 * producer is therefore a reviewable configuration change (S14).
 */
public final class RoutingRegistry {

    private static final String FILE_NAME = "routing.yaml";
    private static final Set<String> ROUTE_KEYS = Set.of(
            "id", "description", "sourceTopic", "mapping", "shapes",
            "semanticTopic", "deadLetterTopic", "enabled", "context");

    private final int version;
    private final List<Route> routes;

    private RoutingRegistry(int version, List<Route> routes) {
        this.version = version;
        this.routes = List.copyOf(routes);
    }

    public int version() {
        return version;
    }

    /** All routes, including disabled ones (reported by the admin endpoint). */
    public List<Route> routes() {
        return routes;
    }

    public List<Route> enabledRoutes() {
        return routes.stream().filter(Route::enabled).toList();
    }

    public static RoutingRegistry load(Path artefactsDir) {
        return load(artefactsDir, Set.of());
    }

    /** {@code enable}: ids of routes to switch on even where the file leaves them off. */
    public static RoutingRegistry load(Path artefactsDir, Set<String> enable) {
        Path file = artefactsDir.resolve(FILE_NAME);
        if (!Files.isRegularFile(file)) {
            throw new IllegalStateException("Routing registry not found: " + file);
        }
        try (InputStream in = Files.newInputStream(file)) {
            return parse(new Yaml().load(in), artefactsDir, file, enable);
        } catch (IOException e) {
            throw new IllegalStateException("Cannot read routing registry " + file, e);
        }
    }

    static RoutingRegistry parse(Map<String, Object> raw, Path artefactsDir, Path file) {
        return parse(raw, artefactsDir, file, Set.of());
    }

    @SuppressWarnings("unchecked")
    static RoutingRegistry parse(Map<String, Object> raw, Path artefactsDir, Path file, Set<String> enable) {
        if (raw == null) {
            throw new IllegalStateException("Routing registry is empty: " + file);
        }
        int version = (int) raw.getOrDefault("version", 1);
        if (version != 1) {
            throw new IllegalStateException(
                    "Routing registry " + file + " declares unsupported version " + version);
        }
        Map<String, Object> defaults = (Map<String, Object>) raw.getOrDefault("defaults", Map.of());
        Object routesNode = raw.get("routes");
        if (!(routesNode instanceof List<?> rawRoutes) || rawRoutes.isEmpty()) {
            throw new IllegalStateException("Routing registry " + file + " declares no routes");
        }

        List<Route> routes = new ArrayList<>();
        Set<String> seenIds = new HashSet<>();
        Set<String> seenSourceTopics = new HashSet<>();
        for (Object element : rawRoutes) {
            Map<String, Object> entry = (Map<String, Object>) element;
            for (String key : entry.keySet()) {
                if (!ROUTE_KEYS.contains(key)) {
                    throw new IllegalStateException("Route '" + entry.get("id") + "' in " + file
                            + " has unknown key '" + key + "'; known keys are " + ROUTE_KEYS);
                }
            }
            String id = required(entry, "id", file);
            if (!seenIds.add(id)) {
                throw new IllegalStateException("Duplicate route id '" + id + "' in " + file);
            }
            String sourceTopic = required(entry, "sourceTopic", file);
            boolean enabled = Boolean.parseBoolean(
                    String.valueOf(entry.getOrDefault("enabled", Boolean.TRUE))) || enable.contains(id);
            if (enabled && !seenSourceTopics.add(sourceTopic)) {
                throw new IllegalStateException("Source topic '" + sourceTopic
                        + "' is claimed by more than one enabled route in " + file);
            }
            String semanticTopic = required(entry, "semanticTopic", file);
            String deadLetterTopic = Objects.toString(
                    entry.getOrDefault("deadLetterTopic", defaults.get("deadLetterTopic")), "");
            if (deadLetterTopic.isBlank()) {
                throw new IllegalStateException("Route '" + id + "' in " + file
                        + " has no deadLetterTopic and no default is declared");
            }
            if (semanticTopic.equals(sourceTopic) || deadLetterTopic.equals(sourceTopic)) {
                // Would make the layer feed itself and violate S14.
                throw new IllegalStateException("Route '" + id + "' in " + file
                        + " writes back to its own source topic '" + sourceTopic + "'");
            }
            if (semanticTopic.equals(deadLetterTopic)) {
                // Consumers could no longer tell validated events from quarantined ones.
                throw new IllegalStateException("Route '" + id + "' in " + file
                        + " uses the same topic '" + semanticTopic + "' for semantic and dead-letter output");
            }
            Path mapping = resolveMapping(artefactsDir, required(entry, "mapping", file), id);
            Path shapes = resolveExisting(artefactsDir, required(entry, "shapes", file), id, "shapes");
            Path context = resolveExisting(artefactsDir,
                    Objects.toString(entry.getOrDefault("context", defaults.get("context")), ""),
                    id, "context");
            routes.add(new Route(id,
                    Objects.toString(entry.getOrDefault("description", ""), ""),
                    sourceTopic, mapping, shapes, context, semanticTopic, deadLetterTopic, enabled));
        }
        List<String> unknown = enable.stream().filter(id -> !seenIds.contains(id)).sorted().toList();
        if (!unknown.isEmpty()) {
            throw new IllegalStateException("Routes to enable " + unknown + " are not in " + file
                    + "; its routes are " + routes.stream().map(Route::id).toList());
        }
        rejectCrossRouteLoops(routes, file);
        return new RoutingRegistry(version, routes);
    }

    /**
     * The layer consumes original topics only (S14, §4.2). A route whose source
     * is another route's semantic or dead-letter topic would feed the layer's
     * own output back into a mapping written for a producer's native format.
     */
    private static void rejectCrossRouteLoops(List<Route> routes, Path file) {
        Map<String, String> outputs = new java.util.HashMap<>();
        for (Route route : routes) {
            if (route.enabled()) {
                outputs.put(route.semanticTopic(), route.id());
                outputs.put(route.deadLetterTopic(), route.id());
            }
        }
        for (Route route : routes) {
            if (route.enabled() && outputs.containsKey(route.sourceTopic())) {
                throw new IllegalStateException("Route '" + route.id() + "' in " + file + " consumes '"
                        + route.sourceTopic() + "', which is an output topic of route '"
                        + outputs.get(route.sourceTopic()) + "'; the layer only consumes original topics (S14)");
            }
        }
    }

    /**
     * Accepts either the YARRRML source (the form proposed in §4.2) or compiled
     * RML Turtle. YARRRML is what humans author, but the engine consumes RML,
     * so a {@code *.yarrrml.yml} reference resolves to the sibling
     * {@code *.rml.ttl} produced by {@code tools/compile-mappings.sh}.
     */
    private static Path resolveMapping(Path artefactsDir, String declared, String routeId) {
        String path = declared;
        if (path.endsWith(".yarrrml.yml") || path.endsWith(".yarrrml.yaml")) {
            path = path.substring(0, path.lastIndexOf(".yarrrml.")) + ".rml.ttl";
        }
        Path resolved = artefactsDir.resolve(path);
        if (!Files.isRegularFile(resolved)) {
            String hint = path.equals(declared) ? ""
                    : " (compiled from '" + declared + "'; run tools/compile-mappings.sh)";
            throw new IllegalStateException(
                    "Route '" + routeId + "' references missing mapping " + resolved + hint);
        }
        return resolved;
    }

    private static Path resolveExisting(Path artefactsDir, String declared, String routeId, String what) {
        if (declared == null || declared.isBlank()) {
            throw new IllegalStateException("Route '" + routeId + "' declares no " + what + " file");
        }
        Path resolved = artefactsDir.resolve(declared);
        if (!Files.isRegularFile(resolved)) {
            throw new IllegalStateException(
                    "Route '" + routeId + "' references missing " + what + " file " + resolved);
        }
        return resolved;
    }

    private static String required(Map<String, Object> entry, String key, Path file) {
        Object value = entry.get(key);
        if (value == null || value.toString().isBlank()) {
            throw new IllegalStateException(
                    "Route " + entry.getOrDefault("id", "<unnamed>") + " in " + file + " is missing '" + key + "'");
        }
        return value.toString().trim();
    }
}
