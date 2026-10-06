/*
 * SPDX-FileCopyrightText: 2026 Unparallel Innovation, Lda.
 * SPDX-License-Identifier: MIT
 */
package eu.ai4work.semantic.config;

import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import org.yaml.snakeyaml.Yaml;

/**
 * Versions of the semantic artefacts this release is pinned to (S10), and the
 * namespace split every produced individual must respect (S8, Q1).
 *
 * <p>The versions travel with every produced record (S11, §4.3) and are
 * reported by the admin endpoint, which is the P0 exit criterion.
 */
public record ArtefactManifest(
        String artefactsVersion,
        String ontologyVersion,
        String mappingsVersion,
        String shapesVersion,
        Namespaces namespaces) {

    private static final String FILE_NAME = "manifest.yaml";

    /**
     * S8: the instance namespace for individuals minted at runtime, and the
     * vocabulary namespaces that own classes and properties.
     */
    public record Namespaces(String instance, List<String> vocabulary) {

        public boolean isInstance(String iri) {
            return iri.startsWith(instance);
        }

        public boolean isVocabulary(String iri) {
            return vocabulary.stream().anyMatch(iri::startsWith);
        }
    }

    public static ArtefactManifest load(Path artefactsDir) {
        Path file = artefactsDir.resolve(FILE_NAME);
        if (!Files.isRegularFile(file)) {
            throw new IllegalStateException("Artefact manifest not found: " + file);
        }
        try (InputStream in = Files.newInputStream(file)) {
            Map<String, Object> raw = new Yaml().load(in);
            if (raw == null) {
                throw new IllegalStateException("Artefact manifest is empty: " + file);
            }
            return new ArtefactManifest(
                    require(raw, "artefactsVersion", file),
                    require(raw, "ontologyVersion", file),
                    require(raw, "mappingsVersion", file),
                    require(raw, "shapesVersion", file),
                    namespaces(raw, file));
        } catch (IOException e) {
            throw new IllegalStateException("Cannot read artefact manifest " + file, e);
        }
    }

    @SuppressWarnings("unchecked")
    private static Namespaces namespaces(Map<String, Object> raw, Path file) {
        if (!(raw.get("namespaces") instanceof Map<?, ?> node)) {
            throw new IllegalStateException("Artefact manifest " + file
                    + " declares no 'namespaces' (S8: instance and vocabulary namespaces must be fixed)");
        }
        Map<String, Object> ns = (Map<String, Object>) node;
        Object instance = ns.get("instance");
        if (instance == null || instance.toString().isBlank()) {
            throw new IllegalStateException("Artefact manifest " + file + " is missing 'namespaces.instance'");
        }
        if (!(ns.get("vocabulary") instanceof List<?> vocabulary) || vocabulary.isEmpty()) {
            throw new IllegalStateException("Artefact manifest " + file + " is missing 'namespaces.vocabulary'");
        }
        List<String> vocab = vocabulary.stream().map(Object::toString).toList();
        for (String v : vocab) {
            if (v.startsWith(instance.toString()) || instance.toString().startsWith(v)) {
                throw new IllegalStateException("Artefact manifest " + file + ": vocabulary namespace '" + v
                        + "' overlaps the instance namespace '" + instance + "' (S8 requires them separate)");
            }
        }
        return new Namespaces(instance.toString(), vocab);
    }

    private static String require(Map<String, Object> raw, String key, Path file) {
        Object value = raw.get(key);
        if (value == null || value.toString().isBlank()) {
            throw new IllegalStateException("Artefact manifest " + file + " is missing '" + key + "'");
        }
        return value.toString();
    }
}
