package eu.ai4work.semantic.config;

import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;
import org.yaml.snakeyaml.Yaml;

/**
 * Versions of the semantic artefacts this release is pinned to (S10).
 * They travel with every produced record (S11, §4.3) and are reported by the
 * admin endpoint, which is the P0 exit criterion.
 */
public record ArtefactManifest(
        String artefactsVersion,
        String ontologyVersion,
        String mappingsVersion,
        String shapesVersion) {

    private static final String FILE_NAME = "manifest.yaml";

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
                    require(raw, "shapesVersion", file));
        } catch (IOException e) {
            throw new IllegalStateException("Cannot read artefact manifest " + file, e);
        }
    }

    private static String require(Map<String, Object> raw, String key, Path file) {
        Object value = raw.get(key);
        if (value == null || value.toString().isBlank()) {
            throw new IllegalStateException("Artefact manifest " + file + " is missing '" + key + "'");
        }
        return value.toString();
    }
}
