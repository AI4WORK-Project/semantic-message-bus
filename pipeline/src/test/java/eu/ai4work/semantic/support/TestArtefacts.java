package eu.ai4work.semantic.support;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;

/**
 * Locates the real {@code /artefacts} tree from the test working directory.
 * Tests exercise the exact ontologies, mappings, shapes and routing registry
 * the pipeline loads at runtime (spec SEM-01 §5.1) rather than a duplicate
 * copy that could silently drift out of sync.
 */
public final class TestArtefacts {

    private TestArtefacts() {
    }

    public static Path root() {
        Path fromModuleRoot = Path.of("..", "artefacts").normalize();
        if (Files.isDirectory(fromModuleRoot)) {
            return fromModuleRoot.toAbsolutePath();
        }
        Path fromWorkingDir = Path.of("artefacts").normalize();
        if (Files.isDirectory(fromWorkingDir)) {
            return fromWorkingDir.toAbsolutePath();
        }
        throw new UncheckedIOException(new IOException(
                "Cannot locate the artefacts/ tree from " + Path.of("").toAbsolutePath()));
    }

    public static Path resolve(String relative) {
        return root().resolve(relative);
    }

    public static byte[] readTestPayload(String name) {
        try {
            return Files.readAllBytes(resolve("tests/manufacturing/" + name));
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }
}
