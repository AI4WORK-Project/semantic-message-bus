/*
 * SPDX-FileCopyrightText: 2026 Unparallel Innovation, Lda.
 * SPDX-License-Identifier: MIT
 */
package eu.ai4work.semantic.support;

import eu.ai4work.semantic.config.ArtefactManifest;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.stream.Stream;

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

    /** The S8 namespaces pinned in the real manifest. */
    public static ArtefactManifest.Namespaces namespaces() {
        return ArtefactManifest.load(root()).namespaces();
    }

    /**
     * Copies the real artefacts tree into {@code target} so a test can break
     * one file (a shape, a version, a term) without touching the originals.
     */
    public static Path copyTo(Path target) {
        Path source = root();
        try (Stream<Path> paths = Files.walk(source)) {
            for (Path path : paths.toList()) {
                Path dest = target.resolve(source.relativize(path).toString());
                if (Files.isDirectory(path)) {
                    Files.createDirectories(dest);
                } else {
                    Files.copy(path, dest);
                }
            }
            return target;
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    public static byte[] readTestPayload(String name) {
        return readTestPayload("manufacturing", name);
    }

    public static byte[] readTestPayload(String domain, String name) {
        try {
            return Files.readAllBytes(resolve("tests/" + domain + "/" + name));
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }
}
