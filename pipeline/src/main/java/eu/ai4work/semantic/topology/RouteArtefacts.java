/*
 * SPDX-FileCopyrightText: 2026 Unparallel Innovation, Lda.
 * SPDX-License-Identifier: MIT
 */
package eu.ai4work.semantic.topology;

import eu.ai4work.semantic.config.ArtefactManifest.Namespaces;
import eu.ai4work.semantic.mapping.RmlMappingEngine;
import eu.ai4work.semantic.routing.Route;
import eu.ai4work.semantic.serialization.JsonLdSerializer;
import eu.ai4work.semantic.validation.ShapeValidator;

/**
 * The mapping, shapes and context bound to one route. Artefacts are pinned at
 * deployment and never hot-reloaded (S10), so a holder is immutable for the
 * life of the process.
 *
 * <p>The engines are not safe to share between threads, so each
 * {@link SemanticProcessor} — one per stream task, and a task is only ever
 * driven by one stream thread at a time — loads its own holder.
 */
public record RouteArtefacts(Route route,
                             RmlMappingEngine mapper,
                             ShapeValidator validator,
                             JsonLdSerializer serializer) {

    public static RouteArtefacts load(Route route, boolean prettyJsonLd, Namespaces namespaces) {
        return new RouteArtefacts(
                route,
                RmlMappingEngine.load(route.mappingFile()),
                ShapeValidator.load(route.shapesFile(), namespaces),
                JsonLdSerializer.load(route.contextFile(), prettyJsonLd));
    }
}
