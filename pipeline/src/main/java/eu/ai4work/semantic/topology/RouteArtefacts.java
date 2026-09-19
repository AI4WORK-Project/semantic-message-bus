package eu.ai4work.semantic.topology;

import eu.ai4work.semantic.mapping.RmlMappingEngine;
import eu.ai4work.semantic.routing.Route;
import eu.ai4work.semantic.serialization.JsonLdSerializer;
import eu.ai4work.semantic.validation.ShapeValidator;

/**
 * The mapping, shapes and context bound to one route, loaded once and reused
 * for every record of that route. Artefacts are pinned at deployment and never
 * hot-reloaded (S10), so this holder is immutable for the life of the process.
 *
 * <p>The engines are not thread-safe, so the topology keeps one holder per
 * stream thread.
 */
public record RouteArtefacts(Route route,
                             RmlMappingEngine mapper,
                             ShapeValidator validator,
                             JsonLdSerializer serializer) {

    public static RouteArtefacts load(Route route, boolean prettyJsonLd) {
        return new RouteArtefacts(
                route,
                RmlMappingEngine.load(route.mappingFile()),
                ShapeValidator.load(route.shapesFile()),
                JsonLdSerializer.load(route.contextFile(), prettyJsonLd));
    }
}
