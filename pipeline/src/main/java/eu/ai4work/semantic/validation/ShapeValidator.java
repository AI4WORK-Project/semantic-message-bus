/*
 * SPDX-FileCopyrightText: 2026 Unparallel Innovation, Lda.
 * SPDX-License-Identifier: MIT
 */
package eu.ai4work.semantic.validation;

import eu.ai4work.semantic.config.ArtefactManifest.Namespaces;
import java.io.IOException;
import java.io.InputStream;
import java.io.StringWriter;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import org.apache.jena.graph.Graph;
import org.apache.jena.rdf.model.Model;
import org.apache.jena.rdf.model.ModelFactory;
import org.apache.jena.rdf.model.Resource;
import org.apache.jena.riot.Lang;
import org.apache.jena.riot.RDFDataMgr;
import org.apache.jena.riot.RDFParser;
import org.apache.jena.riot.RiotException;
import org.apache.jena.shacl.Shapes;
import org.apache.jena.shacl.ValidationReport;
import org.apache.jena.shacl.validation.ReportEntry;
import org.apache.jena.shacl.vocabulary.SHACL;
import org.apache.jena.vocabulary.RDF;

/**
 * Stage 3 of the pipeline (spec SEM-01 §4.1): validate the mapped graph against
 * the SHACL shapes bound to its topic (Apache Jena), plus the route-independent
 * {@link OutputContract} (§4.3 typed nodes, S8 namespaces).
 *
 * <p>Both produce results in one SHACL validation report, so a dead-letter
 * record always carries a single Turtle report regardless of which kind of
 * check failed (S9). Note SHACL's own definition of conformance: a result of
 * <em>any</em> severity ({@code sh:Warning} included) makes the graph
 * non-conformant, and therefore quarantines the record.
 *
 * <p>The shapes are parsed once at load time; only the per-record validation is
 * on the hot path. Instances are not shared across stream threads — the
 * topology loads one per processor.
 */
public final class ShapeValidator {

    private final Shapes shapes;
    private final Path shapesFile;
    private final OutputContract contract;

    private ShapeValidator(Path shapesFile, Shapes shapes, OutputContract contract) {
        this.shapesFile = shapesFile;
        this.shapes = shapes;
        this.contract = contract;
    }

    public static ShapeValidator load(Path shapesFile, Namespaces namespaces) {
        Model shapesModel = ModelFactory.createDefaultModel();
        try (InputStream in = Files.newInputStream(shapesFile)) {
            RDFParser.create().source(in).lang(Lang.TURTLE).parse(shapesModel);
        } catch (IOException | RiotException e) {
            throw new IllegalStateException("Cannot read SHACL shapes " + shapesFile, e);
        }
        Graph graph = shapesModel.getGraph();
        if (graph.isEmpty()) {
            throw new IllegalStateException("SHACL shapes file is empty: " + shapesFile);
        }
        Shapes shapes;
        try {
            shapes = Shapes.parse(graph);
        } catch (RuntimeException e) {
            throw new IllegalStateException("SHACL shapes " + shapesFile + " are not valid SHACL: "
                    + e.getMessage(), e);
        }
        if (shapes.numRootShapes() == 0) {
            throw new IllegalStateException("SHACL shapes file " + shapesFile + " declares no targeted shapes");
        }
        return new ShapeValidator(shapesFile, shapes, new OutputContract(namespaces));
    }

    public Path shapesFile() {
        return shapesFile;
    }

    public int shapeCount() {
        return (int) shapes.numRootShapes();
    }

    public ValidationOutcome validate(Model data) {
        ValidationReport report = org.apache.jena.shacl.ShaclValidator.get()
                .validate(shapes, data.getGraph());
        List<OutputContract.Violation> contractViolations = contract.check(data);

        if (report.conforms() && contractViolations.isEmpty()) {
            return new ValidationOutcome(true, null, List.of());
        }

        List<String> messages = new ArrayList<>();
        for (ReportEntry entry : report.getEntries()) {
            StringBuilder line = new StringBuilder();
            if (entry.focusNode() != null) {
                line.append(entry.focusNode()).append(' ');
            }
            if (entry.resultPath() != null) {
                line.append(entry.resultPath()).append(": ");
            }
            line.append(entry.message() != null ? entry.message()
                    : String.valueOf(entry.constraint()));
            messages.add(line.toString().trim());
        }
        for (OutputContract.Violation v : contractViolations) {
            messages.add(v.focusNode() + (v.path() != null ? " <" + v.path() + ">" : "") + ": " + v.message());
        }

        Model reportModel = ModelFactory.createDefaultModel().add(report.getModel());
        appendContractResults(reportModel, contractViolations);

        StringWriter turtle = new StringWriter();
        RDFDataMgr.write(turtle, reportModel, Lang.TURTLE);
        return new ValidationOutcome(false, turtle.toString(), List.copyOf(messages));
    }

    /** Adds contract violations as sh:ValidationResult nodes and forces sh:conforms false. */
    private static void appendContractResults(Model reportModel, List<OutputContract.Violation> violations) {
        if (violations.isEmpty()) {
            return;
        }
        Resource reportNode = reportModel.listSubjectsWithProperty(RDF.type,
                reportModel.createResource(SHACL.ValidationReport.getURI())).nextOptional()
                .orElseGet(() -> reportModel.createResource()
                        .addProperty(RDF.type, reportModel.createResource(SHACL.ValidationReport.getURI())));
        reportNode.removeAll(reportModel.createProperty(SHACL.conforms.getURI()));
        reportNode.addLiteral(reportModel.createProperty(SHACL.conforms.getURI()), false);

        for (OutputContract.Violation v : violations) {
            Resource result = reportModel.createResource()
                    .addProperty(RDF.type, reportModel.createResource(SHACL.ValidationResult.getURI()))
                    .addProperty(reportModel.createProperty(SHACL.focusNode.getURI()),
                            reportModel.createResource(v.focusNode()))
                    .addProperty(reportModel.createProperty(SHACL.resultMessage.getURI()), v.message())
                    .addProperty(reportModel.createProperty(SHACL.resultSeverity.getURI()),
                            reportModel.createResource(SHACL.Violation.getURI()))
                    .addProperty(reportModel.createProperty(SHACL.sourceConstraintComponent.getURI()),
                            reportModel.createResource(v.component()));
            if (v.path() != null) {
                result.addProperty(reportModel.createProperty(SHACL.resultPath.getURI()),
                        reportModel.createResource(v.path()));
            }
            reportNode.addProperty(reportModel.createProperty(SHACL.result.getURI()), result);
        }
    }
}
