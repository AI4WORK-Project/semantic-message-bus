package eu.ai4work.semantic.validation;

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
import org.apache.jena.riot.Lang;
import org.apache.jena.riot.RDFDataMgr;
import org.apache.jena.riot.RDFParser;
import org.apache.jena.riot.RiotException;
import org.apache.jena.shacl.Shapes;
import org.apache.jena.shacl.ValidationReport;
import org.apache.jena.shacl.validation.ReportEntry;

/**
 * Stage 3 of the pipeline (spec SEM-01 §4.1): validate the mapped graph against
 * the SHACL shapes bound to its topic, using Apache Jena.
 *
 * <p>The shapes are parsed once at load time; only the per-record validation is
 * on the hot path. Instances are not thread-safe — the topology holds one per
 * stream thread.
 */
public final class ShapeValidator {

    private final Shapes shapes;
    private final Path shapesFile;

    private ShapeValidator(Path shapesFile, Shapes shapes) {
        this.shapesFile = shapesFile;
        this.shapes = shapes;
    }

    public static ShapeValidator load(Path shapesFile) {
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
        return new ShapeValidator(shapesFile, Shapes.parse(graph));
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
        if (report.conforms()) {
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
        StringWriter turtle = new StringWriter();
        RDFDataMgr.write(turtle, report.getModel(), Lang.TURTLE);
        return new ValidationOutcome(false, turtle.toString(), List.copyOf(messages));
    }
}
