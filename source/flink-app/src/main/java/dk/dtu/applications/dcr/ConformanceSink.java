package dk.dtu.applications.dcr;

import dk.dtu.applications.camunda.CamundaClient;
import dk.dtu.applications.config.CamundaClientFactory;
import dk.dtu.applications.config.Settings;
import dk.dtu.applications.model.ConformanceChecker;
import dk.dtu.applications.model.ConformanceResult;
import dk.dtu.applications.model.TraceSubmission;
import org.apache.flink.api.connector.sink2.Sink;
import org.apache.flink.api.connector.sink2.SinkWriter;
import org.apache.flink.api.connector.sink2.WriterInitContext;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.Map;

/**
 * Checks a finished hiring process's DCR trace with the conformance service, then completes its
 * "check-conformance" job with variable {@code conformance_result} so the process can end.
 */
public final class ConformanceSink implements Sink<TraceSubmission> {
    private static final Logger log = LoggerFactory.getLogger(ConformanceSink.class);
    static final String DEFAULT_MODEL = "../../models/bpmn/hiring_full_professor_compliance.xml";
    private final CamundaClientFactory factory;

    public ConformanceSink(CamundaClientFactory factory) { this.factory = factory; }

    // Built per writer, not stored as fields: the sink object is serialized by Flink.
    @Override public SinkWriter<TraceSubmission> createWriter(WriterInitContext context) {
        Path model = Path.of(Settings.value("HIRING_DCR_MODEL", DEFAULT_MODEL));
        return new Writer(new CamundaClient(factory.create()), new ConformanceChecker(), model);
    }

    static final class Writer implements SinkWriter<TraceSubmission> {
        private final CamundaClient client;
        private final ConformanceChecker checker;
        private final Path model;

        Writer(CamundaClient client, ConformanceChecker checker, Path model) {
            this.client = client;
            this.checker = checker;
            this.model = model;
        }

        @Override public void write(TraceSubmission submission, Context context) {
            ConformanceResult result;
            try {
                String modelXml = Files.readString(model, StandardCharsets.UTF_8);
                result = checker.checkXml(modelXml, model.getFileName().toString(),
                    XesLog.of("hiring-" + submission.hiringId, submission.events),
                    "hiring-" + submission.hiringId + ".xes");
            } catch (IOException | RuntimeException failure) {
                // Leave the job uncompleted: Camunda redelivers it after the job timeout.
                log.error("Conformance check failed hiringId={} jobKey={} model={}: {}", submission.hiringId,
                    submission.jobKey, model, failure.toString());
                return;
            }
            log.info("Hiring trace checked hiringId={} events={} conformant={}", submission.hiringId,
                submission.events.size(), result.conformant());
            client.completeJob(submission.jobKey, Map.of("conformance_result", variables(result)));
        }

        static Map<String, Object> variables(ConformanceResult result) {
            Map<String, Object> variables = new HashMap<>();
            variables.put("conformant", result.conformant());
            variables.put("conforming", result.conforming());
            variables.put("partiallyViolating", result.partiallyViolating());
            variables.put("violating", result.violating());
            variables.put("structuralViolations", result.totalStructuralViolations());
            variables.put("timeViolations", result.totalTimeViolations());
            variables.put("details", result.details() == null ? "" : result.details());
            return variables;
        }

        @Override public void flush(boolean endOfInput) {}
        @Override public void close() {}
    }
}
