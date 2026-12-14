package dk.dtu.applications.dcr;

import dk.dtu.applications.camunda.CamundaClient;
import dk.dtu.applications.config.CamundaClientFactory;
import dk.dtu.applications.config.Settings;
import dk.dtu.applications.model.ConformanceChecker;
import dk.dtu.applications.model.ConformanceResult;
import dk.dtu.applications.model.TraceSubmission;
import dk.dtu.applications.model.TraceSubmission.TraceEntry;
import org.apache.flink.api.connector.sink2.Sink;
import org.apache.flink.api.connector.sink2.SinkWriter;
import org.apache.flink.api.connector.sink2.WriterInitContext;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.Map;

/**
 * Checks a finished hiring process's DCR trace with the conformance service, then completes its
 * "check-conformance" job with variable {@code conformance_result} so the process can end.
 * The trace is read from Camunda's element-instance history (see {@link ProcessTrace}), not from process variables.
 */
public final class ConformanceSink implements Sink<TraceSubmission> {
    private static final Logger log = LoggerFactory.getLogger(ConformanceSink.class);
    static final String DEFAULT_MODEL = "../../models/dcr/hiring_full_professor_compliance.xml";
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
        private final Duration exportWait;
        private final Duration pollInterval;
        // BPMN element id -> DCR activity, per deployed process version. Writers are not serialized by Flink,
        // so a plain map is fine here.
        private final Map<Long, Map<String, TraceEntry>> activitiesByDefinition = new HashMap<>();

        Writer(CamundaClient client, ConformanceChecker checker, Path model) {
            this(client, checker, model, Duration.ofSeconds(15), Duration.ofMillis(500));
        }

        Writer(CamundaClient client, ConformanceChecker checker, Path model, Duration exportWait, Duration pollInterval) {
            this.client = client;
            this.checker = checker;
            this.model = model;
            this.exportWait = exportWait;
            this.pollInterval = pollInterval;
        }

        @Override public void write(TraceSubmission submission, Context context) {
            ConformanceResult result;
            try {
                awaitExport(submission.elementInstanceKey);
                Map<String, TraceEntry> activities = activitiesByDefinition.computeIfAbsent(
                    submission.processDefinitionKey, key -> ProcessTrace.activities(client.processDefinitionXml(key)));
                submission.events = new ArrayList<>(ProcessTrace.events(
                    client.completedElementInstances(submission.processInstanceKey), activities));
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

        /**
         * Camunda's search API reads secondary storage, which trails the engine by a moment. Zeebe exports records in
         * order, so once this job's own element instance is searchable, every element completed before it is too.
         */
        private void awaitExport(long elementInstanceKey) {
            long deadline = System.nanoTime() + exportWait.toNanos();
            while (!client.elementInstanceVisible(elementInstanceKey)) {
                if (System.nanoTime() > deadline) {
                    throw new IllegalStateException("element instance " + elementInstanceKey + " not exported after " + exportWait);
                }
                try {
                    Thread.sleep(pollInterval.toMillis());
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                    throw new IllegalStateException("interrupted waiting for export", interrupted);
                }
            }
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
