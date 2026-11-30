package dk.dtu.applications.camunda;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import dk.dtu.applications.config.CamundaClientFactory;
import dk.dtu.applications.config.Settings;
import dk.dtu.applications.flink.ApplicationInbox;
import dk.dtu.applications.model.EventType;
import dk.dtu.applications.model.IntakeEvent;
import dk.dtu.applications.model.OutgoingMessage;
import dk.dtu.applications.model.TraceSubmission;
import dk.dtu.applications.model.TraceSubmission.TraceEntry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.SmartLifecycle;
import org.springframework.stereotype.Component;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.function.Function;

/**
 * Job worker for the hiring process: BPMN send tasks (job type "send-message") and the final
 * conformance check (job type "check-conformance"). It only fetches jobs and hands them to Flink
 * through the inbox; the Flink job does the work and completes the job.
 * Each job type gets its own thread because job activation long-polls one type at a time.
 * SmartLifecycle lets Spring start/stop the polling threads with the application.
 */
@Component
public final class JobPoller implements SmartLifecycle {
    private static final Logger log = LoggerFactory.getLogger(JobPoller.class);
    static final String SEND_MESSAGE = "send-message";
    static final String CHECK_CONFORMANCE = "check-conformance";
    private static final List<JobType> JOB_TYPES = List.of(
        new JobType(SEND_MESSAGE, List.of("recipient", "hiring_id", "correlation_key", "payload"),
            job -> new IntakeEvent<>(EventType.OUTGOING_MESSAGE, toMessage(job))),
        new JobType(CHECK_CONFORMANCE, List.of("hiring_id", "dcr_trace"),
            job -> new IntakeEvent<>(EventType.TRACE_SUBMITTED, toTraceSubmission(job))));
    private static final ObjectMapper JSON = new ObjectMapper();
    private final ApplicationInbox inbox;
    private final CamundaClientFactory factory;
    private final boolean enabled = Boolean.parseBoolean(Settings.value("CAMUNDA_JOB_WORKER_ENABLED", "true"));
    private volatile boolean running;
    private final List<Thread> threads = new ArrayList<>();

    /** A job type, the variables its jobs need, and how a job becomes an inbox event. */
    private record JobType(String name, List<String> variables, Function<JsonNode, IntakeEvent<?>> toEvent) {}

    public JobPoller(ApplicationInbox inbox, CamundaClientFactory factory) {
        this.inbox = inbox;
        this.factory = factory;
    }

    @Override public synchronized void start() {
        running = true;
        if (!enabled) { log.info("Camunda job worker disabled"); return; }
        for (JobType type : JOB_TYPES) {
            CamundaClient client = new CamundaClient(factory.create());
            Thread thread = new Thread(() -> poll(client, type), "camunda-job-poller-" + type.name());
            thread.setDaemon(true);
            thread.start();
            threads.add(thread);
        }
    }

    @Override public synchronized void stop() {
        running = false;
        threads.forEach(Thread::interrupt);
        threads.clear();
    }

    @Override public boolean isRunning() { return running; }

    private void poll(CamundaClient client, JobType type) {
        log.info("Camunda job worker started type={}", type.name());
        while (running) {
            try {
                // requestTimeout must stay below the HTTP read timeout (15s).
                for (JsonNode job : client.activateJobs(type.name(), "talent-applications", Duration.ofMinutes(5), 10,
                        Duration.ofSeconds(10), type.variables())) {
                    log.info("Camunda job activated type={} jobKey={}", type.name(), job.path("jobKey").asText());
                    inbox.offer(type.toEvent().apply(job));
                }
            } catch (RuntimeException failure) {
                if (!running) break;
                log.warn("Camunda job activation failed; retrying in 5s: {}", failure.getMessage());
                try { Thread.sleep(5_000); } catch (InterruptedException interrupted) { break; }
            }
        }
        log.info("Camunda job worker stopped type={}", type.name());
    }

    static OutgoingMessage toMessage(JsonNode job) {
        JsonNode headers = job.path("customHeaders");
        JsonNode variables = job.path("variables");
        var message = new OutgoingMessage();
        message.jobKey = job.path("jobKey").asLong();
        message.processInstanceKey = job.path("processInstanceKey").asLong();
        message.channel = text(headers, "channel");
        message.kind = text(headers, "kind");
        message.subject = text(headers, "subject");
        message.message = text(headers, "message");
        message.recipient = text(variables, "recipient");
        message.hiringId = text(variables, "hiring_id");
        message.correlationKey = text(variables, "correlation_key");
        message.payload = variables.path("payload").isObject()
            ? JSON.convertValue(variables.get("payload"), new TypeReference<Map<String, Object>>() {})
            : null;
        return message;
    }

    static TraceSubmission toTraceSubmission(JsonNode job) {
        JsonNode variables = job.path("variables");
        var submission = new TraceSubmission();
        submission.jobKey = job.path("jobKey").asLong();
        submission.processInstanceKey = job.path("processInstanceKey").asLong();
        submission.hiringId = text(variables, "hiring_id");
        for (JsonNode event : variables.path("dcr_trace")) {
            submission.events.add(new TraceEntry(text(event, "activity"), text(event, "role"), text(event, "timestamp")));
        }
        return submission;
    }

    private static String text(JsonNode node, String field) {
        JsonNode value = node.get(field);
        return value == null || value.isNull() ? null : value.asText();
    }
}
