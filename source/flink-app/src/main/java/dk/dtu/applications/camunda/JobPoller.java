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
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.SmartLifecycle;
import org.springframework.stereotype.Component;
import java.time.Duration;
import java.util.List;
import java.util.Map;

/**
 * Job worker for BPMN send tasks (job type "send-message"). It only fetches jobs and hands them to
 * Flink through the inbox; the Flink job delivers the message and completes the job.
 * SmartLifecycle lets Spring start/stop the polling thread with the application.
 */
@Component
public final class JobPoller implements SmartLifecycle {
    private static final Logger log = LoggerFactory.getLogger(JobPoller.class);
    static final String JOB_TYPE = "send-message";
    private static final List<String> VARIABLES = List.of("recipient", "hiring_id", "correlation_key", "payload");
    private static final ObjectMapper JSON = new ObjectMapper();
    private final ApplicationInbox inbox;
    private final CamundaClientFactory factory;
    private final boolean enabled = Boolean.parseBoolean(Settings.value("CAMUNDA_JOB_WORKER_ENABLED", "true"));
    private volatile boolean running;
    private Thread thread;

    public JobPoller(ApplicationInbox inbox, CamundaClientFactory factory) {
        this.inbox = inbox;
        this.factory = factory;
    }

    @Override public synchronized void start() {
        running = true;
        if (!enabled) { log.info("Camunda job worker disabled"); return; }
        CamundaClient client = new CamundaClient(factory.create());
        thread = new Thread(() -> poll(client), "camunda-job-poller");
        thread.setDaemon(true);
        thread.start();
    }

    @Override public synchronized void stop() {
        running = false;
        if (thread != null) thread.interrupt();
    }

    @Override public boolean isRunning() { return running; }

    private void poll(CamundaClient client) {
        log.info("Camunda job worker started type={}", JOB_TYPE);
        while (running) {
            try {
                // requestTimeout must stay below the HTTP read timeout (15s).
                for (JsonNode job : client.activateJobs(JOB_TYPE, "talent-applications", Duration.ofMinutes(5), 10,
                        Duration.ofSeconds(10), VARIABLES)) {
                    OutgoingMessage message = toMessage(job);
                    log.info("Send task job activated jobKey={} channel={}", message.jobKey, message.channel);
                    inbox.offer(new IntakeEvent<>(EventType.OUTGOING_MESSAGE, message));
                }
            } catch (RuntimeException failure) {
                if (!running) break;
                log.warn("Camunda job activation failed; retrying in 5s: {}", failure.getMessage());
                try { Thread.sleep(5_000); } catch (InterruptedException interrupted) { break; }
            }
        }
        log.info("Camunda job worker stopped");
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

    private static String text(JsonNode node, String field) {
        JsonNode value = node.get(field);
        return value == null || value.isNull() ? null : value.asText();
    }
}
