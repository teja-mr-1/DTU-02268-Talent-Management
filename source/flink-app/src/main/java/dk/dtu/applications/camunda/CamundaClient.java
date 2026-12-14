package dk.dtu.applications.camunda;

import com.fasterxml.jackson.databind.JsonNode;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.MediaType;
import org.springframework.web.client.RestClient;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/** Thin wrapper over the Camunda 8 REST API (v2) calls the app needs. */
public final class CamundaClient {
    private static final Logger log = LoggerFactory.getLogger(CamundaClient.class);
    private final RestClient client;

    public CamundaClient(RestClient client) { this.client = client; }

    /** Starts a process instance; returns false if Camunda rejected the request. */
    public boolean createInstance(String processId, Map<String, Object> variables) {
        int status = post("/process-instances", Map.of("processDefinitionId", processId, "variables", variables));
        if (!ok(status)) log.error("Camunda process request rejected processId={} status={}", processId, status);
        return ok(status);
    }

    /**
     * Publishes a message. With a TTL the message is buffered until a matching subscription opens;
     * Camunda rejects a second publication with the same messageId while the first is buffered.
     */
    public void publishMessage(String name, String correlationKey, String messageId, Duration ttl,
            Map<String, Object> variables) {
        Map<String, Object> body = new HashMap<>();
        body.put("name", name);
        body.put("correlationKey", correlationKey == null ? "" : correlationKey);
        body.put("timeToLive", ttl.toMillis());
        body.put("variables", variables);
        if (messageId != null) body.put("messageId", messageId);
        int status = post("/messages/publication", body);
        if (status == 409) {
            log.info("Camunda message already published name={} messageId={}", name, messageId);
        } else if (!ok(status)) {
            throw new IllegalStateException("Camunda rejected message " + name + " status=" + status);
        } else {
            log.info("Camunda message published name={} correlationKey={}", name, correlationKey);
        }
    }

    /** Long-polls for jobs of a type. */
    public List<JsonNode> activateJobs(String type, String worker, Duration jobTimeout, int maxJobs,
            Duration requestTimeout, List<String> fetchVariables) {
        JsonNode response = client.post().uri("/jobs/activation").body(Map.of(
                "type", type, "worker", worker, "timeout", jobTimeout.toMillis(),
                "maxJobsToActivate", maxJobs, "requestTimeout", requestTimeout.toMillis(),
                "fetchVariable", fetchVariables))
            .retrieve().body(JsonNode.class);
        List<JsonNode> jobs = new ArrayList<>();
        if (response != null && response.has("jobs")) response.get("jobs").forEach(jobs::add);
        return jobs;
    }

    /** Completes a job. A 404 means it was already completed (e.g. redelivery), which is fine. */
    public void completeJob(long jobKey, Map<String, Object> variables) {
        int status = post("/jobs/" + jobKey + "/completion", Map.of("variables", variables));
        if (status == 404) {
            log.info("Camunda job already completed or gone jobKey={}", jobKey);
        } else if (!ok(status)) {
            throw new IllegalStateException("Camunda rejected job completion jobKey=" + jobKey + " status=" + status);
        }
    }

    /**
     * Completed element instances of a process instance, as Camunda's secondary storage (Elasticsearch) has them.
     * Unordered: the caller sorts by {@code endDate}.
     */
    public List<JsonNode> completedElementInstances(long processInstanceKey) {
        JsonNode response = client.post().uri("/element-instances/search").body(Map.of(
                "filter", Map.of("processInstanceKey", String.valueOf(processInstanceKey), "state", "COMPLETED"),
                "page", Map.of("limit", 1000)))
            .retrieve().body(JsonNode.class);
        List<JsonNode> items = new ArrayList<>();
        if (response != null && response.has("items")) response.get("items").forEach(items::add);
        return items;
    }

    /** True once an element instance has been exported to secondary storage (search answers 404 before that). */
    public boolean elementInstanceVisible(long elementInstanceKey) {
        int status = client.get().uri("/element-instances/{key}", elementInstanceKey)
            .exchange((request, response) -> response.getStatusCode().value());
        if (status == 404) return false;
        if (!ok(status)) throw new IllegalStateException("Camunda element instance lookup failed key="
            + elementInstanceKey + " status=" + status);
        return true;
    }

    /** The deployed BPMN XML of a process definition. */
    public String processDefinitionXml(long processDefinitionKey) {
        return client.get().uri("/process-definitions/{key}/xml", processDefinitionKey)
            .accept(MediaType.TEXT_XML, MediaType.APPLICATION_XML).retrieve().body(String.class);
    }

    private int post(String uri, Object body) {
        return client.post().uri(uri).body(body)
            .exchange((request, response) -> response.getStatusCode().value());
    }

    private static boolean ok(int status) { return status >= 200 && status < 300; }
}
