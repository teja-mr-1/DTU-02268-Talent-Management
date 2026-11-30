package dk.dtu.applications.camunda;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.sun.net.httpserver.HttpServer;
import dk.dtu.applications.config.CamundaClientFactory;
import dk.dtu.applications.model.OutgoingMessage;
import dk.dtu.applications.model.TraceSubmission;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import static org.junit.jupiter.api.Assertions.*;

class CamundaMessagingTest {
    private static final ObjectMapper JSON = new ObjectMapper();
    private final List<String> paths = new ArrayList<>();
    private final List<JsonNode> bodies = new ArrayList<>();
    private final Map<String, Integer> statusByPath = new HashMap<>();
    private String activationResponse = "{\"jobs\":[]}";
    private HttpServer server;
    private CamundaClient client;

    @BeforeEach void startServer() throws Exception {
        server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/v2/", exchange -> {
            String path = exchange.getRequestURI().getPath().substring("/v2".length());
            paths.add(path);
            bodies.add(JSON.readTree(exchange.getRequestBody()));
            if (path.equals("/jobs/activation")) {
                byte[] body = activationResponse.getBytes(StandardCharsets.UTF_8);
                exchange.getResponseHeaders().add("Content-Type", "application/json");
                exchange.sendResponseHeaders(200, body.length);
                exchange.getResponseBody().write(body);
            } else {
                exchange.sendResponseHeaders(statusByPath.getOrDefault(path, 204), -1);
            }
            exchange.close();
        });
        server.start();
        client = new CamundaClient(new CamundaClientFactory("http://127.0.0.1:" + server.getAddress().getPort() + "/v2",
            "demo", "demo", "", Duration.ofSeconds(5), Duration.ofSeconds(5)).create());
    }

    @AfterEach void stopServer() { server.stop(0); }

    @Test void publishesMessagesAndToleratesDuplicates() {
        client.publishMessage("application_received", "Full professor", "app-1", Duration.ofMinutes(1),
            Map.of("applicant", "Ada"));
        JsonNode body = bodies.get(0);
        assertEquals("/messages/publication", paths.get(0));
        assertEquals("application_received", body.get("name").asText());
        assertEquals("Full professor", body.get("correlationKey").asText());
        assertEquals("app-1", body.get("messageId").asText());
        assertEquals(60_000, body.get("timeToLive").asLong());
        assertEquals("Ada", body.get("variables").get("applicant").asText());

        statusByPath.put("/messages/publication", 409);
        assertDoesNotThrow(() -> client.publishMessage("application_received", "Full professor", "app-1",
            Duration.ofMinutes(1), Map.of()));
        statusByPath.put("/messages/publication", 400);
        assertThrows(IllegalStateException.class, () -> client.publishMessage("x", "", null, Duration.ZERO, Map.of()));
    }

    @Test void activatedJobsBecomeOutgoingMessages() {
        activationResponse = """
            {"jobs":[{"jobKey":"2251799813685249","processInstanceKey":"42","type":"send-message",
              "customHeaders":{"channel":"process","message":"assessment_requested"},
              "variables":{"hiring_id":"h-1","correlation_key":"h-1","payload":{"selected_applicants":["Ada"]}}}]}""";
        List<JsonNode> jobs = client.activateJobs("send-message", "test", Duration.ofMinutes(5), 10,
            Duration.ofSeconds(1), List.of("payload"));
        assertEquals("send-message", bodies.get(0).get("type").asText());
        OutgoingMessage message = JobPoller.toMessage(jobs.get(0));
        assertEquals(2251799813685249L, message.jobKey);
        assertEquals("process", message.channel);
        assertEquals("assessment_requested", message.message);
        assertEquals("h-1", message.correlationKey);
        assertEquals(List.of("Ada"), message.payload.get("selected_applicants"));
        assertNull(message.recipient);
    }

    @Test void conformanceJobsBecomeTraceSubmissions() {
        activationResponse = """
            {"jobs":[{"jobKey":"11","processInstanceKey":"42","type":"check-conformance","customHeaders":{},
              "variables":{"hiring_id":"h-1","dcr_trace":[
                {"activity":"Approved request for hiring full professor","role":"DTU Dean","timestamp":"2026-01-01T09:00:00Z"},
                {"activity":"Confirmed budget availability","role":"DTU Head of Finance","timestamp":"2026-01-01T10:00:00Z"}]}}]}""";
        List<JsonNode> jobs = client.activateJobs("check-conformance", "test", Duration.ofMinutes(5), 10,
            Duration.ofSeconds(1), List.of("hiring_id", "dcr_trace"));
        TraceSubmission submission = JobPoller.toTraceSubmission(jobs.get(0));
        assertEquals(11L, submission.jobKey);
        assertEquals(42L, submission.processInstanceKey);
        assertEquals("h-1", submission.hiringId);
        assertEquals(2, submission.events.size());
        assertEquals("DTU Dean", submission.events.get(0).role);
        assertEquals("Confirmed budget availability", submission.events.get(1).activity);
        assertEquals("2026-01-01T10:00:00Z", submission.events.get(1).timestamp);
    }

    @Test void sinkDeliversToCandidateMailboxThenCompletesJob() throws Exception {
        var mailbox = new CandidateMailbox();
        var writer = new OutgoingMessageSink.Writer(client, mailbox);
        var message = new OutgoingMessage();
        message.jobKey = 7;
        message.channel = "candidate";
        message.kind = "offer";
        message.recipient = "Ada";
        message.hiringId = "h-1";
        message.subject = "Offer";
        writer.write(message, null);
        writer.write(message, null); // redelivered job: stored once, completion 404 tolerated
        statusByPath.put("/jobs/7/completion", 404);
        writer.write(message, null);

        assertEquals(1, mailbox.messagesFor("ada").size());
        assertEquals("h-1", mailbox.messagesFor("Ada").get(0).hiringId());
        assertEquals(List.of("/jobs/7/completion", "/jobs/7/completion", "/jobs/7/completion"), paths);
    }

    @Test void sinkPublishesProcessMessagesThenCompletesJob() throws Exception {
        var writer = new OutgoingMessageSink.Writer(client, new CandidateMailbox());
        var message = new OutgoingMessage();
        message.jobKey = 9;
        message.channel = "process";
        message.message = "committee_feedback";
        message.correlationKey = "h-1";
        message.payload = Map.of("external_committee_feedback", "Strong");
        writer.write(message, null);

        assertEquals(List.of("/messages/publication", "/jobs/9/completion"), paths);
        assertEquals("committee_feedback", bodies.get(0).get("name").asText());
        assertEquals("job-9", bodies.get(0).get("messageId").asText());
        assertEquals("Strong", bodies.get(0).get("variables").get("external_committee_feedback").asText());

        message.channel = "unknown";
        writer.write(message, null);
        assertEquals(2, paths.size());
    }
}
