package dk.dtu.applications.dcr;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.sun.net.httpserver.HttpServer;
import dk.dtu.applications.camunda.CamundaClient;
import dk.dtu.applications.config.CamundaClientFactory;
import dk.dtu.applications.model.ConformanceChecker;
import dk.dtu.applications.model.TraceSubmission;
import dk.dtu.applications.model.TraceSubmission.TraceEntry;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import static org.junit.jupiter.api.Assertions.*;

class ConformanceSinkTest {
    private static final ObjectMapper JSON = new ObjectMapper();
    private static final String BPMN = """
        <bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL" xmlns:zeebe="http://camunda.org/schema/zeebe/1.0">
          <bpmn:process id="p">
            <bpmn:intermediateThrowEvent id="approved">
              <bpmn:extensionElements><zeebe:properties>
                <zeebe:property name="dcr-activity" value="Approved request for hiring full professor" />
                <zeebe:property name="dcr-role" value="DTU Dean" />
              </zeebe:properties></bpmn:extensionElements>
            </bpmn:intermediateThrowEvent>
            <bpmn:intermediateThrowEvent id="no_budget">
              <bpmn:extensionElements><zeebe:properties>
                <zeebe:property name="dcr-activity" value="Couldn&#39;t find budget for position" />
                <zeebe:property name="dcr-role" value="DTU Head of Finance" />
              </zeebe:properties></bpmn:extensionElements>
            </bpmn:intermediateThrowEvent>
            <bpmn:userTask id="unmapped"><bpmn:extensionElements><zeebe:properties>
              <zeebe:property name="other" value="x" />
            </zeebe:properties></bpmn:extensionElements></bpmn:userTask>
          </bpmn:process>
        </bpmn:definitions>
        """;
    // Deliberately out of order; the sink sorts by endDate.
    private static final String ELEMENT_INSTANCES = """
        {"items":[
          {"elementInstanceKey":"30","elementId":"no_budget","state":"COMPLETED","endDate":"2026-01-01T10:00:00.000+0000"},
          {"elementInstanceKey":"20","elementId":"unmapped","state":"COMPLETED","endDate":"2026-01-01T09:30:00.000Z"},
          {"elementInstanceKey":"10","elementId":"approved","state":"COMPLETED","endDate":"2026-01-01T09:00:00.000Z"}]}
        """;
    private final List<String> paths = new ArrayList<>();
    private final List<JsonNode> bodies = new ArrayList<>();
    private int checkStatus = 200;
    private int notExportedLookups = 0;
    private HttpServer server;
    private String baseUrl;

    /** One fake server for both the Camunda REST API (/v2/...) and the conformance service (/check). */
    @BeforeEach void startServer() throws Exception {
        server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/", exchange -> {
            String path = exchange.getRequestURI().getPath();
            paths.add(path);
            bodies.add(JSON.readTree(exchange.getRequestBody()));
            int status = 204;
            String body = null;
            String type = "application/json";
            if (path.equals("/check")) {
                status = checkStatus;
                if (status == 200) body = """
                    {"modelName":"rules.xml","logName":"hiring-h-1.xes","conforming":1,"partiallyViolating":0,
                     "violating":0,"totalStructuralViolations":0,"totalTimeViolations":0,"details":"Trace hiring-h-1: Conforming"}
                    """;
            } else if (path.equals("/v2/element-instances/99")) {
                if (notExportedLookups > 0) { notExportedLookups--; status = 404; }
                else { status = 200; body = "{\"elementInstanceKey\":\"99\"}"; }
            } else if (path.equals("/v2/element-instances/search")) {
                status = 200;
                body = ELEMENT_INSTANCES;
            } else if (path.equals("/v2/process-definitions/7/xml")) {
                status = 200;
                body = BPMN;
                type = "text/xml";
            }
            if (body == null) {
                exchange.sendResponseHeaders(status, -1);
            } else {
                byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
                exchange.getResponseHeaders().add("Content-Type", type);
                exchange.sendResponseHeaders(status, bytes.length);
                exchange.getResponseBody().write(bytes);
            }
            exchange.close();
        });
        server.start();
        baseUrl = "http://127.0.0.1:" + server.getAddress().getPort();
    }

    @AfterEach void stopServer() { server.stop(0); }

    private ConformanceSink.Writer writer(Path model) {
        var camunda = new CamundaClient(new CamundaClientFactory(baseUrl + "/v2", "demo", "demo", "",
            Duration.ofSeconds(5), Duration.ofSeconds(5)).create());
        return new ConformanceSink.Writer(camunda, new ConformanceChecker(baseUrl, Duration.ofSeconds(5)), model,
            Duration.ofMillis(300), Duration.ofMillis(10));
    }

    private static TraceSubmission submission() {
        var submission = new TraceSubmission();
        submission.jobKey = 5;
        submission.processInstanceKey = 42;
        submission.processDefinitionKey = 7;
        submission.elementInstanceKey = 99;
        submission.hiringId = "h-1";
        return submission;
    }

    private static List<TraceEntry> events() {
        return List.of(new TraceEntry("Approved request for hiring full professor", "DTU Dean", "2026-01-01T09:00:00Z"),
            new TraceEntry("Couldn't find budget for position", "DTU Head of Finance", null));
    }

    @Test void readsTraceFromCamundaChecksItThenCompletesJob(@TempDir Path dir) throws Exception {
        Path model = dir.resolve("rules.xml");
        Files.writeString(model, "<dcr:definitions><dcr:dcrGraph id=\"g\"/></dcr:definitions>");
        notExportedLookups = 2;
        writer(model).write(submission(), null);

        assertEquals(List.of("/v2/element-instances/99", "/v2/element-instances/99", "/v2/element-instances/99",
            "/v2/process-definitions/7/xml", "/v2/element-instances/search", "/check", "/v2/jobs/5/completion"), paths);
        JsonNode search = bodies.get(4).get("filter");
        assertEquals("42", search.get("processInstanceKey").asText());
        assertEquals("COMPLETED", search.get("state").asText());

        JsonNode check = bodies.get(5);
        assertEquals("rules.xml", check.get("modelName").asText());
        assertEquals("hiring-h-1.xes", check.get("logName").asText());
        String xes = check.get("logXml").asText();
        assertTrue(xes.indexOf("Approved request") < xes.indexOf("Couldn&apos;t find budget for position"), xes);
        assertTrue(xes.contains("value=\"2026-01-01T10:00:00Z\""), "colon-less offsets are read: " + xes);
        assertEquals(2, xes.split("<event>", -1).length - 1, "unmapped elements are skipped");

        JsonNode result = bodies.get(6).get("variables").get("conformance_result");
        assertTrue(result.get("conformant").asBoolean());
        assertEquals(1, result.get("conforming").asInt());
        assertEquals("Trace hiring-h-1: Conforming", result.get("details").asText());
    }

    @Test void leavesJobUncompletedWhenHistoryIsNotExported(@TempDir Path dir) throws Exception {
        Path model = dir.resolve("rules.xml");
        Files.writeString(model, "<dcr:definitions/>");
        notExportedLookups = Integer.MAX_VALUE;
        writer(model).write(submission(), null);
        assertTrue(paths.stream().allMatch("/v2/element-instances/99"::equals), paths.toString());
    }

    @Test void leavesJobUncompletedWhenCheckFails(@TempDir Path dir) throws Exception {
        writer(dir.resolve("missing.xml")).write(submission(), null);
        assertFalse(paths.contains("/check"));
        assertFalse(paths.contains("/v2/jobs/5/completion"));

        paths.clear();
        Path model = dir.resolve("rules.xml");
        Files.writeString(model, "<dcr:definitions/>");
        checkStatus = 400;
        writer(model).write(submission(), null);
        assertTrue(paths.contains("/check"));
        assertFalse(paths.contains("/v2/jobs/5/completion"));
    }

    @Test void xesHasOneTraceWithEscapedEventsInOrder() {
        String xes = XesLog.of("hiring-<1>", events());
        assertTrue(xes.contains("<string key=\"concept:name\" value=\"hiring-&lt;1&gt;\"/>"));
        assertTrue(xes.indexOf("Approved request") < xes.indexOf("Couldn&apos;t find budget"));
        assertTrue(xes.contains("<string key=\"role\" value=\"DTU Dean\"/><date key=\"time:timestamp\" value=\"2026-01-01T09:00:00Z\"/>"));
        assertEquals(1, xes.split("<date ", -1).length - 1, "events without a timestamp have no date");
        assertTrue(XesLog.of("empty", List.of()).contains("<trace>"));
    }

    @Test void normalizesTimestamps() {
        assertEquals("2026-01-01T08:00:00Z", XesLog.timestamp("2026-01-01T09:00:00+01:00"));
        assertEquals("2026-01-01T08:00:00Z", XesLog.timestamp("2026-01-01T09:00:00.000+0100"));
        assertEquals("2026-01-01T08:00:00.123Z", XesLog.timestamp("2026-01-01T09:00:00.123+01:00[Europe/Copenhagen]"));
        assertEquals("2026-01-01T08:00:00Z", XesLog.timestamp("2026-01-01T09:00:00@Europe/Copenhagen"));
        assertEquals("2026-01-01T09:00:00Z", XesLog.timestamp("2026-01-01T09:00:00"));
        assertNull(XesLog.timestamp("yesterday"));
        assertNull(XesLog.timestamp(null));
    }
}
