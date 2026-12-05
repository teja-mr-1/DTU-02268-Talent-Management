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
    private final List<String> paths = new ArrayList<>();
    private final List<JsonNode> bodies = new ArrayList<>();
    private int checkStatus = 200;
    private HttpServer server;
    private String baseUrl;

    /** One fake server for both the Camunda REST API (/v2/...) and the conformance service (/check). */
    @BeforeEach void startServer() throws Exception {
        server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/", exchange -> {
            paths.add(exchange.getRequestURI().getPath());
            bodies.add(JSON.readTree(exchange.getRequestBody()));
            if (exchange.getRequestURI().getPath().equals("/check")) {
                byte[] body = """
                    {"modelName":"rules.xml","logName":"hiring-h-1.xes","conforming":1,"partiallyViolating":0,
                     "violating":0,"totalStructuralViolations":0,"totalTimeViolations":0,"details":"Trace hiring-h-1: Conforming"}
                    """.getBytes(StandardCharsets.UTF_8);
                exchange.getResponseHeaders().add("Content-Type", "application/json");
                exchange.sendResponseHeaders(checkStatus, checkStatus == 200 ? body.length : -1);
                if (checkStatus == 200) exchange.getResponseBody().write(body);
            } else {
                exchange.sendResponseHeaders(204, -1);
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
        return new ConformanceSink.Writer(camunda, new ConformanceChecker(baseUrl, Duration.ofSeconds(5)), model);
    }

    private static TraceSubmission submission() {
        var submission = new TraceSubmission();
        submission.jobKey = 5;
        submission.hiringId = "h-1";
        submission.events.add(new TraceEntry("Approved request for hiring full professor", "DTU Dean", "2026-01-01T09:00:00Z"));
        submission.events.add(new TraceEntry("Couldn't find budget for position", "DTU Head of Finance", null));
        return submission;
    }

    @Test void checksTraceThenCompletesJobWithResult(@TempDir Path dir) throws Exception {
        Path model = dir.resolve("rules.xml");
        Files.writeString(model, "<dcr:definitions><dcr:dcrGraph id=\"g\"/></dcr:definitions>");
        writer(model).write(submission(), null);

        assertEquals(List.of("/check", "/v2/jobs/5/completion"), paths);
        JsonNode check = bodies.get(0);
        assertEquals("rules.xml", check.get("modelName").asText());
        assertEquals("hiring-h-1.xes", check.get("logName").asText());
        assertTrue(check.get("logXml").asText().contains("value=\"Couldn&apos;t find budget for position\""));
        JsonNode result = bodies.get(1).get("variables").get("conformance_result");
        assertTrue(result.get("conformant").asBoolean());
        assertEquals(1, result.get("conforming").asInt());
        assertEquals("Trace hiring-h-1: Conforming", result.get("details").asText());
    }

    @Test void leavesJobUncompletedWhenCheckFails(@TempDir Path dir) throws Exception {
        writer(dir.resolve("missing.xml")).write(submission(), null);
        assertTrue(paths.isEmpty());

        Path model = dir.resolve("rules.xml");
        Files.writeString(model, "<dcr:definitions/>");
        checkStatus = 400;
        writer(model).write(submission(), null);
        assertEquals(List.of("/check"), paths);
    }

    @Test void xesHasOneTraceWithEscapedEventsInOrder() {
        String xes = XesLog.of("hiring-<1>", submission().events);
        assertTrue(xes.contains("<string key=\"concept:name\" value=\"hiring-&lt;1&gt;\"/>"));
        assertTrue(xes.indexOf("Approved request") < xes.indexOf("Couldn&apos;t find budget"));
        assertTrue(xes.contains("<string key=\"role\" value=\"DTU Dean\"/><date key=\"time:timestamp\" value=\"2026-01-01T09:00:00Z\"/>"));
        assertEquals(1, xes.split("<date ", -1).length - 1, "events without a timestamp have no date");
        assertTrue(XesLog.of("empty", List.of()).contains("<trace>"));
    }

    @Test void normalizesFeelTimestamps() {
        assertEquals("2026-01-01T08:00:00Z", XesLog.timestamp("2026-01-01T09:00:00+01:00"));
        assertEquals("2026-01-01T08:00:00.123Z", XesLog.timestamp("2026-01-01T09:00:00.123+01:00[Europe/Copenhagen]"));
        assertEquals("2026-01-01T08:00:00Z", XesLog.timestamp("2026-01-01T09:00:00@Europe/Copenhagen"));
        assertEquals("2026-01-01T09:00:00Z", XesLog.timestamp("2026-01-01T09:00:00"));
        assertNull(XesLog.timestamp("yesterday"));
        assertNull(XesLog.timestamp(null));
    }
}
