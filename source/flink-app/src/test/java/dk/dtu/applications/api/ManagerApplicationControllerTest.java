package dk.dtu.applications.api;

import dk.dtu.applications.dcr.DistributionSink;
import dk.dtu.applications.flink.FlinkRegistry;
import dk.dtu.applications.model.EventType;
import dk.dtu.applications.model.Distribution;
import dk.dtu.applications.model.Application;
import com.sun.net.httpserver.HttpServer;
import dk.dtu.applications.dcr.DcrClient;
import dk.dtu.applications.dcr.ScaleUpProcessState;
import dk.dtu.applications.flink.ApplicationInbox;
import java.net.InetSocketAddress;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.springframework.web.server.ResponseStatusException;
import static org.junit.jupiter.api.Assertions.*;

class ManagerApplicationControllerTest {
    @Test void managerActionsExecuteCorrespondingEventsAndReportFailures() throws Exception {
        var calls = new ArrayList<String>();
        var server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/", exchange -> {
            calls.add(exchange.getRequestMethod() + " " + exchange.getRequestURI().getPath());
            exchange.sendResponseHeaders(calls.size() == 2 ? 503 : 204, -1);
            exchange.close();
        });
        server.start();
        var state = new ScaleUpProcessState();
        try {
            var client = new DcrClient("http://127.0.0.1:" + server.getAddress().getPort(),
                "user", "pass", Duration.ofSeconds(2), Duration.ofSeconds(2));
            var inbox = new ApplicationInbox();
            var application = new Application();
            application.applicationId = "intake-1";
            application.name = "Ada";
            application.position = "Full professor";
            inbox.recordPending(application);
            var controller = new ManagerApplicationController(client, state, inbox);
            assertEquals(List.of(application), controller.getPendingApplications());
            assertTrue(calls.isEmpty());
            state.setSimulationId("2109385");
            assertEquals(List.of(application), controller.getPendingApplications());
            assertEquals(502, assertThrows(ResponseStatusException.class,
                controller::getPendingApplications).getStatusCode().value());
            assertEquals(List.of("POST /sims/2109385/events/A1", "POST /sims/2109385/events/A1"), calls);
            var assignment = new Distribution.Assignment();
            assignment.applicationId = application.applicationId;
            assignment.reviewer = "Anna Nielsen";
            assertEquals(202, controller.distributeApplications(
                new ManagerApplicationController.DistributionRequest(List.of(assignment))).getStatusCode().value());
            assertEquals(List.of(application), controller.listPendingApplications());
            var distribution = inbox.poll(EventType.DISTRIBUTION,
                Distribution.class);
            String inboxId = FlinkRegistry.register(inbox);
            try (var writer = new DistributionSink(client).forInbox(inboxId).createWriter(null)) {
                writer.write(distribution, null);
                assertTrue(controller.listPendingApplications().isEmpty());
                assertEquals(409, assertThrows(ResponseStatusException.class,
                    () -> controller.distributeApplications(new ManagerApplicationController.DistributionRequest(List.of(assignment))))
                    .getStatusCode().value());
            } finally {
                FlinkRegistry.remove(inboxId);
            }
            assertEquals("POST /sims/2109385/events/A12", calls.get(2));
        } finally {
            server.stop(0);
        }
    }
}
