package dk.dtu.applications.api;

import com.sun.net.httpserver.HttpServer;
import dk.dtu.applications.config.ActivityConfig;
import dk.dtu.applications.config.CamundaClientFactory;
import dk.dtu.applications.dcr.DcrClient;
import dk.dtu.applications.flink.ApplicationInbox;
import dk.dtu.applications.flink.SpamQuarantineStore;
import org.junit.jupiter.api.Test;
import java.net.InetSocketAddress;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;
import static org.junit.jupiter.api.Assertions.*;

class ActivityTriggerAndDocsTest {

    @Test void activityConfigProvidesSafeDefaults() {
        Map<String, String> cfg = ActivityConfig.snapshot();
        assertEquals("2016808", cfg.get("dcrGraphId"));
        assertEquals("A1", cfg.get("dcrPendingViewedEventId"));
        assertEquals("A12", cfg.get("dcrDistributionEventId"));
        assertEquals("hiring-full-professor", cfg.get("camundaHiringProcessId"));
        assertEquals("application_received", cfg.get("camundaApplicationMessage"));
        assertEquals("offer_response", cfg.get("camundaOfferMessage"));
    }

    @Test void genericTriggerRoutesDcrAndCamundaCalls() throws Exception {
        AtomicReference<String> hitPath = new AtomicReference<>();
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/", ex -> {
            String path = ex.getRequestURI().getPath();
            hitPath.set(path);
            ex.sendResponseHeaders(path.contains("sim-fail") ? 401 : 200, -1);
            ex.close();
        });
        server.start();
        try {
            String base = "http://127.0.0.1:" + server.getAddress().getPort();
            var dcr = new DcrClient(base, "u", "p", Duration.ofSeconds(2), Duration.ofSeconds(2));
            var camunda = new CamundaClientFactory(base, "", "", "", Duration.ofSeconds(2), Duration.ofSeconds(2));
            var ctrl = new ActivityTriggerController(dcr, camunda);

            // DCR trigger using default config eventId (A12)
            var dcrRes = ctrl.trigger(new ActivityTriggerController.TriggerRequest("dcr", null, "sim-7", null, null, null));
            assertEquals(200, dcrRes.getStatusCode().value());
            assertEquals("/sims/sim-7/events/A12", hitPath.get());

            // Upstream DCR failure returns clean 502 Bad Gateway
            var dcrFail = ctrl.trigger(new ActivityTriggerController.TriggerRequest("dcr", null, "sim-fail", "A1", null, null));
            assertEquals(502, dcrFail.getStatusCode().value());

            // Camunda start trigger using explicit targetId
            var camRes = ctrl.trigger(new ActivityTriggerController.TriggerRequest("camunda", "start", null, "hiring-full-professor", null, Map.of("hiring_id", "h-9")));
            assertEquals(200, camRes.getStatusCode().value());
            assertEquals("/process-instances", hitPath.get());

            // Camunda message trigger using default config message name
            var msgRes = ctrl.trigger(new ActivityTriggerController.TriggerRequest("camunda", "message", null, null, "Full professor", Map.of()));
            assertEquals(200, msgRes.getStatusCode().value());
            assertEquals("/messages/publication", hitPath.get());

            // Invalid engine rejected cleanly
            var badRes = ctrl.trigger(new ActivityTriggerController.TriggerRequest("unknown", null, null, null, null, null));
            assertEquals(400, badRes.getStatusCode().value());
        } finally {
            server.stop(0);
        }
    }

    @Test void documentCompletenessCheckerFlagsMissingAndAcceptsComplete() {
        var checker = new DocumentCompletenessChecker();

        var incomplete = checker.check("Full professor", List.of("Ada_CV.pdf", "Cover Letter.pdf"));
        assertFalse(incomplete.complete());
        assertEquals(List.of("publication list", "teaching portfolio"), incomplete.missingDocuments());

        var complete = checker.check("Full professor", List.of("CV.pdf", "Cover Letter.pdf", "Publication List.pdf", "Teaching Portfolio.pdf"));
        assertTrue(complete.complete());
        assertTrue(complete.missingDocuments().isEmpty());

        var phdComplete = checker.check("PhD student", List.of("CV.pdf", "Cover Letter.pdf", "Transcripts.pdf"));
        assertTrue(phdComplete.complete());

        // Missing/blank position returns clean 400 from controller
        var appCtrl = new ApplicationController(new ApplicationInbox(), new SpamQuarantineStore(), checker);
        assertEquals(400, appCtrl.checkDocuments(new ApplicationController.DocumentCheckRequest("", List.of())).getStatusCode().value());
        assertEquals(400, appCtrl.checkDocuments(null).getStatusCode().value());
    }
}
