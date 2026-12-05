package dk.dtu.applications;

import dk.dtu.applications.camunda.ApplicationReceivedSink;
import dk.dtu.applications.camunda.HiringStartSink;
import dk.dtu.applications.camunda.MessagePublishSink;
import dk.dtu.applications.camunda.OutgoingMessageSink;
import dk.dtu.applications.config.CamundaClientFactory;
import dk.dtu.applications.dcr.ConformanceSink;
import dk.dtu.applications.dcr.DcrClient;
import dk.dtu.applications.dcr.DistributionSink;
import dk.dtu.applications.dcr.ScaleUpProcessState;
import dk.dtu.applications.dcr.ScaleUpRequestedSink;
import dk.dtu.applications.model.Application;
import dk.dtu.applications.model.ApplicationReceived;
import dk.dtu.applications.model.OfferResponse;
import org.junit.jupiter.api.Test;
import java.time.Duration;
import static org.junit.jupiter.api.Assertions.*;

class ApplicationJobTest {
    @Test void jobGraphBuildsWithHiringStreams() throws Exception {
        var camunda = new CamundaClientFactory("http://localhost/v2", "", "", "", Duration.ofSeconds(1), Duration.ofSeconds(1));
        var dcr = new DcrClient("http://localhost", "", "", Duration.ofSeconds(1), Duration.ofSeconds(1));
        try (var execution = ApplicationJob.create("inbox", new ApplicationReceivedSink(camunda),
                new ScaleUpRequestedSink(dcr, new ScaleUpProcessState()), new DistributionSink(dcr),
                new HiringStartSink(camunda), new MessagePublishSink(camunda), new OutgoingMessageSink(camunda, "inbox"),
                new ConformanceSink(camunda))) {
            String plan = execution.getExecutionPlan();
            assertTrue(plan.contains("Publish application"));
            assertTrue(plan.contains("Quarantine spam application"));
            assertTrue(plan.contains("Deliver send task message"));
            assertTrue(plan.contains("Check hiring trace conformance"));
        }
    }

    @Test void messagesUseProcessCorrelationKeys() {
        var application = new Application();
        application.applicationId = "app-1";
        application.name = "Ada";
        application.position = "Full professor";
        var message = ApplicationJob.applicationMessage(new ApplicationReceived(application, 1));
        assertEquals("application_received", message.name);
        assertEquals("Full professor", message.correlationKey);
        assertEquals("app-1", message.messageId);
        assertEquals("Ada", message.variables.get("applicant"));

        var offer = ApplicationJob.offerMessage(new OfferResponse("h-1", "Ada", true));
        assertEquals("offer_response", offer.name);
        assertEquals("h-1", offer.correlationKey);
        assertEquals(0, offer.timeToLiveMillis);
        assertEquals(true, offer.variables.get("offer_accepted"));
    }
}
