package dk.dtu.applications.flink;

import dk.dtu.applications.model.Distribution;
import java.util.List;
import dk.dtu.applications.model.Application;
import dk.dtu.applications.model.EventType;
import dk.dtu.applications.model.IntakeEvent;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

class ApplicationInboxTest {
    @Test void pendingApplicationsAreRemovedAfterDistributionAndNotRestoredByReplay() {
        var inbox = new ApplicationInbox();
        var first = new Application();
        first.applicationId = "first";
        var second = new Application();
        second.applicationId = "second";
        inbox.recordPending(first);
        inbox.recordPending(second);
        inbox.recordPending(first);
        assertEquals(List.of(first, second), inbox.pendingApplications());
        var distribution = new Distribution();
        var assignment = new Distribution.Assignment();
        assignment.applicationId = "first";
        distribution.assignments = new Distribution.Assignment[]{assignment};
        inbox.markDistributed(distribution);
        inbox.recordPending(first);
        assertEquals(List.of(second), inbox.pendingApplications());
    }

    @Test void queueSignalsAvailabilityAndRearmsAfterDraining() {
        var inbox = new ApplicationInbox();
        var applicationsAvailable = inbox.available(EventType.APPLICATION);
        var application = new Application();
        inbox.offer(new IntakeEvent<>(EventType.APPLICATION, application));
        assertTrue(applicationsAvailable.isDone());
        assertSame(application, inbox.poll(EventType.APPLICATION, Application.class));
        var waitingAgain = inbox.available(EventType.APPLICATION);
        assertFalse(waitingAgain.isDone());
        inbox.offer(new IntakeEvent<>(EventType.APPLICATION, new Application()));
        assertTrue(waitingAgain.isDone());
    }

    @Test void mismatchedPayloadsAreRejectedBeforeQueueing() {
        assertThrows(IllegalArgumentException.class,
            () -> new IntakeEvent<>(EventType.APPLICATION, "invalid payload"));
        var inbox = new ApplicationInbox();
        assertThrows(IllegalArgumentException.class,
            () -> inbox.poll(EventType.APPLICATION, String.class));
    }
}
