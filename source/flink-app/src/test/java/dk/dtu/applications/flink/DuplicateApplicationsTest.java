package dk.dtu.applications.flink;

import dk.dtu.applications.model.Application;
import dk.dtu.applications.model.QuarantinedApplication;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.junit.jupiter.api.Test;
import java.util.List;
import static org.junit.jupiter.api.Assertions.*;

class DuplicateApplicationsTest {

    private static Application app(String id, String name, String position) {
        Application a = new Application();
        a.applicationId = id;
        a.name = name;
        a.position = position;
        a.receivedAt = System.currentTimeMillis();
        return a;
    }

    @Test void normalizesNameCaseAndWhitespaceInKey() {
        Tuple2<String, String> k1 = DuplicateApplications.extractNameAndPositionKey(app("1", "Ada Lovelace", "Full professor"));
        Tuple2<String, String> k2 = DuplicateApplications.extractNameAndPositionKey(app("2", "  ada   lovelace ", "  Full   professor "));
        assertEquals(k1, k2);
    }

    @Test void quarantinesThirdAndLaterSubmissionsAndNeverForwardsThem() throws Exception {
        var env = StreamExecutionEnvironment.createLocalEnvironment(1);
        var inboxId = FlinkRegistry.register(new ApplicationInbox());
        var quarantine = new SpamQuarantineStore();
        FlinkRegistry.registerQuarantine(inboxId, quarantine);

        try {
            var input = env.fromData(
                app("a-1", "Ada Lovelace", "Full professor"),
                app("a-2", "ada lovelace", "Full professor"),     // 2nd: possible duplicate, still allowed once
                app("a-3", " ADA LOVELACE ", "Full professor"),   // 3rd: SPAM -> quarantined, never forwarded
                app("a-4", "Ada Lovelace", "Full professor"),     // 4th: SPAM -> quarantined, never forwarded
                app("b-1", "Ada Lovelace", "PhD student")         // Different position: allowed independently
            );

            var processed = input
                .keyBy(DuplicateApplications::extractNameAndPositionKey)
                .process(new DuplicateApplications());

            processed.getSideOutput(DuplicateApplications.QUARANTINED_SPAM)
                .sinkTo(SpamQuarantineStore.sink(inboxId));

            List<Application> forwarded = processed.executeAndCollect(10);
            List<String> forwardedIds = forwarded.stream().map(a -> a.applicationId).toList();
            assertEquals(3, forwardedIds.size());
            assertTrue(forwardedIds.containsAll(List.of("a-1", "a-2", "b-1")));
            assertFalse(forwardedIds.contains("a-3"));
            assertFalse(forwardedIds.contains("a-4"));

            List<QuarantinedApplication> quarantined = quarantine.list();
            assertEquals(2, quarantined.size());
            assertEquals(List.of("a-3", "a-4"), quarantined.stream().map(QuarantinedApplication::applicationId).toList());
            assertEquals(3L, quarantined.get(0).submissions());
            assertEquals(4L, quarantined.get(1).submissions());
        } finally {
            FlinkRegistry.remove(inboxId);
        }
    }
}
