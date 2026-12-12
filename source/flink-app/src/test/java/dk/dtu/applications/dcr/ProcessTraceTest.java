package dk.dtu.applications.dcr;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import dk.dtu.applications.model.TraceSubmission.TraceEntry;
import org.junit.jupiter.api.Test;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.StreamSupport;
import javax.xml.parsers.DocumentBuilderFactory;
import org.w3c.dom.Element;
import static org.junit.jupiter.api.Assertions.*;

class ProcessTraceTest {
    private static final Path BPMN = Path.of("../../models/bpmn/P03_ASIS_Hiring_FullProfessor_G8.bpmn");
    private static final Path DCR = Path.of(ConformanceSink.DEFAULT_MODEL);

    /** Every dcr-activity/dcr-role pair in the hiring BPMN must name an event of the DCR compliance model. */
    @Test void hiringBpmnActivitiesExistInDcrModel() throws Exception {
        Map<String, TraceEntry> activities = ProcessTrace.activities(Files.readString(BPMN));
        assertTrue(activities.size() >= 16, "expected the hiring model's DCR activities, got " + activities.keySet());
        assertEquals("DTU Dean", activities.get("Event_dcr_request_approved").role);
        assertEquals("Couldn't find budget for position", activities.get("Event_dcr_budget_not_found").activity);

        var factory = DocumentBuilderFactory.newInstance();
        var events = factory.newDocumentBuilder().parse(DCR.toFile()).getElementsByTagName("dcr:event");
        Set<String> dcrEvents = new HashSet<>();
        for (int i = 0; i < events.getLength(); i++) {
            var event = (Element) events.item(i);
            dcrEvents.add(event.getAttribute("description") + " / " + event.getAttribute("role"));
        }
        activities.forEach((element, entry) -> assertTrue(dcrEvents.contains(entry.activity + " / " + entry.role),
            element + " maps to '" + entry.activity + " / " + entry.role + "', which is not in " + DCR));
    }

    @Test void eventsKeepCompletedMappedElementsInCompletionOrder() throws Exception {
        JsonNode instances = new ObjectMapper().readTree("""
            [{"elementInstanceKey":"3","elementId":"b","state":"COMPLETED","endDate":"2026-01-01T09:00:00Z"},
             {"elementInstanceKey":"2","elementId":"a","state":"COMPLETED","endDate":"2026-01-01T09:00:00Z"},
             {"elementInstanceKey":"1","elementId":"a","state":"COMPLETED","endDate":"2026-01-01T08:00:00Z"},
             {"elementInstanceKey":"4","elementId":"a","state":"ACTIVE"},
             {"elementInstanceKey":"5","elementId":"gateway","state":"COMPLETED","endDate":"2026-01-01T07:00:00Z"}]
            """);
        List<TraceEntry> events = ProcessTrace.events(StreamSupport.stream(instances.spliterator(), false).toList(),
            Map.of("a", new TraceEntry("A", "R", null), "b", new TraceEntry("B", "R", null)));
        assertEquals(List.of("A", "A", "B"), events.stream().map(e -> e.activity).toList());
        assertEquals("2026-01-01T08:00:00Z", events.get(0).timestamp);
    }
}
