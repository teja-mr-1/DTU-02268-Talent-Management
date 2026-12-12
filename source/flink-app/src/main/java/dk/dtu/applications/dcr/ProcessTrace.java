package dk.dtu.applications.dcr;

import com.fasterxml.jackson.databind.JsonNode;
import dk.dtu.applications.model.TraceSubmission.TraceEntry;
import java.io.StringReader;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import javax.xml.XMLConstants;
import javax.xml.parsers.DocumentBuilderFactory;
import org.w3c.dom.Element;
import org.xml.sax.InputSource;

/**
 * Builds a hiring DCR trace from Camunda's history of a process instance. A BPMN element counts as a DCR
 * activity when its zeebe extension properties name one:
 * {@code <zeebe:property name="dcr-activity" .../>} and {@code <zeebe:property name="dcr-role" .../>}.
 */
public final class ProcessTrace {
    static final String ZEEBE_NS = "http://camunda.org/schema/zeebe/1.0";
    static final String ACTIVITY = "dcr-activity";
    static final String ROLE = "dcr-role";

    private ProcessTrace() {}

    /** Maps BPMN element id to its DCR activity and role (timestamp left null). */
    public static Map<String, TraceEntry> activities(String bpmnXml) {
        try {
            var factory = DocumentBuilderFactory.newInstance();
            factory.setNamespaceAware(true);
            factory.setFeature("http://apache.org/xml/features/disallow-doctype-decl", true);
            factory.setAttribute(XMLConstants.ACCESS_EXTERNAL_DTD, "");
            factory.setAttribute(XMLConstants.ACCESS_EXTERNAL_SCHEMA, "");
            var document = factory.newDocumentBuilder().parse(new InputSource(new StringReader(bpmnXml)));
            Map<String, TraceEntry> activities = new HashMap<>();
            var propertyLists = document.getElementsByTagNameNS(ZEEBE_NS, "properties");
            for (int i = 0; i < propertyLists.getLength(); i++) {
                var properties = (Element) propertyLists.item(i);
                // <zeebe:properties> sits in <bpmn:extensionElements>, whose parent is the flow element.
                var element = (Element) properties.getParentNode().getParentNode();
                String activity = null;
                String role = null;
                var entries = properties.getElementsByTagNameNS(ZEEBE_NS, "property");
                for (int j = 0; j < entries.getLength(); j++) {
                    var entry = (Element) entries.item(j);
                    if (ACTIVITY.equals(entry.getAttribute("name"))) activity = entry.getAttribute("value");
                    if (ROLE.equals(entry.getAttribute("name"))) role = entry.getAttribute("value");
                }
                if (activity != null && !activity.isBlank()) {
                    activities.put(element.getAttribute("id"), new TraceEntry(activity, role, null));
                }
            }
            return activities;
        } catch (Exception failure) {
            throw new IllegalStateException("Could not read DCR activities from BPMN", failure);
        }
    }

    /**
     * Turns completed element instances (Camunda {@code /element-instances/search} items) into trace events,
     * ordered by completion time. Elements without a DCR activity are skipped.
     */
    public static List<TraceEntry> events(List<JsonNode> elementInstances, Map<String, TraceEntry> activities) {
        record Done(Instant end, long key, TraceEntry entry) {}
        List<Done> done = new ArrayList<>();
        for (JsonNode instance : elementInstances) {
            TraceEntry activity = activities.get(instance.path("elementId").asText());
            if (activity == null || !"COMPLETED".equals(instance.path("state").asText())) continue;
            String end = XesLog.timestamp(instance.path("endDate").asText(null));
            if (end == null) continue;
            done.add(new Done(Instant.parse(end), instance.path("elementInstanceKey").asLong(),
                new TraceEntry(activity.activity, activity.role, end)));
        }
        // Keys grow with creation order, so they break ties between elements completed in the same millisecond.
        done.sort(Comparator.comparing(Done::end).thenComparingLong(Done::key));
        List<TraceEntry> events = new ArrayList<>();
        done.forEach(d -> events.add(d.entry()));
        return events;
    }
}
