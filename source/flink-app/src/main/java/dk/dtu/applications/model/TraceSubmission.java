package dk.dtu.applications.model;

import java.util.ArrayList;

/**
 * A hiring process instance asking for a conformance check (one activated "check-conformance" job).
 * {@code events} is filled by the conformance sink from Camunda's element-instance history: completed
 * BPMN elements carrying {@code dcr-activity}/{@code dcr-role} extension properties.
 */
public class TraceSubmission {
    public long jobKey;
    public long processInstanceKey;
    public long processDefinitionKey;
    /** The "check-conformance" task itself; once Camunda's search shows it, all earlier elements are visible. */
    public long elementInstanceKey;
    public String hiringId;
    // ArrayList, not List.of: Flink copies records with Kryo, which cannot rebuild immutable lists.
    public ArrayList<TraceEntry> events = new ArrayList<>();
    public TraceSubmission() {}

    /** One executed DCR activity; {@code activity} and {@code role} must match the DCR model exactly. */
    public static class TraceEntry {
        public String activity;
        public String role;
        public String timestamp;
        public TraceEntry() {}
        public TraceEntry(String activity, String role, String timestamp) {
            this.activity = activity;
            this.role = role;
            this.timestamp = timestamp;
        }
    }
}
