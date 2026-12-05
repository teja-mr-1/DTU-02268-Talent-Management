package dk.dtu.applications.model;

import java.util.ArrayList;

/**
 * A hiring process instance handing in its DCR trace for a conformance check
 * (one activated "check-conformance" job). The events come from process variable {@code dcr_trace}.
 */
public class TraceSubmission {
    public long jobKey;
    public long processInstanceKey;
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
