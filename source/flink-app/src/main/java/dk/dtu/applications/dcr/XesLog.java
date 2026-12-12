package dk.dtu.applications.dcr;

import dk.dtu.applications.model.TraceSubmission.TraceEntry;
import java.time.LocalDateTime;
import java.time.OffsetDateTime;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.time.format.DateTimeParseException;
import java.util.List;

/** Builds the single-trace XES log the conformance service replays against the DCR model. */
public final class XesLog {
    private XesLog() {}

    public static String of(String traceId, List<TraceEntry> events) {
        var xes = new StringBuilder("<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<log xes.version=\"1.0\">\n  <trace>\n");
        xes.append("    <string key=\"concept:name\" value=\"").append(escape(traceId)).append("\"/>\n");
        for (TraceEntry event : events) {
            xes.append("    <event>")
                .append("<string key=\"concept:name\" value=\"").append(escape(event.activity)).append("\"/>")
                .append("<string key=\"role\" value=\"").append(escape(event.role)).append("\"/>");
            String timestamp = timestamp(event.timestamp);
            if (timestamp != null) xes.append("<date key=\"time:timestamp\" value=\"").append(timestamp).append("\"/>");
            xes.append("</event>\n");
        }
        return xes.append("  </trace>\n</log>\n").toString();
    }

    /**
     * Normalizes a Camunda date (e.g. an element instance's {@code endDate}) or FEEL {@code now()} value to an ISO instant. Depending on how Zeebe serializes it, the value
     * may carry a zone as {@code ...+01:00[Europe/Copenhagen]} or {@code ...@Europe/Copenhagen}.
     * Returns null when the value is missing or unreadable (the event is then logged without a time).
     */
    static String timestamp(String raw) {
        if (raw == null || raw.isBlank()) return null;
        String value = raw.strip();
        int bracket = value.indexOf('[');
        if (bracket > 0) value = value.substring(0, bracket);
        // Camunda search API dates may use a colon-less offset (2026-01-01T09:00:00.000+0000).
        value = value.replaceFirst("([+-]\\d{2})(\\d{2})$", "$1:$2");
        ZoneId zone = ZoneOffset.UTC;
        int at = value.indexOf('@');
        try {
            if (at > 0) {
                zone = ZoneId.of(value.substring(at + 1));
                value = value.substring(0, at);
            }
            try {
                return OffsetDateTime.parse(value).toInstant().toString();
            } catch (DateTimeParseException noOffset) {
                return LocalDateTime.parse(value).atZone(zone).toInstant().toString();
            }
        } catch (RuntimeException unreadable) {
            return null;
        }
    }

    private static String escape(String value) {
        if (value == null) return "";
        return value.replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;")
            .replace("\"", "&quot;").replace("'", "&apos;");
    }
}
