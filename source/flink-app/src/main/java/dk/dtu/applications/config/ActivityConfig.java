package dk.dtu.applications.config;

import java.util.Map;

/**
 * Central config-driven activity, message, and process IDs for DCR and Camunda.
 * Removes hard-coded IDs from sinks/jobs while keeping safe defaults for local runs.
 */
public final class ActivityConfig {
    private ActivityConfig() {}

    public static String dcrGraphId() {
        return Settings.value("DCR_GRAPH_ID", "2016808");
    }

    public static String dcrPendingViewedEventId() {
        return Settings.value("DCR_PENDING_VIEWED_EVENT_ID", "A1");
    }

    public static String dcrDistributionEventId() {
        return Settings.value("DCR_DISTRIBUTION_EVENT_ID", "A12");
    }

    public static String camundaHiringProcessId() {
        return Settings.value("HIRING_PROCESS_ID", "hiring-full-professor");
    }

    public static String camundaApplicationProcessId() {
        return Settings.value("APPLICATION_PROCESS_ID", "application-received");
    }

    public static String camundaApplicationMessage() {
        return Settings.value("CAMUNDA_APPLICATION_MESSAGE", "application_received");
    }

    public static String camundaOfferMessage() {
        return Settings.value("CAMUNDA_OFFER_MESSAGE", "offer_response");
    }

    public static Map<String, String> snapshot() {
        return Map.of(
            "dcrGraphId", dcrGraphId(),
            "dcrPendingViewedEventId", dcrPendingViewedEventId(),
            "dcrDistributionEventId", dcrDistributionEventId(),
            "camundaHiringProcessId", camundaHiringProcessId(),
            "camundaApplicationProcessId", camundaApplicationProcessId(),
            "camundaApplicationMessage", camundaApplicationMessage(),
            "camundaOfferMessage", camundaOfferMessage()
        );
    }
}
