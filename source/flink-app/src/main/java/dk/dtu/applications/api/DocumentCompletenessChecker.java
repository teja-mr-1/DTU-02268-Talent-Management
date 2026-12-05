package dk.dtu.applications.api;

import dk.dtu.applications.config.Settings;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.MediaType;
import org.springframework.stereotype.Component;
import org.springframework.web.client.RestClient;
import java.util.List;
import java.util.Locale;
import java.util.Map;

/**
 * Lightweight LLM-assisted document-completeness checker (activity-cost reduction prototype).
 * Checks required academic application documents before manual HR/committee screening.
 * Calls an external LLM endpoint if LLM_API_URL + LLM_API_KEY are configured; otherwise uses
 * a deterministic rule-based fallback so local/CI runs work with zero external dependencies.
 */
@Component
public final class DocumentCompletenessChecker {
    private static final Logger log = LoggerFactory.getLogger(DocumentCompletenessChecker.class);

    private static final List<String> PROFESSOR_DOCS = List.of("cv", "cover letter", "publication list", "teaching portfolio");
    private static final List<String> PHD_DOCS = List.of("cv", "cover letter", "transcripts");

    public Result check(String position, List<String> submittedDocuments) {
        List<String> required = "PhD student".equalsIgnoreCase(position == null ? "" : position.strip())
            ? PHD_DOCS : PROFESSOR_DOCS;
        List<String> normalized = submittedDocuments == null ? List.of()
            : submittedDocuments.stream().filter(s -> s != null && !s.isBlank())
                .map(s -> s.strip().toLowerCase(Locale.ROOT)).toList();

        List<String> missing = required.stream()
            .filter(req -> normalized.stream().noneMatch(doc -> doc.contains(req)))
            .toList();

        String llmUrl = Settings.value("LLM_API_URL", "");
        String llmKey = Settings.value("LLM_API_KEY", "");
        if (!llmUrl.isBlank() && !llmKey.isBlank()) {
            try {
                String prompt = "Check completeness for position '" + position + "'. Required: " + required
                    + ". Submitted: " + submittedDocuments + ". Reply with concise status.";
                String reply = RestClient.create(llmUrl).post()
                    .header("Authorization", "Bearer " + llmKey)
                    .contentType(MediaType.APPLICATION_JSON)
                    .body(Map.of("prompt", prompt))
                    .retrieve().body(String.class);
                return new Result(missing.isEmpty(), missing, "llm", reply == null ? "Checked via LLM" : reply);
            } catch (RuntimeException ex) {
                log.warn("LLM document check unavailable, falling back to deterministic check: {}", ex.getMessage());
            }
        }

        String summary = missing.isEmpty()
            ? "All required documents present for " + position + " (ready for screening)"
            : "Incomplete application for " + position + ": missing " + String.join(", ", missing);
        return new Result(missing.isEmpty(), missing, "rule-fallback", summary);
    }

    public record Result(boolean complete, List<String> missingDocuments, String mode, String summary) {}
}
