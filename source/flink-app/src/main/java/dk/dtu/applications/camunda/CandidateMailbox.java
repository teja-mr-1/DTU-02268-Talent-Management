package dk.dtu.applications.camunda;

import org.springframework.stereotype.Component;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/** In-memory inbox of messages sent to candidates by the hiring process. Lost on restart. */
@Component
public final class CandidateMailbox {
    private final Map<Long, Letter> letters = new LinkedHashMap<>();

    /** Stores a message; a redelivered job (same jobKey) is stored only once. */
    public synchronized void deliver(long jobKey, String recipient, String hiringId, String kind, String subject) {
        letters.putIfAbsent(jobKey, new Letter(jobKey, recipient, hiringId, kind, subject, System.currentTimeMillis()));
    }

    public synchronized List<Letter> messagesFor(String recipient) {
        List<Letter> result = new ArrayList<>();
        for (Letter letter : letters.values()) if (letter.recipient().equalsIgnoreCase(recipient)) result.add(letter);
        return result;
    }

    public record Letter(long id, String recipient, String hiringId, String kind, String subject, long sentAt) {}
}
