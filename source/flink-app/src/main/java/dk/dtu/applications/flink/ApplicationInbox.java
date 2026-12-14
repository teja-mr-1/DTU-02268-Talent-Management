package dk.dtu.applications.flink;

import dk.dtu.applications.model.Distribution;
import dk.dtu.applications.model.Application;
import java.util.List;
import java.util.Set;
import java.util.HashSet;
import java.util.LinkedHashMap;
import org.springframework.stereotype.Component;
import dk.dtu.applications.model.EventType;
import dk.dtu.applications.model.IntakeEvent;
import java.util.ArrayDeque;
import java.util.EnumMap;
import java.util.concurrent.CompletableFuture;

@Component
public final class ApplicationInbox {
    private final LinkedHashMap<String, Application> pending = new LinkedHashMap<>();
    private final Set<String> distributed = new HashSet<>();

    public synchronized void recordPending(Application application) {
        if (!distributed.contains(application.applicationId)) pending.putIfAbsent(application.applicationId, application);
    }

    public synchronized List<Application> pendingApplications() {
        return List.copyOf(pending.values());
    }

    public synchronized void markDistributed(Distribution distribution) {
        for (var assignment : distribution.assignments) {
            pending.remove(assignment.applicationId);
            distributed.add(assignment.applicationId);
        }
    }

    private final EnumMap<EventType, Channel> channels = new EnumMap<>(EventType.class);

    public ApplicationInbox() {
        for (EventType type : EventType.values()) channels.put(type, new Channel());
    }

    public synchronized void offer(IntakeEvent<?> event) {
        Channel channel = channels.get(event.type());
        channel.queue.add(event);
        channel.available.complete(null);
    }

    public synchronized <T> T poll(EventType key, Class<T> payloadType) {
        if (key.payloadType() != payloadType) throw new IllegalArgumentException("Incorrect payload type for " + key);
        Channel channel = channels.get(key);
        IntakeEvent<?> event = channel.queue.poll();
        if (channel.queue.isEmpty() && channel.available.isDone()) channel.available = new CompletableFuture<>();
        return event == null ? null : payloadType.cast(event.payload());
    }
    public synchronized CompletableFuture<Void> available(EventType key) { return channels.get(key).available; }

    private static class Channel {
        final ArrayDeque<IntakeEvent<?>> queue = new ArrayDeque<>();
        CompletableFuture<Void> available = new CompletableFuture<>();
    }
}
