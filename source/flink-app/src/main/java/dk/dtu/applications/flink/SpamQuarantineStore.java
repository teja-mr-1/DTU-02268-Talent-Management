package dk.dtu.applications.flink;

import dk.dtu.applications.model.QuarantinedApplication;
import org.apache.flink.api.connector.sink2.Sink;
import org.apache.flink.api.connector.sink2.SinkWriter;
import org.apache.flink.api.connector.sink2.WriterInitContext;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

/**
 * In-memory quarantine store for applications auto-rejected as spam by Flink.
 * Exposed via GET /api/applications/quarantine for auditing/screencast visibility;
 * quarantined items never reach Camunda reviewers or Scale-Up.
 */
@Component
public final class SpamQuarantineStore {
    private static final Logger log = LoggerFactory.getLogger(SpamQuarantineStore.class);
    private final CopyOnWriteArrayList<QuarantinedApplication> quarantined = new CopyOnWriteArrayList<>();

    public void add(QuarantinedApplication item) {
        quarantined.add(item);
        log.warn("Quarantined spam applicationId={} name={} position={} submissions={} reason={}",
            item.applicationId(), item.name(), item.position(), item.submissions(), item.reason());
    }

    public List<QuarantinedApplication> list() {
        return List.copyOf(quarantined);
    }

    public static Sink<QuarantinedApplication> sink(String inboxId) {
        return new QuarantineSink(inboxId);
    }

    private record QuarantineSink(String inboxId) implements Sink<QuarantinedApplication> {
        @Override public SinkWriter<QuarantinedApplication> createWriter(WriterInitContext context) {
            return new SinkWriter<>() {
                @Override public void write(QuarantinedApplication item, Context ctx) {
                    SpamQuarantineStore store = FlinkRegistry.getSpamQuarantine(inboxId);
                    if (store != null) store.add(item);
                }
                @Override public void flush(boolean endOfInput) {}
                @Override public void close() {}
            };
        }
    }
}
