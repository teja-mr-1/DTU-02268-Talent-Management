package dk.dtu.applications.dcr;

import org.springframework.beans.factory.annotation.Autowired;
import dk.dtu.applications.flink.FlinkRegistry;
import dk.dtu.applications.config.ActivityConfig;
import dk.dtu.applications.model.Distribution;
import org.apache.flink.api.connector.sink2.Sink;
import org.apache.flink.api.connector.sink2.SinkWriter;
import org.apache.flink.api.connector.sink2.WriterInitContext;
import org.springframework.stereotype.Component;

@Component
public record DistributionSink(DcrClient client, String inboxId) implements Sink<Distribution> {
    @Autowired
    public DistributionSink(DcrClient client) { this(client, null); }

    public DistributionSink forInbox(String id) { return new DistributionSink(client, id); }

    @Override public SinkWriter<Distribution> createWriter(WriterInitContext context) {
        String eventId = ActivityConfig.dcrDistributionEventId();
        return new SinkWriter<>() {
            @Override public void write(Distribution distribution, Context context) {
                client.executeEvent(distribution.simulationId, eventId);
                if (inboxId != null) FlinkRegistry.getApplicationInbox(inboxId).markDistributed(distribution);
            }

            @Override public void flush(boolean endOfInput) {}
            @Override public void close() {}
        };
    }
}
