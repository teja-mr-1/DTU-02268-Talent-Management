package dk.dtu.applications.camunda;

import dk.dtu.applications.config.CamundaClientFactory;
import dk.dtu.applications.flink.FlinkRegistry;
import dk.dtu.applications.model.OutgoingMessage;
import org.apache.flink.api.connector.sink2.Sink;
import org.apache.flink.api.connector.sink2.SinkWriter;
import org.apache.flink.api.connector.sink2.WriterInitContext;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import java.time.Duration;
import java.util.Map;

/**
 * Delivers what a BPMN send task asked for, then completes its job so the process continues.
 * Candidate messages go to the {@link CandidateMailbox}; process messages are published to Camunda.
 */
public final class OutgoingMessageSink implements Sink<OutgoingMessage> {
    private static final Logger log = LoggerFactory.getLogger(OutgoingMessageSink.class);
    /** Covers the gap until the receiving process opens its subscription. */
    static final Duration PROCESS_MESSAGE_TTL = Duration.ofHours(1);
    private final CamundaClientFactory factory;
    private final String inboxId;

    public OutgoingMessageSink(CamundaClientFactory factory, String inboxId) {
        this.factory = factory;
        this.inboxId = inboxId;
    }

    @Override public SinkWriter<OutgoingMessage> createWriter(WriterInitContext context) {
        return new Writer(new CamundaClient(factory.create()), FlinkRegistry.getCandidateMailbox(inboxId));
    }

    static final class Writer implements SinkWriter<OutgoingMessage> {
        private final CamundaClient client;
        private final CandidateMailbox mailbox;

        Writer(CamundaClient client, CandidateMailbox mailbox) { this.client = client; this.mailbox = mailbox; }

        @Override public void write(OutgoingMessage out, Context context) {
            switch (out.channel == null ? "" : out.channel) {
                case "candidate" -> {
                    mailbox.deliver(out.jobKey, out.recipient, out.hiringId, out.kind, out.subject);
                    log.info("Candidate message delivered recipient={} hiringId={} kind={}", out.recipient, out.hiringId, out.kind);
                }
                case "process" -> client.publishMessage(out.message, out.correlationKey, "job-" + out.jobKey,
                    PROCESS_MESSAGE_TTL, out.payload == null ? Map.of() : out.payload);
                default -> {
                    // Leave the job uncompleted: Camunda redelivers it after the job timeout.
                    log.error("Send task has unknown channel={} jobKey={}", out.channel, out.jobKey);
                    return;
                }
            }
            client.completeJob(out.jobKey, Map.of());
        }

        @Override public void flush(boolean endOfInput) {}
        @Override public void close() {}
    }
}
