package dk.dtu.applications.camunda;

import dk.dtu.applications.config.CamundaClientFactory;
import dk.dtu.applications.model.PublishMessage;
import org.apache.flink.api.connector.sink2.Sink;
import org.apache.flink.api.connector.sink2.SinkWriter;
import org.apache.flink.api.connector.sink2.WriterInitContext;
import org.springframework.stereotype.Component;
import java.time.Duration;

/** Publishes messages from Flink to Camunda (applications, offer responses). */
@Component
public record MessagePublishSink(CamundaClientFactory factory) implements Sink<PublishMessage> {
    @Override public SinkWriter<PublishMessage> createWriter(WriterInitContext context) {
        CamundaClient client = new CamundaClient(factory.create());
        return new SinkWriter<>() {
            @Override public void write(PublishMessage message, Context context) {
                client.publishMessage(message.name, message.correlationKey, message.messageId,
                    Duration.ofMillis(message.timeToLiveMillis), message.variables);
            }
            @Override public void flush(boolean endOfInput) {}
            @Override public void close() {}
        };
    }
}
