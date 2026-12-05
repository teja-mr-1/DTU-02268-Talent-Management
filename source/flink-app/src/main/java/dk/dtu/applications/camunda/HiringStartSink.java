package dk.dtu.applications.camunda;

import dk.dtu.applications.config.CamundaClientFactory;
import dk.dtu.applications.config.Settings;
import dk.dtu.applications.model.HiringRequested;
import org.apache.flink.api.connector.sink2.Sink;
import org.apache.flink.api.connector.sink2.SinkWriter;
import org.apache.flink.api.connector.sink2.WriterInitContext;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;
import java.util.Map;

/** Starts the full professor hiring process in Camunda. */
@Component
public record HiringStartSink(CamundaClientFactory factory) implements Sink<HiringRequested> {
    private static final Logger log = LoggerFactory.getLogger(HiringStartSink.class);

    @Override public SinkWriter<HiringRequested> createWriter(WriterInitContext context) {
        CamundaClient client = new CamundaClient(factory.create());
        String processId = Settings.value("HIRING_PROCESS_ID", "hiring-full-professor");
        return new SinkWriter<>() {
            @Override public void write(HiringRequested request, Context context) {
                if (client.createInstance(processId, Map.of(
                        "hiring_id", request.hiringId,
                        "position", "Full professor",
                        "application_period", request.applicationPeriod))) {
                    log.info("Hiring process started hiringId={} processId={}", request.hiringId, processId);
                }
            }
            @Override public void flush(boolean endOfInput) {}
            @Override public void close() {}
        };
    }
}
