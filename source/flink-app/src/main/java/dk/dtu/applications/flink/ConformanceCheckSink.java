package dk.dtu.applications.flink;

import dk.dtu.applications.config.Settings;
import dk.dtu.applications.model.ConformanceResult;
import dk.dtu.applications.model.VacancyLogReady;
import org.apache.flink.api.connector.sink2.Sink;
import org.apache.flink.api.connector.sink2.SinkWriter;
import org.apache.flink.api.connector.sink2.WriterInitContext;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;

public final class ConformanceCheckSink implements Sink<VacancyLogReady> {
    private static final Logger log = LoggerFactory.getLogger(ConformanceCheckSink.class);
    private static final String DEFAULT_MODEL_RESOURCE = "/dcr/Full_Professor_Hiring_Compliance.dcr.xml";
    private final String runtimeId;

    public ConformanceCheckSink(String runtimeId) {
        this.runtimeId = runtimeId;
    }

    @Override
    public SinkWriter<VacancyLogReady> createWriter(WriterInitContext context) {
        return new SinkWriter<>() {
            @Override
            public void write(VacancyLogReady ready, Context ctx) {
                RuntimeRegistry.Services services = RuntimeRegistry.get(runtimeId);
                if (!Boolean.parseBoolean(Settings.value("AUTO_CONFORMANCE_CHECK", "true"))) {
                    log.info("AUTO_CONFORMANCE_CHECK=false: XES saved at {}", ready.xesPath);
                    if (services != null && services.store() != null) {
                        services.store().markXesReady(ready.vacancyId);
                    }
                    return;
                }
                if (services == null || services.checker() == null) {
                    return;
                }
                try {
                    Path xesFile = Path.of(ready.xesPath);
                    String modelPath = Settings.value("DCR_MODEL_PATH", "").trim();
                    ConformanceResult result = !modelPath.isEmpty()
                            ? services.checker().check(Path.of(modelPath), xesFile)
                            : services.checker().checkXml(
                                    loadDefaultModelXml(),
                                    Path.of(DEFAULT_MODEL_RESOURCE).getFileName().toString(),
                                    Files.readString(xesFile, StandardCharsets.UTF_8),
                                    xesFile.getFileName().toString());
                    if (services.store() != null) {
                        services.store().recordConformanceResult(ready.vacancyId, result);
                    }
                } catch (IOException | RuntimeException error) {
                    log.error("Conformance check failed for vacancyId={}: {}", ready.vacancyId, error.getMessage());
                    if (services.store() != null) {
                        services.store().recordConformanceError(ready.vacancyId, error.getMessage());
                    }
                }
            }

            @Override public void flush(boolean endOfInput) {}
            @Override public void close() {}
        };
    }

    private static String loadDefaultModelXml() throws IOException {
        try (InputStream stream = ConformanceCheckSink.class.getResourceAsStream(DEFAULT_MODEL_RESOURCE)) {
            if (stream == null) {
                throw new IOException("Bundled DCR model not found: " + DEFAULT_MODEL_RESOURCE);
            }
            return new String(stream.readAllBytes(), StandardCharsets.UTF_8);
        }
    }
}
