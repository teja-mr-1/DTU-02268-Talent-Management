package dk.dtu.applications.api;

import dk.dtu.applications.camunda.CamundaClient;
import dk.dtu.applications.config.ActivityConfig;
import dk.dtu.applications.config.CamundaClientFactory;
import dk.dtu.applications.dcr.DcrClient;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RestController;
import java.time.Duration;
import java.util.Map;

/**
 * Generic API interface to trigger DCR events or Camunda processes/messages
 * using config-driven IDs (no hard-coded activity logic in callers).
 */
@RestController
public final class ActivityTriggerController {
    private final DcrClient dcr;
    private final CamundaClientFactory camundaFactory;

    public ActivityTriggerController(DcrClient dcr, CamundaClientFactory camundaFactory) {
        this.dcr = dcr;
        this.camundaFactory = camundaFactory;
    }

    @GetMapping("/api/activities/config")
    public Map<String, String> activeConfig() {
        return ActivityConfig.snapshot();
    }

    @PostMapping("/api/activities/trigger")
    public ResponseEntity<Map<String, Object>> trigger(@RequestBody TriggerRequest req) {
        if (req == null || req.engine() == null) {
            return ResponseEntity.badRequest().body(Map.of("error", "Specify engine: 'dcr' or 'camunda'"));
        }
        String engine = req.engine().strip().toLowerCase();
        Map<String, Object> vars = req.variables() == null ? Map.of() : req.variables();

        if ("dcr".equals(engine)) {
            if (req.simulationId() == null || req.simulationId().isBlank()) {
                return ResponseEntity.badRequest().body(Map.of("error", "DCR trigger requires simulationId"));
            }
            String eventId = (req.targetId() == null || req.targetId().isBlank())
                ? ActivityConfig.dcrDistributionEventId()
                : req.targetId().strip();
            try {
                dcr.executeEvent(req.simulationId().strip(), eventId);
            } catch (RuntimeException ex) {
                return ResponseEntity.status(HttpStatus.BAD_GATEWAY).body(Map.of("error", "DCR event execution failed: " + ex.getMessage()));
            }
            return ResponseEntity.ok(Map.of("engine", "dcr", "simulationId", req.simulationId().strip(), "eventId", eventId, "status", "executed"));
        }

        if ("camunda".equals(engine)) {
            String action = req.action() == null ? "start" : req.action().strip().toLowerCase();
            CamundaClient camunda = new CamundaClient(camundaFactory.create());
            try {
                if ("message".equals(action)) {
                    String msgName = (req.targetId() == null || req.targetId().isBlank())
                        ? ActivityConfig.camundaApplicationMessage()
                        : req.targetId().strip();
                    camunda.publishMessage(msgName, req.correlationKey(), null, Duration.ofMinutes(1), vars);
                    return ResponseEntity.ok(Map.of("engine", "camunda", "action", "message", "targetId", msgName, "status", "published"));
                }
                String processId = (req.targetId() == null || req.targetId().isBlank())
                    ? ActivityConfig.camundaHiringProcessId()
                    : req.targetId().strip();
                boolean started = camunda.createInstance(processId, vars);
                if (!started) return ResponseEntity.status(HttpStatus.BAD_GATEWAY).body(Map.of("error", "Camunda rejected start for " + processId));
                return ResponseEntity.ok(Map.of("engine", "camunda", "action", "start", "targetId", processId, "status", "started"));
            } catch (RuntimeException ex) {
                return ResponseEntity.status(HttpStatus.BAD_GATEWAY).body(Map.of("error", "Camunda trigger failed: " + ex.getMessage()));
            }
        }

        return ResponseEntity.badRequest().body(Map.of("error", "Unsupported engine: " + req.engine()));
    }

    public record TriggerRequest(
        String engine,
        String action,
        String simulationId,
        String targetId,
        String correlationKey,
        Map<String, Object> variables
    ) {}
}
