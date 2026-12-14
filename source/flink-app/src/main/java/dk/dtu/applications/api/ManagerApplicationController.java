package dk.dtu.applications.api;

import java.util.stream.Collectors;
import java.util.HashSet;
import dk.dtu.applications.model.Application;
import org.slf4j.LoggerFactory;
import org.slf4j.Logger;
import dk.dtu.applications.config.ActivityConfig;
import dk.dtu.applications.dcr.DcrClient;
import dk.dtu.applications.dcr.ScaleUpProcessState;
import dk.dtu.applications.dcr.ScaleUpProcessState.ActiveSimulation;
import dk.dtu.applications.flink.ApplicationInbox;
import dk.dtu.applications.model.Distribution;
import dk.dtu.applications.model.Distribution.Assignment;
import dk.dtu.applications.model.EventType;
import dk.dtu.applications.model.IntakeEvent;
import dk.dtu.applications.model.PendingApplicationsViewed;
import jakarta.validation.Valid;
import jakarta.validation.constraints.NotEmpty;
import jakarta.validation.constraints.NotNull;
import org.springframework.web.server.ResponseStatusException;
import org.springframework.http.HttpStatus;
import java.util.List;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PutMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RestController;

@RestController
final class ManagerApplicationController {
    private static final Logger log = LoggerFactory.getLogger(ManagerApplicationController.class);
    private final DcrClient client;
    private final ScaleUpProcessState state;
    private final ApplicationInbox inbox;

    ManagerApplicationController(DcrClient client,
            ScaleUpProcessState state, ApplicationInbox inbox) {
        this.client = client;
        this.state = state;
        this.inbox = inbox;
    }

    private ActiveSimulation requireActiveSimulation() {
        ActiveSimulation simulation = state.getActiveSimulation();
        if (simulation == null) {
            throw new ResponseStatusException(
                HttpStatus.CONFLICT, "No scale-up process has been started");
        }
        return simulation;
    }

    @GetMapping(value = "/applications", params = "status=pending")
    List<Application> getPendingApplications() {
        ActiveSimulation simulation = state.getActiveSimulation();
        if (simulation == null) return inbox.pendingApplications();
        long viewedAt = System.currentTimeMillis();
        String viewedEventId = ActivityConfig.dcrPendingViewedEventId();
        try {
            client.executeEvent(simulation.id(), viewedEventId);
        } catch (RuntimeException failure) {
            log.error("DCR manager event failed simulationId={} event={}", simulation.id(), viewedEventId, failure);
            throw new ResponseStatusException(
                HttpStatus.BAD_GATEWAY, "DCR event could not be executed", failure);
        }
        inbox.offer(new IntakeEvent<>(EventType.PENDING_APPLICATIONS_VIEWED,
            new PendingApplicationsViewed(simulation.id(), simulation.startedAt(), viewedAt)));
        return inbox.pendingApplications();
    }

    @GetMapping("/applications/pending")
    List<Application> listPendingApplications() {
        return inbox.pendingApplications();
    }

    @PutMapping("/applications/distribute")
    ResponseEntity<Void> distributeApplications(@Valid @RequestBody DistributionRequest request) {
        var pendingIds = inbox.pendingApplications().stream()
            .map(application -> application.applicationId).collect(Collectors.toSet());
        var requestedIds = new HashSet<String>();
        for (var assignment : request.assignments()) {
            if (!pendingIds.contains(assignment.applicationId) || !requestedIds.add(assignment.applicationId)) {
                throw new ResponseStatusException(HttpStatus.CONFLICT, "Applications must be pending and assigned only once");
            }
        }
        var distribution = new Distribution();
        distribution.simulationId = requireActiveSimulation().id();
        distribution.assignments = request.assignments().toArray(Assignment[]::new);
        inbox.offer(new IntakeEvent<>(EventType.DISTRIBUTION, distribution));
        return ResponseEntity.accepted().build();
    }

    record DistributionRequest(@NotEmpty List<@NotNull @Valid Assignment> assignments) {}
}
