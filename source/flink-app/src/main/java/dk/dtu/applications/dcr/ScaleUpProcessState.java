package dk.dtu.applications.dcr;

import org.springframework.stereotype.Component;

@Component
public final class ScaleUpProcessState {
    private volatile ActiveSimulation simulation;

    public void setSimulationId(String id) {
        simulation = id == null ? null : new ActiveSimulation(id, System.currentTimeMillis());
    }

    public String getSimulationId() {
        ActiveSimulation active = getActiveSimulation();
        return active == null ? null : active.id();
    }

    public ActiveSimulation getActiveSimulation() { return simulation; }

    public record ActiveSimulation(String id, long startedAt) {}
}
