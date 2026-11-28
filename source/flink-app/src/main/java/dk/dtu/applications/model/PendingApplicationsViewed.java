package dk.dtu.applications.model;

public class PendingApplicationsViewed {
    public String simulationId;
    public long startedAt;
    public long viewedAt;

    public PendingApplicationsViewed() {}

    public PendingApplicationsViewed(String simulationId, long startedAt, long viewedAt) {
        this.simulationId = simulationId;
        this.startedAt = startedAt;
        this.viewedAt = viewedAt;
    }
}
