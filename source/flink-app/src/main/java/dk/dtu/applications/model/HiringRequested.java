package dk.dtu.applications.model;

/** An administrator asked to start a full professor hiring process. */
public class HiringRequested {
    public String hiringId;
    public String applicationPeriod;
    public HiringRequested() {}
    public HiringRequested(String hiringId, String applicationPeriod) {
        this.hiringId = hiringId;
        this.applicationPeriod = applicationPeriod;
    }
}
