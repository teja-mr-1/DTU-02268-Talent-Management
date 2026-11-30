package dk.dtu.applications.model;

/** A candidate's answer to a job offer. */
public class OfferResponse {
    public String hiringId;
    public String candidate;
    public boolean accepted;
    public OfferResponse() {}
    public OfferResponse(String hiringId, String candidate, boolean accepted) {
        this.hiringId = hiringId;
        this.candidate = candidate;
        this.accepted = accepted;
    }
}
