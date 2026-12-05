package dk.dtu.applications.model;

public enum EventType {
    APPLICATION(Application.class),
    DISTRIBUTION(Distribution.class),
    PENDING_APPLICATIONS_VIEWED(PendingApplicationsViewed.class),
    HIRING_REQUESTED(HiringRequested.class),
    OUTGOING_MESSAGE(OutgoingMessage.class),
    OFFER_RESPONSE(OfferResponse.class),
    TRACE_SUBMITTED(TraceSubmission.class),
    HIRING_TRACE_EVENT(HiringTraceEvent.class);

    private final Class<?> payloadType;
    EventType(Class<?> payloadType) { this.payloadType = payloadType; }
    public Class<?> payloadType() { return payloadType; }
}
