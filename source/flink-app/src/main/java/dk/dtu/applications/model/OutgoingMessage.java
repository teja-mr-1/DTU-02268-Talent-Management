package dk.dtu.applications.model;

import java.util.Map;

/**
 * A message a BPMN send task asked to deliver (one activated "send-message" job).
 * channel=candidate: deliver to a candidate's mailbox; channel=process: publish a Camunda message.
 */
public class OutgoingMessage {
    public long jobKey;
    public long processInstanceKey;
    public String channel;
    public String kind;
    public String subject;
    public String message;
    public String recipient;
    public String hiringId;
    public String correlationKey;
    public Map<String, Object> payload;
    public OutgoingMessage() {}
}
