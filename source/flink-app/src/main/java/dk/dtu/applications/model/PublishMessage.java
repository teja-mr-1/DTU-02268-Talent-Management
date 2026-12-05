package dk.dtu.applications.model;

import java.util.Map;

/** A message to publish to Camunda. */
public class PublishMessage {
    public String name;
    public String correlationKey;
    public String messageId;
    public long timeToLiveMillis;
    public Map<String, Object> variables;
    public PublishMessage() {}
    public PublishMessage(String name, String correlationKey, String messageId, long timeToLiveMillis,
            Map<String, Object> variables) {
        this.name = name;
        this.correlationKey = correlationKey;
        this.messageId = messageId;
        this.timeToLiveMillis = timeToLiveMillis;
        this.variables = variables;
    }
}
