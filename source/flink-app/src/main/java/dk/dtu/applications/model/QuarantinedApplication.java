package dk.dtu.applications.model;

import java.io.Serializable;

/**
 * Record of an application automatically quarantined by Flink as suspected spam
 * (3+ submissions for the same applicant and position). Quarantined applications
 * are never forwarded to RollingHour, Scale-Up, or Camunda reviewers.
 */
public record QuarantinedApplication(
    String applicationId,
    String name,
    String position,
    long submissions,
    String reason,
    long quarantinedAt
) implements Serializable {}
