package org.pipelineframework;

import java.util.Objects;

import org.pipelineframework.orchestrator.ExecutionRecord;
import org.pipelineframework.orchestrator.ExecutionStatus;

record ExecutionCancelPlan(
    ExecutionRecord<Object, Object> previous,
    long expectedVersion,
    boolean alreadyCancelled,
    String normalizedReason) {

  private static final int MAX_REASON_LENGTH = 160;
  private static final String DEFAULT_REASON = "operator";

  ExecutionCancelPlan {
    Objects.requireNonNull(previous, "previous must not be null");
    Objects.requireNonNull(normalizedReason, "normalizedReason must not be null");
    if (!alreadyCancelled) {
      if (!cancellable(previous.status())) {
        throw new IllegalStateException(
            "Execution " + previous.executionId() + " cannot be cancelled from status " + previous.status());
      }
      if (expectedVersion != previous.version()) {
        throw new IllegalStateException(
            "Execution " + previous.executionId() + " version mismatch: expected " + expectedVersion
                + " but current version is " + previous.version());
      }
    }
  }

  static ExecutionCancelPlan from(
      ExecutionRecord<Object, Object> previous,
      Long expectedVersion,
      String reason) {
    Objects.requireNonNull(previous, "previous must not be null");
    String normalizedReason = normalizeReason(reason);
    if (previous.status() == ExecutionStatus.CANCELLED) {
      String retainedReason = normalizeReason(
          previous.errorMessage() != null && !previous.errorMessage().isBlank()
              ? previous.errorMessage()
              : normalizedReason);
      return new ExecutionCancelPlan(previous, previous.version(), true, retainedReason);
    }
    if (!cancellable(previous.status())) {
      throw new IllegalStateException(
          "Execution " + previous.executionId() + " cannot be cancelled from status " + previous.status());
    }
    if (expectedVersion == null) {
      throw new IllegalArgumentException("expectedVersion is required for execution cancellation");
    }
    return new ExecutionCancelPlan(previous, expectedVersion, false, normalizedReason);
  }

  static boolean cancellable(ExecutionStatus status) {
    return status == ExecutionStatus.QUEUED
        || status == ExecutionStatus.RUNNING
        || status == ExecutionStatus.WAITING_EXTERNAL
        || status == ExecutionStatus.WAIT_RETRY;
  }

  static String normalizeReason(String reason) {
    if (reason == null) {
      return DEFAULT_REASON;
    }
    StringBuilder cleaned = new StringBuilder(reason.length());
    for (int i = 0; i < reason.length(); i++) {
      char ch = reason.charAt(i);
      if (!Character.isISOControl(ch)) {
        cleaned.append(ch);
      }
    }
    String trimmed = cleaned.toString().trim();
    if (trimmed.isEmpty()) {
      return DEFAULT_REASON;
    }
    return trimmed.length() <= MAX_REASON_LENGTH ? trimmed : trimmed.substring(0, MAX_REASON_LENGTH);
  }
}
