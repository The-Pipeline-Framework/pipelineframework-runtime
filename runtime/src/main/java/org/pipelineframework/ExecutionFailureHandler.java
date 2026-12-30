package org.pipelineframework;

import java.time.Duration;
import java.util.Locale;
import java.util.Optional;
import java.util.concurrent.TimeUnit;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;

import io.smallrye.mutiny.CompositeException;
import io.smallrye.mutiny.Uni;
import org.jboss.logging.Logger;
import org.pipelineframework.config.pipeline.PipelinePlatformResourceLoader;
import org.pipelineframework.orchestrator.DeadLetterEnvelope;
import org.pipelineframework.orchestrator.DeadLetterPublisher;
import org.pipelineframework.orchestrator.ExecutionRecord;
import org.pipelineframework.orchestrator.ExecutionStateStore;
import org.pipelineframework.orchestrator.ExecutionStatus;
import org.pipelineframework.orchestrator.RemoteTransitionOutcomeUnknownException;
import org.pipelineframework.orchestrator.TransitionWorkerFailureException;
import org.pipelineframework.orchestrator.ExecutionWorkItem;
import org.pipelineframework.orchestrator.PipelineOrchestratorConfig;
import org.pipelineframework.orchestrator.WorkDispatcher;
import org.pipelineframework.orchestrator.controlplane.SegmentBoundaryLedger;
import org.pipelineframework.runtime.core.resilience.CircuitOpenException;
import org.pipelineframework.runtime.core.resilience.CircuitProtectionUnavailableException;
import org.pipelineframework.step.NonRetryableException;
import org.pipelineframework.step.PipelineControlFlowException;

/**
 * Retry and terminal-failure policy for async execution transitions.
 */
@ApplicationScoped
class ExecutionFailureHandler {

  private static final Logger LOG = Logger.getLogger(ExecutionFailureHandler.class);
  private static final String ORCHESTRATOR_SERVICE = "OrchestratorService";
  private static final String ORCHESTRATOR_METHOD = "Run";

  @Inject
  PipelineOrchestratorConfig orchestratorConfig;

  @Inject
  SegmentBoundaryLedger segmentBoundaryLedger;

  @Inject
  org.pipelineframework.orchestrator.CoordinatorStepUsageRecorder stepUsageRecorder;

  Uni<Void> handleExecutionFailure(
      ExecutionRecord<Object, Object> record,
      String transitionKey,
      Throwable failure,
      ExecutionStateStore executionStateStore,
      WorkDispatcher workDispatcher,
      DeadLetterPublisher deadLetterPublisher) {
    long now = System.currentTimeMillis();
    Optional<RemoteTransitionOutcomeUnknownException> remoteOutcomeUnknown = remoteOutcomeUnknown(failure);
    if (remoteOutcomeUnknown.isPresent()) {
      return preserveRemoteOutcomeUnknown(
          record,
          transitionKey,
          remoteOutcomeUnknown.orElseThrow(),
          executionStateStore,
          now);
    }
    Optional<CircuitDeferral> circuitDeferral = circuitDeferral(failure);
    if (circuitDeferral.isPresent()) {
      return deferCircuit(record, transitionKey, circuitDeferral.orElseThrow(), executionStateStore, workDispatcher,
          deadLetterPublisher, now);
    }
    int nextAttempt = record.attempt() + 1;
    Optional<String> perimeterRejectionCode = perimeterRejectionCode(failure);
    FailureClassification classification = classifyFailure(failure);
    Throwable classifiedFailure = classification.classifiedThrowable();
    int failedStepIndex = failedStepIndex(failure);
    Optional<String> failedCommandId = failedCommandId(failure);
    boolean retryableFailure = perimeterRejectionCode.isEmpty() && classification.retryable();
    int regionalMaxRetries = orchestratorConfig == null ? 0 : orchestratorConfig.maxRetries();
    if (!retryableFailure || nextAttempt > regionalMaxRetries) {
      String terminalCode = perimeterRejectionCode.orElseGet(() -> classifiedFailure.getClass().getSimpleName());
      return terminalFailure(record, transitionKey, terminalCode,
          classifiedFailure.getMessage(), failedStepIndex, failedCommandId, retryableFailure,
          executionStateStore, deadLetterPublisher, now);
    }
    Uni<Integer> effectiveMaxRetriesUni = stepUsageRecorder != null
        ? stepUsageRecorder.effectiveMaxRetriesPerStepAsync(record.tenantId(), regionalMaxRetries)
        : Uni.createFrom().item(regionalMaxRetries);
    Uni<Integer> stepAttemptCountUni = resolveStepAttemptCountUni(record, executionStateStore, nextAttempt);
    return Uni.combine().all().unis(effectiveMaxRetriesUni, stepAttemptCountUni).asTuple()
        .map(Optional::of)
        .onFailure().recoverWithItem(policyOrRetryFailure -> {
          LOG.warnf(
              policyOrRetryFailure,
              "Failed resolving tenant retry limit for execution=%s tenant=%s; settling terminal failure without re-running worker",
              record.executionId(),
              record.tenantId());
          return Optional.empty();
        })
        .chain(limitsOpt -> {
          if (limitsOpt.isEmpty()) {
            return terminalFailure(
                record,
                transitionKey,
                "TENANT_POLICY_UNAVAILABLE",
                classifiedFailure.getMessage(),
                failedStepIndex,
                failedCommandId,
                false,
                executionStateStore,
                deadLetterPublisher,
                now);
          }
          var tuple = limitsOpt.get();
          int effectiveMaxRetries = tuple.getItem1();
          int stepAttemptCount = tuple.getItem2();
          boolean retryAllowed = stepAttemptCount <= effectiveMaxRetries;

          if (retryAllowed) {
            long nextDue = now + retryDelayMillis(nextAttempt);
            LOG.warnf(
                classifiedFailure,
                "Scheduling async execution retry execution=%s tenant=%s transition=%s nextAttempt=%d stepAttempt=%d delayMs=%d error=%s",
                record.executionId(),
                record.tenantId(),
                transitionKey,
                nextAttempt,
                stepAttemptCount,
                Math.max(0L, nextDue - now),
                classifiedFailure.getMessage());
            return executionStateStore.scheduleRetry(
                    record.tenantId(),
                    record.executionId(),
                    record.version(),
                    nextAttempt,
                    nextDue,
                    transitionKey,
                    classifiedFailure.getClass().getSimpleName(),
                    classifiedFailure.getMessage(),
                    now)
                .onItem().transformToUni(updated -> {
                  if (updated.isEmpty()) {
                    return Uni.createFrom().voidItem();
                  }
                  Duration delay = Duration.ofMillis(Math.max(0L, nextDue - System.currentTimeMillis()));
                  return workDispatcher.enqueueDelayed(
                      new ExecutionWorkItem(record.tenantId(), record.executionId()),
                      delay);
                });
          }

          String terminalCode = effectiveMaxRetries < regionalMaxRetries
              ? org.pipelineframework.orchestrator.ControlPlaneRejectionCode.EXECUTION_MAX_RETRIES_EXCEEDED
              : classifiedFailure.getClass().getSimpleName();
          return terminalFailure(record, transitionKey, terminalCode,
              classifiedFailure.getMessage(), failedStepIndex, failedCommandId, retryableFailure,
              executionStateStore, deadLetterPublisher, now);
        });
  }

  private Uni<Integer> resolveStepAttemptCountUni(
      ExecutionRecord<Object, Object> record,
      ExecutionStateStore executionStateStore,
      int fallbackAttempt) {
    if (executionStateStore instanceof org.pipelineframework.orchestrator.ExecutionTransitionBudgetStore retryStore) {
      Uni<Integer> attemptUni = retryStore.nextStepRetryAttempt(record.tenantId(), record.executionId());
      if (attemptUni != null) {
        return attemptUni;
      }
    }
    return Uni.createFrom().item(fallbackAttempt);
  }

  private static Optional<String> perimeterRejectionCode(Throwable failure) {
    Throwable current = failure;
    while (current != null) {
      if (current instanceof org.pipelineframework.orchestrator.TransitionPayloadTooLargeException tooLarge) {
        return Optional.of(tooLarge.errorCode());
      }
      if (current instanceof org.pipelineframework.orchestrator.ControlPlaneAdmissionException admission) {
        String code = admission.decision().errorCode();
        if (code != null && org.pipelineframework.orchestrator.ControlPlaneRejectionCode
            .isNonRetryablePerimeterRejection(code)) {
          return Optional.of(code);
        }
      }
      current = current.getCause();
    }
    return Optional.empty();
  }

  private Uni<Void> terminalFailure(
      ExecutionRecord<Object, Object> record,
      String transitionKey,
      String code,
      String message,
      int failedStepIndex,
      Optional<String> failedCommandId,
      boolean retryable,
      ExecutionStateStore executionStateStore,
      DeadLetterPublisher deadLetterPublisher,
      long now) {
    Uni<Optional<ExecutionRecord<Object, Object>>> terminalUpdate = failedStepIndex >= 0
        ? executionStateStore.markTerminalFailure(
            record.tenantId(), record.executionId(), record.version(), ExecutionStatus.FAILED,
            transitionKey, code, message, failedStepIndex, failedCommandId, now)
        : executionStateStore.markTerminalFailure(
            record.tenantId(), record.executionId(), record.version(), ExecutionStatus.FAILED,
            transitionKey, code, message, now);
    return publishTerminalFailure(terminalUpdate, record, transitionKey, code, message, retryable, deadLetterPublisher);
  }

  private Uni<Void> publishTerminalFailure(
      Uni<Optional<ExecutionRecord<Object, Object>>> terminalUpdate,
      ExecutionRecord<Object, Object> record,
      String transitionKey,
      String code,
      String message,
      boolean retryable,
      DeadLetterPublisher deadLetterPublisher) {
    return terminalUpdate
        .onItem().transformToUni(updated -> {
          if (updated.isEmpty()) {
            return Uni.createFrom().voidItem();
          }
          long now = updated.orElseThrow().updatedAtEpochMs();
          PipelinePlatformResourceLoader.PlatformMetadata platformMetadata = PipelinePlatformResourceLoader
              .loadPlatform()
              .orElse(null);
          DeadLetterEnvelope envelope = DeadLetterEnvelope.builder()
              .tenantId(record.tenantId())
              .executionId(record.executionId())
              .executionKey(record.executionKey())
              .correlationId(record.executionKey())
              .transitionKey(transitionKey)
              .resourceType("tpf.orchestrator.execution")
              .resourceName(ORCHESTRATOR_SERVICE + "/" + ORCHESTRATOR_METHOD)
              .transport(resolveTransport(platformMetadata))
              .platform(resolvePlatform(platformMetadata))
              .terminalStatus(ExecutionStatus.FAILED.name())
              .terminalReason(retryable ? "retry_exhausted" : "non_retryable")
              .errorCode(code)
              .errorMessage(message)
              .retryable(retryable)
              .retriesObserved(record.attempt())
              .createdAtEpochMs(now)
              .build();
          return segmentBoundaryLedger()
              .recordRunFailed(
                  updated.get(),
                  code,
                  message,
                  now)
              .chain(() -> deadLetterPublisher.publish(envelope));
        });
  }

  private Uni<Void> deferCircuit(
      ExecutionRecord<Object, Object> record,
      String transitionKey,
      CircuitDeferral circuitDeferral,
      ExecutionStateStore executionStateStore,
      WorkDispatcher workDispatcher,
      DeadLetterPublisher deadLetterPublisher,
      long now) {
    Duration maximum = orchestratorConfig.maxCircuitDeferral().orElse(Duration.ZERO);
    long firstDeferredAt = circuitDeferral.maintenanceHold()
        ? record.firstCircuitDeferredAtEpochMs()
        : (record.firstCircuitDeferredAtEpochMs() > 0 ? record.firstCircuitDeferredAtEpochMs() : now);
    if (!circuitDeferral.maintenanceHold()
        && (maximum.isZero() || maximum.isNegative() || now - firstDeferredAt >= maximum.toMillis())) {
      return terminalCircuitDeferral(record, transitionKey, circuitDeferral, executionStateStore, deadLetterPublisher, now);
    }
    long nextDue;
    if (circuitDeferral.maintenanceHold()) {
      long baseWaitMs = Math.max(100L, circuitDeferral.notBeforeEpochMs() - now);
      long capMs = Math.max(15_000L, baseWaitMs);
      long pacedWaitMs = record.circuitDeferralCount() > 0 && baseWaitMs >= 500L
          ? Math.min(capMs, baseWaitMs * (1L << Math.min(record.circuitDeferralCount(), 3)))
          : baseWaitMs;
      nextDue = now + pacedWaitMs;
    } else {
      long deadline = firstDeferredAt + maximum.toMillis();
      long desiredDue = Math.max(
          now + retryDelayMillis(Math.max(1, record.attempt() + 1)),
          circuitDeferral.notBeforeEpochMs());
      nextDue = Math.min(deadline, desiredDue);
    }
    return executionStateStore.deferCircuit(
            record.tenantId(), record.executionId(), record.version(), nextDue, transitionKey,
            circuitDeferral.identity(), circuitDeferral.reason(), circuitDeferral.message(), firstDeferredAt,
            record.circuitDeferralCount() + 1, now)
        .onItem().transformToUni(updated -> {
          if (updated.isEmpty()) {
            return Uni.createFrom().voidItem();
          }
          return workDispatcher.enqueueDelayed(new ExecutionWorkItem(record.tenantId(), record.executionId()),
              Duration.ofMillis(Math.max(0L, nextDue - System.currentTimeMillis())));
        });
  }

  private Uni<Void> preserveRemoteOutcomeUnknown(
      ExecutionRecord<Object, Object> record,
      String transitionKey,
      RemoteTransitionOutcomeUnknownException unknown,
      ExecutionStateStore executionStateStore,
      long nowEpochMs) {
    LOG.warnf(
        unknown,
        "event=remote_transition_outcome_unknown executionId=%s tenantId=%s attempt=%d transitionKey=%s "
            + "protocol=%s target=%s elapsedMs=%d deadlineMs=%d "
            + "decision=automatic_retry_suppressed recovery=operator_redrive_after_confirmed_disposition",
        record.executionId(),
        record.tenantId(),
        record.attempt(),
        transitionKey,
        unknown.protocol(),
        unknown.target(),
        unknown.elapsedMillis(),
        unknown.deadlineMillis());
    return executionStateStore.markRemoteOutcomeUnknown(
            record.tenantId(),
            record.executionId(),
            record.version(),
            transitionKey,
            "REMOTE_OUTCOME_UNKNOWN",
            unknown.getMessage(),
            nowEpochMs)
        .replaceWithVoid();
  }

  private Uni<Void> terminalCircuitDeferral(
      ExecutionRecord<Object, Object> record,
      String transitionKey,
      CircuitDeferral circuitDeferral,
      ExecutionStateStore executionStateStore,
      DeadLetterPublisher deadLetterPublisher,
      long now) {
    return executionStateStore.markTerminalFailure(
            record.tenantId(), record.executionId(), record.version(), ExecutionStatus.FAILED, transitionKey,
            "circuit_deferral_exhausted", circuitDeferral.message(), now)
        .onItem().transformToUni(updated -> {
          if (updated.isEmpty()) {
            return Uni.createFrom().voidItem();
          }
          PipelinePlatformResourceLoader.PlatformMetadata metadata = PipelinePlatformResourceLoader.loadPlatform().orElse(null);
          DeadLetterEnvelope envelope = DeadLetterEnvelope.builder()
              .tenantId(record.tenantId())
              .executionId(record.executionId())
              .executionKey(record.executionKey())
              .correlationId(record.executionKey())
              .transitionKey(transitionKey)
              .resourceType("tpf.orchestrator.execution")
              .resourceName(ORCHESTRATOR_SERVICE + "/" + ORCHESTRATOR_METHOD)
              .transport(resolveTransport(metadata))
              .platform(resolvePlatform(metadata))
              .terminalStatus(ExecutionStatus.FAILED.name())
              .terminalReason("circuit_deferral_exhausted")
              .errorCode("circuit_deferral_exhausted")
              .errorMessage(circuitDeferral.message())
              .retryable(false)
              .retriesObserved(record.attempt())
              .createdAtEpochMs(now)
              .build();
          return segmentBoundaryLedger()
              .recordRunFailed(updated.orElseThrow(), "circuit_deferral_exhausted", circuitDeferral.message(), now)
              .chain(() -> deadLetterPublisher.publish(envelope));
        });
  }

  private SegmentBoundaryLedger segmentBoundaryLedger() {
    return segmentBoundaryLedger == null ? new SegmentBoundaryLedger() : segmentBoundaryLedger;
  }

  long retryDelayMillis(int nextAttempt) {
    long base = Math.max(0L, orchestratorConfig.retryDelay().toMillis());
    double multiplier = Math.max(1.0d, orchestratorConfig.retryMultiplier());
    double calculated = base * Math.pow(multiplier, Math.max(0, nextAttempt - 1));
    return Math.min((long) calculated, TimeUnit.MINUTES.toMillis(30));
  }

  private static String resolveTransport(PipelinePlatformResourceLoader.PlatformMetadata metadata) {
    String candidate = metadata == null ? System.getProperty("pipeline.transport") : metadata.transport();
    if (candidate == null || candidate.isBlank()) {
      return "UNKNOWN";
    }
    return candidate.trim().toUpperCase(Locale.ROOT);
  }

  private static String resolvePlatform(PipelinePlatformResourceLoader.PlatformMetadata metadata) {
    String candidate = metadata == null ? System.getProperty("pipeline.platform") : metadata.platform();
    if (candidate == null || candidate.isBlank()) {
      return "UNKNOWN";
    }
    return candidate.trim().toUpperCase(Locale.ROOT);
  }

  private static FailureClassification classifyFailure(Throwable failure) {
    if (failure == null) {
      Throwable classified = new IllegalStateException("Unknown failure");
      return new FailureClassification(false, classified);
    }
    Optional<NonRetryableException> nonRetryable = findThrowable(failure, NonRetryableException.class);
    if (nonRetryable.isPresent()) {
      return new FailureClassification(false, nonRetryable.orElseThrow());
    }
    Optional<PipelineControlFlowException> controlFlow = findThrowable(
        failure, PipelineControlFlowException.class);
    if (controlFlow.isPresent()) {
      return new FailureClassification(false, controlFlow.orElseThrow());
    }
    Optional<IllegalArgumentException> illegalArgument = findThrowable(
        failure, IllegalArgumentException.class);
    if (illegalArgument.isPresent()) {
      return new FailureClassification(false, illegalArgument.orElseThrow());
    }
    return new FailureClassification(true, failure);
  }

  private static int failedStepIndex(Throwable failure) {
    if (failure == null) {
      return -1;
    }
    return findThrowable(failure, TransitionWorkerFailureException.class)
        .map(TransitionWorkerFailureException::failedStepIndex)
        .orElse(-1);
  }

  private static Optional<String> failedCommandId(Throwable failure) {
    if (failure == null) {
      return Optional.empty();
    }
    return findThrowable(failure, TransitionWorkerFailureException.class)
        .flatMap(TransitionWorkerFailureException::failedCommandId)
        .filter(value -> !value.isBlank());
  }

  private static Optional<CircuitDeferral> circuitDeferral(Throwable failure) {
    if (failure == null) {
      return Optional.empty();
    }
    Optional<CircuitOpenException> open = findThrowable(failure, CircuitOpenException.class);
    if (open.isPresent()) {
      CircuitOpenException circuitOpen = open.orElseThrow();
      boolean maintenanceHold = circuitOpen.circuitOpen().isMaintenanceHold();
      return Optional.of(new CircuitDeferral(
          circuitOpen.circuitOpen().identity().value(),
          maintenanceHold ? "circuit_maintenance_hold" : "circuit_open",
          circuitOpen.getMessage(),
          circuitOpen.circuitOpen().notBefore().toEpochMilli(),
          maintenanceHold));
    }
    Optional<CircuitProtectionUnavailableException> unavailable = findThrowable(
        failure, CircuitProtectionUnavailableException.class);
    if (unavailable.isPresent()) {
      CircuitProtectionUnavailableException protectionUnavailable = unavailable.orElseThrow();
      return Optional.of(new CircuitDeferral(
          protectionUnavailable.protection().identity().value(),
          "circuit_protection_unavailable",
          protectionUnavailable.getMessage(),
          protectionUnavailable.protection().notBefore().toEpochMilli(),
          false));
    }
    return Optional.empty();
  }

  private static Optional<RemoteTransitionOutcomeUnknownException> remoteOutcomeUnknown(Throwable failure) {
    if (failure == null) {
      return Optional.empty();
    }
    return findThrowable(failure, RemoteTransitionOutcomeUnknownException.class);
  }

  private static <T extends Throwable> Optional<T> findThrowable(
      Throwable failure, Class<T> targetType) {
    java.util.Objects.requireNonNull(failure, "failure");
    java.util.ArrayDeque<Throwable> queue = new java.util.ArrayDeque<>();
    java.util.Set<Throwable> seen = java.util.Collections.newSetFromMap(new java.util.IdentityHashMap<>());
    queue.add(failure);
    while (!queue.isEmpty()) {
      Throwable current = queue.removeFirst();
      if (!seen.add(current)) {
        continue;
      }
      if (targetType.isInstance(current)) {
        return Optional.of(targetType.cast(current));
      }
      Throwable cause = current.getCause();
      if (cause != null && cause != current) {
        queue.add(cause);
      }
      for (Throwable suppressed : current.getSuppressed()) {
        if (suppressed != null && suppressed != current) {
          queue.add(suppressed);
        }
      }
      if (current instanceof CompositeException composite) {
        for (Throwable causeItem : composite.getCauses()) {
          if (causeItem != null && causeItem != current) {
            queue.add(causeItem);
          }
        }
      }
    }
    return Optional.empty();
  }

  record FailureClassification(boolean retryable, Throwable classifiedThrowable) {
  }

  private record CircuitDeferral(
      String identity,
      String reason,
      String message,
      long notBeforeEpochMs,
      boolean maintenanceHold) {
  }
}
