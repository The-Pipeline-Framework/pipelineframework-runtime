package org.pipelineframework;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.function.LongSupplier;
import java.util.function.Supplier;

import io.smallrye.mutiny.Uni;
import org.jboss.logging.Logger;
import org.pipelineframework.config.pipeline.PipelineJson;
import org.pipelineframework.orchestrator.ControlPlaneAdmissionDecision;
import org.pipelineframework.orchestrator.ControlPlaneAdmissionException;
import org.pipelineframework.orchestrator.ControlPlaneRejectionCode;
import org.pipelineframework.orchestrator.ControlPlaneTransitionAdmission;
import org.pipelineframework.orchestrator.CoordinatorStepUsageRecorder;
import org.pipelineframework.orchestrator.ExecutionInputShape;
import org.pipelineframework.orchestrator.ExecutionInputSnapshot;
import org.pipelineframework.orchestrator.ExecutionRecord;
import org.pipelineframework.orchestrator.ExecutionResultShape;
import org.pipelineframework.orchestrator.ExecutionStateStore;
import org.pipelineframework.orchestrator.ExecutionStatus;
import org.pipelineframework.orchestrator.ExecutionWorkItem;
import org.pipelineframework.orchestrator.PipelineTransitionWorker;
import org.pipelineframework.orchestrator.RegisteredRestWorkerTargets;
import org.pipelineframework.orchestrator.RemoteTransitionOutcomeUnknownException;
import org.pipelineframework.orchestrator.SerializedTransitionPayload;
import org.pipelineframework.orchestrator.StepUsageStatus;
import org.pipelineframework.orchestrator.TransitionCommandEnvelope;
import org.pipelineframework.orchestrator.TransitionPayloadTooLargeException;
import org.pipelineframework.orchestrator.TransitionResultEnvelope;
import org.pipelineframework.orchestrator.TransitionWorkerOutcome;
import org.pipelineframework.orchestrator.WorkDispatcher;
import org.pipelineframework.orchestrator.controlplane.SegmentBoundaryLedger;

/**
 * Focused collaborator encapsulating perimeter budget checks, payload byte caps, runaway step
 * bounds, and authoritative {@link CoordinatorStepUsageRecorder} emission for async segments.
 */
final class SegmentPerimeterGuard {

  private static final Logger LOG = Logger.getLogger(SegmentPerimeterGuard.class);

  private final ExecutionStateStore executionStateStore;
  private final CoordinatorStepUsageRecorder stepUsageRecorder;
  private final Supplier<SegmentBoundaryLedger> segmentBoundaryLedger;
  private final LongSupplier nanoClock;

  SegmentPerimeterGuard(
      ExecutionStateStore executionStateStore,
      CoordinatorStepUsageRecorder stepUsageRecorder,
      Supplier<SegmentBoundaryLedger> segmentBoundaryLedger) {
    this(executionStateStore, stepUsageRecorder, segmentBoundaryLedger, System::nanoTime);
  }

  SegmentPerimeterGuard(
      ExecutionStateStore executionStateStore,
      CoordinatorStepUsageRecorder stepUsageRecorder,
      Supplier<SegmentBoundaryLedger> segmentBoundaryLedger,
      LongSupplier nanoClock) {
    this.executionStateStore = executionStateStore;
    this.stepUsageRecorder = stepUsageRecorder;
    this.segmentBoundaryLedger = segmentBoundaryLedger;
    this.nanoClock = Objects.requireNonNull(nanoClock, "nanoClock must not be null");
  }

  Uni<Void> deferIfRunnable(
      ExecutionWorkItem workItem,
      WorkDispatcher workDispatcher,
      Duration delay,
      String reason) {
    Uni<Optional<ExecutionRecord<Object, Object>>> lookup =
        executionStateStore.getExecution(workItem.tenantId(), workItem.executionId());
    if (lookup == null) {
      return workDispatcher.enqueueDelayed(workItem, delay);
    }
    return lookup
        .onFailure().recoverWithUni(failure -> {
          LOG.warnf(failure,
              "Failed checking execution state before saturation deferral tenant=%s executionId=%s reason=%s; re-enqueueing",
              workItem.tenantId(), workItem.executionId(), reason);
          return Uni.createFrom().item(Optional.<ExecutionRecord<Object, Object>>empty())
              .chain(() -> workDispatcher.enqueueDelayed(workItem, delay))
              .replaceWith((Optional<ExecutionRecord<Object, Object>>) null);
        })
        .chain(found -> {
          if (found == null) {
            return Uni.createFrom().voidItem();
          }
          if (found.isEmpty()) {
            LOG.infof("Dropping saturated work item for missing execution tenant=%s executionId=%s reason=%s",
                workItem.tenantId(), workItem.executionId(), reason);
            return Uni.createFrom().voidItem();
          }
          ExecutionRecord<Object, Object> current = found.get();
          long now = System.currentTimeMillis();
          if (current.status().terminal() || current.status() == ExecutionStatus.WAITING_EXTERNAL) {
            LOG.infof("Dropping saturated work item for non-runnable execution tenant=%s executionId=%s status=%s reason=%s",
                workItem.tenantId(), workItem.executionId(), current.status(), reason);
            return Uni.createFrom().voidItem();
          }
          if (current.status() == ExecutionStatus.RUNNING
              && current.leaseOwner() != null && !current.leaseOwner().isBlank()
              && current.leaseExpiresEpochMs() > now) {
            LOG.infof("Dropping duplicate saturated work item for actively leased execution tenant=%s executionId=%s leaseOwner=%s reason=%s",
                workItem.tenantId(), workItem.executionId(), current.leaseOwner(), reason);
            return Uni.createFrom().voidItem();
          }
          LOG.infof("Deferring runnable execution work item tenant=%s executionId=%s status=%s reason=%s delay=%s",
              workItem.tenantId(), workItem.executionId(), current.status(), reason, delay);
          return workDispatcher.enqueueDelayed(workItem, delay);
        });
  }

  Uni<Void> terminateOnPerimeterDenial(
      ExecutionWorkItem workItem,
      ControlPlaneTransitionAdmission tenantAdmission) {
    String errorCode = tenantAdmission.decision().errorCode();
    LOG.warnf(
        "Terminating async execution due to perimeter denial tenant=%s executionId=%s code=%s reason=%s",
        workItem.tenantId(), workItem.executionId(), errorCode, tenantAdmission.decision().reason());
    return executionStateStore.getExecution(workItem.tenantId(), workItem.executionId())
        .chain(found -> {
          if (found.isEmpty() || found.get().status().terminal()) {
            return Uni.createFrom().voidItem();
          }
          ExecutionRecord<Object, Object> current = found.get();
          long now = System.currentTimeMillis();
          String transitionKey = current.lastTransitionKey() == null
              ? "perimeter-denial:" + current.version()
              : current.lastTransitionKey() + ":denied:" + current.version();
          StepUsageStatus status = ControlPlaneRejectionCode.THROTTLED_BUDGET_EXCEEDED.equals(errorCode)
              ? StepUsageStatus.THROTTLED_BUDGET_EXCEEDED
              : StepUsageStatus.RUNAWAY_BOUND_EXCEEDED;
          return executionStateStore.markTerminalFailure(
                  current.tenantId(), current.executionId(), current.version(), ExecutionStatus.FAILED,
                  transitionKey, errorCode, tenantAdmission.decision().reason(), now)
              .chain(updated -> updated
                  .map(failed -> segmentBoundaryLedger == null || segmentBoundaryLedger.get() == null
                      ? Uni.createFrom().voidItem()
                      : segmentBoundaryLedger.get().recordRunFailed(
                          failed, errorCode, tenantAdmission.decision().reason(), now))
                  .orElseGet(() -> Uni.createFrom().voidItem()))
              .chain(() -> record(current, transitionKey, "perimeter-denial", 0L, OptionalInt.empty(),
                  0L, 0L, status, 0L, now));
        });
  }

  Uni<Optional<ControlPlaneAdmissionException>> checkMaxStepsExceededAsync(ExecutionRecord<Object, Object> record) {
    if (stepUsageRecorder == null) {
      return Uni.createFrom().item(Optional.empty());
    }
    return stepUsageRecorder.effectiveMaxStepsPerExecutionAsync(record.tenantId())
        .map(maxSteps -> {
          if (maxSteps.isPresent() && record.executedTransitions() > maxSteps.getAsInt()) {
            return Optional.of(new ControlPlaneAdmissionException(ControlPlaneAdmissionDecision.deny(
                ControlPlaneRejectionCode.EXECUTION_MAX_STEPS_EXCEEDED,
                "Execution '" + record.executionId() + "' exceeded maxStepsPerExecution " + maxSteps.getAsInt())));
          }
          return Optional.empty();
        });
  }

  Uni<Long> checkOutboundPayloadAsync(ExecutionRecord<Object, Object> record, TransitionCommandEnvelope command) {
    return checkOutboundPayloadAsync(stepUsageRecorder, record, command);
  }

  static Uni<Integer> resolveMaxTransitionPayloadBytesAsync(
      CoordinatorStepUsageRecorder recorder,
      ExecutionRecord<Object, Object> record) {
    if (recorder == null || record == null) {
      return Uni.createFrom().item(0);
    }
    return recorder.effectiveMaxTransitionPayloadBytesAsync(record.tenantId());
  }

  static long checkOutboundPayloadWithCap(TransitionCommandEnvelope command, int cap) {
    long bytes = command.payload() == null ? 0L : command.payload().getBytes(StandardCharsets.UTF_8).length;
    if (cap > 0 && bytes > cap) {
      throw new TransitionPayloadTooLargeException("dispatch", bytes, cap);
    }
    return bytes;
  }

  static TransitionResultEnvelope checkReturnPayloadWithCap(TransitionResultEnvelope result, int cap) {
    if (cap > 0 && result != null && result.outcome() == TransitionWorkerOutcome.COMPLETED) {
      long responseBytes = measureResponsePayloadBytesStrict(result, cap);
      if (responseBytes > cap) {
        throw new TransitionPayloadTooLargeException("step-return", responseBytes, cap);
      }
    }
    return result;
  }

  static Uni<Long> checkOutboundPayloadAsync(
      CoordinatorStepUsageRecorder recorder,
      ExecutionRecord<Object, Object> record,
      TransitionCommandEnvelope command) {
    long bytes = command.payload() == null ? 0L : command.payload().getBytes(StandardCharsets.UTF_8).length;
    if (recorder == null || record == null) {
      return Uni.createFrom().item(bytes);
    }
    return recorder.effectiveMaxTransitionPayloadBytesAsync(record.tenantId())
        .map(cap -> {
          if (cap > 0 && bytes > cap) {
            throw new TransitionPayloadTooLargeException("dispatch", bytes, cap);
          }
          return bytes;
        });
  }

  Uni<TransitionResultEnvelope> checkReturnPayloadAsync(
      ExecutionRecord<Object, Object> record,
      TransitionResultEnvelope result) {
    return checkReturnPayloadAsync(stepUsageRecorder, record, result);
  }

  static Uni<TransitionResultEnvelope> checkReturnPayloadAsync(
      CoordinatorStepUsageRecorder recorder,
      ExecutionRecord<Object, Object> record,
      TransitionResultEnvelope result) {
    if (recorder == null || record == null || result == null || result.outcome() != TransitionWorkerOutcome.COMPLETED) {
      return Uni.createFrom().item(result);
    }
    return recorder.effectiveMaxTransitionPayloadBytesAsync(record.tenantId())
        .map(cap -> checkReturnPayloadWithCap(result, cap));
  }

  Uni<Void> recordResult(
      ClaimedSegment segment,
      PipelineTransitionWorker worker,
      TransitionResultEnvelope result,
      Long startNanos,
      Long workerEndNanos,
      long requestBytes) {
    long wallMs = measuredWorkerWallMs(startNanos, workerEndNanos, nanoClock);
    long responseBytes = estimateResponsePayloadBytes(result);
    StepUsageStatus status = usageStatusForResult(result);
    long finishedDelta = finishedItemDelta(segment, result);
    return record(segment.record(), segment.transitionKey(), "step-return",
        wallMs, declaredMemoryMb(worker, segment.record()),
        requestBytes, responseBytes, status, finishedDelta, System.currentTimeMillis());
  }

  Uni<Void> recordSuspended(
      ClaimedSegment segment,
      PipelineTransitionWorker worker,
      Long startNanos,
      Long workerEndNanos,
      long requestBytes) {
    long wallMs = measuredWorkerWallMs(startNanos, workerEndNanos, nanoClock);
    return record(segment.record(), segment.transitionKey(), "step-return",
        wallMs, declaredMemoryMb(worker, segment.record()),
        requestBytes, 0L, StepUsageStatus.WAITING_EXTERNAL, 0L, System.currentTimeMillis());
  }

  Uni<Void> recordFailure(
      ClaimedSegment segment,
      PipelineTransitionWorker worker,
      Throwable failure,
      Long startNanos,
      Long workerEndNanos,
      long requestBytes) {
    if (isMaintenanceHoldDeferral(failure)) {
      return Uni.createFrom().voidItem();
    }
    long wallMs = measuredWorkerWallMs(startNanos, workerEndNanos, nanoClock);
    return record(segment.record(), segment.transitionKey(), "step-return",
        wallMs, declaredMemoryMb(worker, segment.record()),
        requestBytes, payloadTooLargeBytes(failure), usageStatusForFailure(failure), 0L,
        System.currentTimeMillis());
  }

  private static boolean isMaintenanceHoldDeferral(Throwable failure) {
    if (failure == null) {
      return false;
    }
    java.util.ArrayDeque<Throwable> queue = new java.util.ArrayDeque<>();
    java.util.Set<Throwable> visited = java.util.Collections.newSetFromMap(new java.util.IdentityHashMap<>());
    queue.add(failure);
    while (!queue.isEmpty()) {
      Throwable current = queue.poll();
      if (current == null || !visited.add(current)) {
        continue;
      }
      if (current instanceof org.pipelineframework.runtime.core.resilience.CircuitOpenException open
          && open.circuitOpen().isMaintenanceHold()) {
        return true;
      }
      if (current instanceof io.smallrye.mutiny.CompositeException composite) {
        for (Throwable cause : composite.getCauses()) {
          if (cause != null) {
            queue.add(cause);
          }
        }
      }
      for (Throwable suppressed : current.getSuppressed()) {
        if (suppressed != null) {
          queue.add(suppressed);
        }
      }
      if (current.getCause() != null) {
        queue.add(current.getCause());
      }
    }
    return false;
  }

  static long measuredWorkerWallMs(Long workerStartNanos, Long workerEndNanos, LongSupplier nanoClock) {
    if (workerStartNanos == null) {
      return 0L;
    }
    long endNanos = workerEndNanos != null ? workerEndNanos : nanoClock.getAsLong();
    return CoordinatorStepUsageRecorder.elapsedWallMs(workerStartNanos, endNanos, Optional.empty());
  }

  Uni<Void> recordRunawayBound(ClaimedSegment segment) {
    return record(segment.record(), segment.transitionKey(), "runaway-bound",
        0L, OptionalInt.empty(), 0L, 0L, StepUsageStatus.RUNAWAY_BOUND_EXCEEDED, 0L, System.currentTimeMillis());
  }

  private Uni<Void> record(
      ExecutionRecord<Object, Object> record,
      String transitionKey,
      String phase,
      long workerWallMs,
      OptionalInt declaredWorkerMemoryMb,
      long requestPayloadBytes,
      long responsePayloadBytes,
      StepUsageStatus status,
      long finishedItemDelta,
      long timestampEpochMs) {
    if (stepUsageRecorder == null) {
      return Uni.createFrom().voidItem();
    }
    var input = new CoordinatorStepUsageRecorder.StepObservationInput(
        record.tenantId(), record.pipelineId(), record.contractVersion(), record.releaseVersion(),
        record.executionId(), Math.max(0, record.currentStepIndex()), Optional.empty(),
        Math.max(0, record.attempt()), transitionKey, phase, 1, workerWallMs, declaredWorkerMemoryMb,
        requestPayloadBytes, responsePayloadBytes, status, finishedItemDelta, timestampEpochMs);
    return stepUsageRecorder.recordStep(input)
        .replaceWithVoid()
        .onFailure().recoverWithUni(failure -> {
          LOG.warnf(failure, "Failed to record StepUsageRecord execution=%s tenant=%s",
              record.executionId(), record.tenantId());
          return Uni.createFrom().voidItem();
        });
  }

  private static OptionalInt declaredMemoryMb(
      PipelineTransitionWorker worker,
      ExecutionRecord<Object, Object> record) {
    if (worker instanceof RegisteredRestWorkerTargets registered) {
      return registered.declaredMemoryMb(record);
    }
    return OptionalInt.empty();
  }

  private static StepUsageStatus usageStatusForResult(TransitionResultEnvelope result) {
    if (result == null || result.outcome() == TransitionWorkerOutcome.FAILED) {
      return StepUsageStatus.FAILED;
    }
    return result.outcome() == TransitionWorkerOutcome.WAITING_EXTERNAL
        ? StepUsageStatus.WAITING_EXTERNAL
        : StepUsageStatus.COMPLETED;
  }

  private static StepUsageStatus usageStatusForFailure(Throwable failure) {
    Throwable current = failure;
    while (current != null) {
      if (current instanceof TransitionPayloadTooLargeException) {
        return StepUsageStatus.PAYLOAD_TOO_LARGE;
      }
      if (current instanceof RemoteTransitionOutcomeUnknownException) {
        return StepUsageStatus.TIMED_OUT;
      }
      if (current instanceof ControlPlaneAdmissionException admission) {
        String code = admission.decision().errorCode();
        if (ControlPlaneRejectionCode.THROTTLED_BUDGET_EXCEEDED.equals(code)) {
          return StepUsageStatus.THROTTLED_BUDGET_EXCEEDED;
        }
        if (ControlPlaneRejectionCode.isNonRetryablePerimeterRejection(code)) {
          return StepUsageStatus.RUNAWAY_BOUND_EXCEEDED;
        }
      }
      current = current.getCause();
    }
    return StepUsageStatus.FAILED;
  }

  static Optional<TransitionPayloadTooLargeException> payloadTooLargeException(Throwable failure) {
    Throwable current = failure;
    while (current != null) {
      if (current instanceof TransitionPayloadTooLargeException tooLarge) {
        return Optional.of(tooLarge);
      }
      current = current.getCause();
    }
    return Optional.empty();
  }

  static long payloadTooLargeBytes(Throwable failure) {
    return payloadTooLargeException(failure)
        .map(TransitionPayloadTooLargeException::actualBytes)
        .orElse(0L);
  }

  private static long finishedItemDelta(ClaimedSegment segment, TransitionResultEnvelope result) {
    if (result == null || result.outcome() != TransitionWorkerOutcome.COMPLETED) {
      return 0L;
    }
    if (result.pageCompletion().filter(page -> !page.exhausted()).isPresent()) {
      return 0L;
    }
    if (result.terminalInputPassthrough()) {
      return countTerminalPassthroughItems(segment.record().inputPayload());
    }
    List<?> outputs = result.coordinatorOutputItems();
    if (outputs != null && !outputs.isEmpty()) {
      return outputs.size();
    }
    return segment.record().resultShape() == ExecutionResultShape.SINGLE ? 1L : 0L;
  }

  private static long countTerminalPassthroughItems(Object inputPayload) {
    if (inputPayload == null) {
      return 0L;
    }
    if (inputPayload instanceof ExecutionInputSnapshot snapshot) {
      if (snapshot.shape() == ExecutionInputShape.MULTI && snapshot.payload() instanceof Iterable<?> items) {
        return countIterable(items);
      }
      return snapshot.payload() == null ? 0L : 1L;
    }
    if (inputPayload instanceof Iterable<?> items) {
      return countIterable(items);
    }
    return 1L;
  }

  private static long countIterable(Iterable<?> items) {
    long count = 0L;
    for (Object ignored : items) {
      count++;
    }
    return count;
  }

  private static long measureResponsePayloadBytesStrict(TransitionResultEnvelope result, int cap) {
    if (result == null) {
      return 0L;
    }
    if (result.outputPayloads() != null && !result.outputPayloads().isEmpty()) {
      long total = 0L;
      for (SerializedTransitionPayload item : result.outputPayloads()) {
        if (item != null && item.payload() != null) {
          total += item.payload().getBytes(StandardCharsets.UTF_8).length;
        }
      }
      return total;
    }
    List<?> decoded = result.coordinatorOutputItems();
    if (decoded == null || decoded.isEmpty()) {
      return 0L;
    }
    try {
      return PipelineJson.mapper().writeValueAsBytes(decoded).length;
    } catch (RuntimeException unserializable) {
      var tooLarge = new TransitionPayloadTooLargeException("step-return", cap + 1L, cap);
      tooLarge.initCause(unserializable);
      throw tooLarge;
    }
  }

  private static long estimateResponsePayloadBytes(TransitionResultEnvelope result) {
    if (result == null) {
      return 0L;
    }
    if (result.outputPayloads() != null && !result.outputPayloads().isEmpty()) {
      long total = 0L;
      for (SerializedTransitionPayload item : result.outputPayloads()) {
        if (item != null && item.payload() != null) {
          total += item.payload().getBytes(StandardCharsets.UTF_8).length;
        }
      }
      return total;
    }
    List<?> decoded = result.coordinatorOutputItems();
    if (decoded == null || decoded.isEmpty()) {
      return 0L;
    }
    try {
      return PipelineJson.mapper().writeValueAsBytes(decoded).length;
    } catch (RuntimeException unserializable) {
      long total = 0L;
      for (Object item : decoded) {
        if (item != null) {
          total += String.valueOf(item).getBytes(StandardCharsets.UTF_8).length;
        }
      }
      return total;
    }
  }
}
