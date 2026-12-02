package org.pipelineframework;

import java.util.Objects;
import java.util.Optional;
import java.util.function.Supplier;

import io.smallrye.mutiny.Uni;
import jakarta.ws.rs.NotFoundException;
import org.jboss.logging.Logger;
import org.pipelineframework.awaitable.AwaitCoordinator;
import org.pipelineframework.orchestrator.ControlPlaneAdmissionDecision;
import org.pipelineframework.orchestrator.ControlPlaneAdmissionException;
import org.pipelineframework.orchestrator.ControlPlaneAdmissionOperation;
import org.pipelineframework.orchestrator.ControlPlaneAdmissionPolicy;
import org.pipelineframework.orchestrator.ControlPlaneAdmissionRequest;
import org.pipelineframework.orchestrator.ExecutionCancelResult;
import org.pipelineframework.orchestrator.ExecutionRecord;
import org.pipelineframework.orchestrator.ExecutionStateStore;
import org.pipelineframework.orchestrator.ExecutionStatus;
import org.pipelineframework.orchestrator.OrchestratorMode;
import org.pipelineframework.orchestrator.PipelineOrchestratorConfig;

class QueueAsyncCancelFlow {

  private static final Logger LOG = Logger.getLogger(QueueAsyncCancelFlow.class);

  private final PipelineOrchestratorConfig orchestratorConfig;
  private final ExecutionInputPolicy executionInputPolicy;
  private final ExecutionStateStore executionStateStore;
  private final AwaitCoordinator awaitCoordinator;
  private final ControlPlaneAdmissionPolicy admissionPolicy;
  private final Supplier<String> pipelineId;
  private final Supplier<String> releaseVersion;

  QueueAsyncCancelFlow(
      PipelineOrchestratorConfig orchestratorConfig,
      ExecutionInputPolicy executionInputPolicy,
      ExecutionStateStore executionStateStore,
      AwaitCoordinator awaitCoordinator,
      ControlPlaneAdmissionPolicy admissionPolicy,
      Supplier<String> pipelineId,
      Supplier<String> releaseVersion) {
    this.orchestratorConfig = Objects.requireNonNull(orchestratorConfig, "orchestratorConfig must not be null");
    this.executionInputPolicy = Objects.requireNonNull(executionInputPolicy, "executionInputPolicy must not be null");
    this.executionStateStore = Objects.requireNonNull(executionStateStore, "executionStateStore must not be null");
    this.awaitCoordinator = awaitCoordinator;
    this.admissionPolicy = Objects.requireNonNull(admissionPolicy, "admissionPolicy must not be null");
    this.pipelineId = Objects.requireNonNull(pipelineId, "pipelineId must not be null");
    this.releaseVersion = Objects.requireNonNull(releaseVersion, "releaseVersion must not be null");
  }

  Uni<ExecutionCancelResult> cancel(
      String tenantId,
      String executionId,
      Long expectedVersion,
      String reason) {
    return Uni.createFrom().deferred(() -> {
      if (orchestratorConfig.mode() != OrchestratorMode.QUEUE_ASYNC) {
        return Uni.createFrom().failure(new IllegalStateException(
            "Async queue mode is disabled. Set pipeline.orchestrator.mode=QUEUE_ASYNC."));
      }
      if (executionId == null || executionId.isBlank()) {
        return Uni.createFrom().failure(new IllegalArgumentException("executionId must not be blank"));
      }
      String resolvedTenant = executionInputPolicy.normalizeTenant(tenantId);
      Optional<RuntimeException> admissionFailure = admissionFailure(resolvedTenant, tenantId, executionId);
      if (admissionFailure.isPresent()) {
        return Uni.createFrom().failure(admissionFailure.get());
      }
      long now = System.currentTimeMillis();
      return executionStateStore.getExecution(resolvedTenant, executionId)
          .onItem().transformToUni(optional -> accept(
              resolvedTenant,
              executionId,
              optional,
              expectedVersion,
              reason,
              now));
    });
  }

  private Uni<ExecutionCancelResult> accept(
      String tenantId,
      String executionId,
      Optional<ExecutionRecord<Object, Object>> optional,
      Long expectedVersion,
      String reason,
      long now) {
    if (optional.isEmpty()) {
      return Uni.createFrom().failure(new NotFoundException("Execution not found: " + executionId));
    }
    ExecutionCancelPlan plan = ExecutionCancelPlan.from(optional.get(), expectedVersion, reason);
    if (plan.alreadyCancelled()) {
      return cancelPendingAwaits(
          plan.previous(),
          ExecutionStatus.CANCELLED,
          true,
          plan.normalizedReason(),
          now);
    }
    return executionStateStore.cancelExecution(
            tenantId,
            executionId,
            plan.expectedVersion(),
            plan.normalizedReason(),
            now)
        .onItem().transformToUni(cancelled -> cancelled
            .map(record -> cancelPendingAwaits(
                record,
                plan.previous().status(),
                false,
                plan.normalizedReason(),
                now))
            .orElseGet(() -> executionStateStore.getExecution(tenantId, executionId)
                .onItem().transformToUni(raced -> {
                  if (raced.isPresent() && raced.get().status() == ExecutionStatus.CANCELLED) {
                    ExecutionRecord<Object, Object> current = raced.get();
                    String retainedReason = ExecutionCancelPlan.normalizeReason(
                        current.errorMessage() != null && !current.errorMessage().isBlank()
                            ? current.errorMessage()
                            : plan.normalizedReason());
                    return cancelPendingAwaits(
                        current,
                        ExecutionStatus.CANCELLED,
                        true,
                        retainedReason,
                        now);
                  }
                  return Uni.createFrom().failure(new IllegalStateException(
                      "Execution " + executionId + " changed before cancellation could be admitted"));
                })));
  }

  private Uni<ExecutionCancelResult> cancelPendingAwaits(
      ExecutionRecord<Object, Object> cancelledRecord,
      ExecutionStatus previousStatus,
      boolean alreadyCancelled,
      String reason,
      long now) {
    Uni<Integer> cancelledAwaits = awaitCoordinator == null
        ? Uni.createFrom().item(0)
        : awaitCoordinator.cancelNonTerminalInteractionsForExecution(
            cancelledRecord.tenantId(),
            cancelledRecord.executionId(),
            cancelledRecord.awaitUnitId(),
            reason,
            now);
    return cancelledAwaits.onItem().transform(count -> {
      if (!alreadyCancelled || count > 0) {
        LOG.infof(
            "Cancelled execution tenant=%s executionId=%s previousStatus=%s version=%d alreadyCancelled=%s cancelledAwaits=%d",
            cancelledRecord.tenantId(),
            cancelledRecord.executionId(),
            previousStatus,
            cancelledRecord.version(),
            alreadyCancelled,
            count);
      }
      return new ExecutionCancelResult(
          cancelledRecord.tenantId(),
          cancelledRecord.executionId(),
          previousStatus,
          cancelledRecord.status(),
          cancelledRecord.version(),
          alreadyCancelled,
          count,
          reason);
    });
  }

  private Optional<RuntimeException> admissionFailure(
      String resolvedTenant,
      String originalTenant,
      String executionId) {
    ControlPlaneAdmissionDecision decision = admissionPolicy.admit(new ControlPlaneAdmissionRequest(
        resolvedTenant,
        ControlPlaneAdmissionOperation.CANCEL_EXECUTION,
        pipelineId.get(),
        releaseVersion.get(),
        executionId,
        "api",
        originalTenant != null && !originalTenant.isBlank()));
    return decision.allowed()
        ? Optional.empty()
        : Optional.of(new ControlPlaneAdmissionException(decision));
  }
}
