package org.pipelineframework;

import org.pipelineframework.orchestrator.AwaitSemanticSelection;

import org.pipelineframework.awaitable.AwaitInteractionCursor;

import java.util.List;
import java.util.Optional;

import jakarta.annotation.PostConstruct;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;

import io.smallrye.mutiny.Uni;
import org.pipelineframework.awaitable.AwaitCompletionCommand;
import org.pipelineframework.awaitable.AwaitCompletionResult;
import org.pipelineframework.awaitable.AwaitInteractionRecord;
import org.pipelineframework.orchestrator.CoordinatorSweepResult;
import org.pipelineframework.orchestrator.AwaitItemContinuationCommand;
import org.pipelineframework.orchestrator.AwaitItemContinuationResult;
import org.pipelineframework.orchestrator.AwaitSemanticCheckpoint;
import org.pipelineframework.orchestrator.ExecutionSemanticCheckpoint;
import org.pipelineframework.orchestrator.ExecutionClientAdmission;
import org.pipelineframework.orchestrator.ExecutionWorkItem;
import org.pipelineframework.orchestrator.ExecutionCancelResult;
import org.pipelineframework.orchestrator.ExecutionRedriveResult;
import org.pipelineframework.orchestrator.ExecutionRedriveIntent;
import org.pipelineframework.orchestrator.MaintenanceHoldCommand;
import org.pipelineframework.orchestrator.MaintenanceHoldObservation;
import org.pipelineframework.orchestrator.MaintenanceHoldQuery;
import org.pipelineframework.orchestrator.MaintenanceHoldReleaseCommand;
import org.pipelineframework.orchestrator.PipelineControlPlane;
import org.pipelineframework.orchestrator.PipelineRuntimeIdentityObservation;
import org.pipelineframework.orchestrator.PipelineTransitionWorker;
import org.pipelineframework.orchestrator.dto.ExecutionStatusDto;
import org.pipelineframework.orchestrator.dto.RunAsyncAcceptedDto;
import org.pipelineframework.orchestrator.SerializedTransitionPayload;

/**
 * Local in-process control-plane facade backed by the queue async coordinator.
 */
@ApplicationScoped
public class LocalPipelineControlPlane implements PipelineControlPlane {

    @Inject
    QueueAsyncCoordinator queueAsyncCoordinator;

    @Inject
    PipelineExecutionService pipelineExecutionService;

    /** Strict native admission capability; file and custom state providers are unsupported before effects. */
    public org.pipelineframework.orchestrator.NativeExecutionAdmissionStore nativeAdmissionStore() {
        return queueAsyncCoordinator.nativeAdmissionStore();
    }

    public Uni<org.pipelineframework.orchestrator.ExecutionAdmissionResult> admitExecution(Object input,
        org.pipelineframework.orchestrator.ExecutionAdmissionIntent intent,
        org.pipelineframework.orchestrator.release.PipelineReleaseEvidence evidence) {
        return queueAsyncCoordinator.admitExecution(input, intent, evidence);
    }

    @PostConstruct
    void initialize() {
        initializeQueueMode();
    }

    @Override
    public void initializeQueueMode() {
        queueAsyncCoordinator.initializeQueueMode();
    }

    @Override
    public Uni<RunAsyncAcceptedDto> executePipelineAsync(
        Object input,
        String tenantId,
        String idempotencyKey,
        boolean outputStreaming) {
        return queueAsyncCoordinator.executePipelineAsync(input, tenantId, idempotencyKey, outputStreaming);
    }

    @Override
    public Uni<RunAsyncAcceptedDto> executePipelineAsync(
        Object input,
        String tenantId,
        String idempotencyKey,
        boolean outputStreaming,
        String pipelineId,
        String contractVersion,
        String releaseVersion) {
        return queueAsyncCoordinator.executePipelineAsync(
            input,
            tenantId,
            idempotencyKey,
            outputStreaming,
            pipelineId,
            contractVersion,
            releaseVersion);
    }

    @Override
    public Uni<org.pipelineframework.orchestrator.ExecutionSemanticCheckpoint> getExecutionSemanticCheckpoint(
        String tenantId, String executionId) {
        return queueAsyncCoordinator.getExecutionSemanticCheckpoint(tenantId, executionId);
    }

    @Override
    public Uni<Optional<org.pipelineframework.orchestrator.ExecutionSemanticCheckpoint>> getExecutionSemanticCheckpointByClientKey(
        String tenantId, String clientKey) {
        return queueAsyncCoordinator.getExecutionSemanticCheckpointByClientKey(tenantId, clientKey);
    }

    @Override
    public Uni<Optional<org.pipelineframework.orchestrator.ExecutionSemanticCheckpoint>> getExecutionSemanticCheckpointByClientKey(
        String tenantId, String clientKey, String pipelineId, String releaseVersion) {
        return queueAsyncCoordinator.getExecutionSemanticCheckpointByClientKey(tenantId, clientKey, pipelineId, releaseVersion);
    }

    @Override
    public Uni<Optional<ExecutionClientAdmission>> getExecutionAdmissionByClientKey(
        String tenantId, String clientKey, String pipelineId, String releaseVersion) {
        return queueAsyncCoordinator.getExecutionAdmissionByClientKey(tenantId, clientKey, pipelineId, releaseVersion);
    }

    @Override
    public Uni<ExecutionStatusDto> getExecutionStatus(String tenantId, String executionId) {
        return queueAsyncCoordinator.getExecutionStatus(tenantId, executionId);
    }

    @Override
    public Uni<SerializedTransitionPayload> getExecutionTypedResult(ExecutionSemanticCheckpoint pin) {
        return queueAsyncCoordinator.getExecutionTypedResult(pin);
    }

    @Override
    public <T> Uni<T> getExecutionResult(String tenantId, String executionId, Class<?> outputType, boolean outputStreaming) {
        return queueAsyncCoordinator.getExecutionResult(tenantId, executionId, outputType, outputStreaming);
    }

    @Override
    public Uni<Object> getExecutionResultPayload(String tenantId, String executionId) {
        return queueAsyncCoordinator.getExecutionResultPayload(tenantId, executionId);
    }

    /** Reads the runtime identity only after the generated pipeline passes startup health checks. */
    @Override
    public Uni<PipelineRuntimeIdentityObservation> runtimeIdentity(String tenantId) {
        return Uni.createFrom().deferred(() -> {
            if (pipelineExecutionService.getStartupHealthState() != PipelineExecutionService.StartupHealthState.HEALTHY) {
                return Uni.createFrom().failure(new IllegalStateException("Runtime startup validation has not passed"));
            }
            return queueAsyncCoordinator.runtimeIdentity(tenantId, pipelineExecutionService.loadPipelineSteps().size());
        });
    }


    @Override
    public Uni<CoordinatorSweepResult> sweepOnce(long nowEpochMs) {
        return queueAsyncCoordinator.sweepOnce(
            nowEpochMs,
            pipelineExecutionService.awaitItemContinuationHandlerForControlPlane());
    }

    @Override
    public Uni<CoordinatorSweepResult> sweepOnce(long nowEpochMs,
        org.pipelineframework.orchestrator.AwaitItemContinuationDispatcher dispatcher) {
        return queueAsyncCoordinator.sweepOnce(nowEpochMs, java.util.Objects.requireNonNull(dispatcher, "dispatcher"));
    }

    @Override
    public Uni<ExecutionRedriveResult> redriveExecution(
        String tenantId,
        String executionId,
        Long expectedVersion,
        boolean allowFailed,
        String reason) {
        return queueAsyncCoordinator.redriveExecution(tenantId, executionId, expectedVersion, allowFailed, reason);
    }

    @Override
    public Uni<ExecutionRedriveResult> redriveExecution(
        String tenantId,
        String executionId,
        Long expectedVersion,
        boolean allowFailed,
        ExecutionRedriveIntent intent,
        String reason) {
        return queueAsyncCoordinator.redriveExecution(
            tenantId, executionId, expectedVersion, allowFailed, intent, reason);
    }

    @Override
    public Uni<ExecutionRedriveResult> redriveExecution(
        String tenantId,
        String executionId,
        Long expectedVersion,
        boolean allowFailed,
        ExecutionRedriveIntent intent,
        String targetCommandId,
        String reason) {
        return queueAsyncCoordinator.redriveExecution(
            tenantId, executionId, expectedVersion, allowFailed, intent, targetCommandId, reason);
    }

    @Override
    public Uni<ExecutionCancelResult> cancelExecution(
        String tenantId,
        String executionId,
        Long expectedVersion,
        String reason) {
        return queueAsyncCoordinator.cancelExecution(tenantId, executionId, expectedVersion, reason);
    }

    @Override
    public Uni<AwaitCompletionResult> completeAwait(AwaitCompletionCommand command) {
        return queueAsyncCoordinator.completeAwait(command);
    }

    @Override
    public Uni<AwaitCompletionResult> completeHumanAwait(org.pipelineframework.orchestrator.ExecutionSemanticCheckpoint pin,
        AwaitCompletionCommand command, AwaitItemContinuationHandler itemContinuationHandler) {
        return queueAsyncCoordinator.completeHumanAwait(pin, command, itemContinuationHandler);
    }

    @Override
    public Uni<Optional<org.pipelineframework.orchestrator.AwaitInteractionView>> getAwaitInteractionView(
        org.pipelineframework.orchestrator.ExecutionSemanticCheckpoint pin, String interactionId) {
        return queueAsyncCoordinator.getAwaitInteractionView(pin, interactionId);
    }

    @Override
    public Uni<AwaitCompletionResult> completeAwait(
        AwaitCompletionCommand command,
        AwaitItemContinuationHandler itemContinuationHandler) {
        return queueAsyncCoordinator.completeAwait(command, itemContinuationHandler);
    }

    @Override
    public Uni<List<AwaitInteractionRecord>> queryPendingAwaitInteractions(
        String tenantId,
        String assignee,
        String group,
        String stepId,
        int limit) {
        return queueAsyncCoordinator.queryPendingAwaitInteractions(tenantId, assignee, group, stepId, limit);
    }

    @Override
    public Uni<org.pipelineframework.orchestrator.AwaitCompletionObservation> getAwaitCompletionObservation(
        String tenantId, String interactionId) {
        return queueAsyncCoordinator.getAwaitCompletionObservation(tenantId, interactionId);
    }

    @Override
    public Uni<org.pipelineframework.orchestrator.AwaitCompletionObservationPage> queryAwaitCompletionObservations(
        String tenantId, int limit, Optional<org.pipelineframework.awaitable.AwaitCompletionCursor> cursor) {
        return queueAsyncCoordinator.queryAwaitCompletionObservations(tenantId, limit, cursor);
    }

    @Override
    public Uni<Optional<AwaitSemanticCheckpoint>> getAwaitSemanticCheckpoint(
        String tenantId,
        String interactionId) {
        return queueAsyncCoordinator.getAwaitSemanticCheckpoint(tenantId, interactionId);
    }

    @Override
    public Uni<Optional<AwaitSemanticCheckpoint>> getAwaitSemanticCheckpointByCorrelation(
        String tenantId, String correlationId) {
        return queueAsyncCoordinator.getAwaitSemanticCheckpointByCorrelation(tenantId, correlationId);
    }

    @Override
    public Uni<Optional<AwaitSemanticCheckpoint>> getCurrentAwaitSemanticCheckpoint(
        String tenantId, String executionId) {
        return queueAsyncCoordinator.getCurrentAwaitSemanticCheckpoint(tenantId, executionId);
    }

    @Override
    public Uni<AwaitSemanticSelection> getCurrentAwaitSemanticCheckpoint(
        String tenantId, String executionId, Optional<AwaitInteractionCursor> cursor) {
        return queueAsyncCoordinator.getCurrentAwaitSemanticCheckpoint(tenantId, executionId, cursor);
    }

    @Override
    public Uni<List<AwaitSemanticCheckpoint>> getAwaitSemanticCheckpoints(
        String tenantId,
        String executionId,
        int limit) {
        return queueAsyncCoordinator.getAwaitSemanticCheckpoints(tenantId, executionId, limit);
    }

    @Override
    public Uni<AwaitItemContinuationResult> processAwaitItemContinuation(
        AwaitItemContinuationCommand command) {
        return queueAsyncCoordinator.processAwaitItemContinuation(
            command,
            pipelineExecutionService.awaitItemContinuationHandlerForControlPlane());
    }

    @Override
    public Uni<Void> processExecutionWorkItem(ExecutionWorkItem workItem, PipelineTransitionWorker worker) {
        return queueAsyncCoordinator.processExecutionWorkItem(workItem, worker);
    }

    @Override
    public Uni<Void> processExecutionWorkItem(
        ExecutionWorkItem workItem,
        PipelineTransitionWorker worker,
        AwaitItemContinuationHandler itemContinuationHandler) {
        return queueAsyncCoordinator.processExecutionWorkItem(workItem, worker, itemContinuationHandler);
    }

    @Override
    public Uni<MaintenanceHoldObservation> placeMaintenanceHold(MaintenanceHoldCommand command) {
        return queueAsyncCoordinator.readyMaintenanceHoldFlow().chain(flow -> flow.placeMaintenanceHold(command));
    }

    @Override
    public Uni<MaintenanceHoldObservation> releaseMaintenanceHold(MaintenanceHoldReleaseCommand command) {
        return queueAsyncCoordinator.readyMaintenanceHoldFlow().chain(flow -> flow.releaseMaintenanceHold(command));
    }

    @Override
    public Uni<MaintenanceHoldObservation> observeMaintenanceHold(MaintenanceHoldQuery query) {
        return queueAsyncCoordinator.readyMaintenanceHoldFlow().chain(flow -> flow.observeMaintenanceHold(query));
    }
}
