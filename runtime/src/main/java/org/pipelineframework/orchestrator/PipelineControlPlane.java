package org.pipelineframework.orchestrator;

import org.pipelineframework.awaitable.AwaitInteractionCursor;

import java.util.List;
import java.util.Optional;

import io.smallrye.mutiny.Uni;
import org.pipelineframework.awaitable.AwaitCompletionCommand;
import org.pipelineframework.awaitable.AwaitCompletionResult;
import org.pipelineframework.awaitable.AwaitInteractionRecord;
import org.pipelineframework.AwaitItemContinuationHandler;
import org.pipelineframework.orchestrator.dto.ExecutionStatusDto;
import org.pipelineframework.orchestrator.dto.RunAsyncAcceptedDto;

/**
 * Internal facade for queue-async orchestration ownership.
 */
public interface PipelineControlPlane {

    /**
     * Initializes the local queue-async control plane if queue mode is enabled.
     */
    void initializeQueueMode();

    /** Observes the loaded runtime and its registered Release without changing execution state. */
    default Uni<PipelineRuntimeIdentityObservation> runtimeIdentity(String tenantId) {
        return Uni.createFrom().failure(new UnsupportedOperationException("Runtime identity observation is unsupported"));
    }

    Uni<RunAsyncAcceptedDto> executePipelineAsync(
        Object input,
        String tenantId,
        String idempotencyKey,
        boolean outputStreaming);

    Uni<RunAsyncAcceptedDto> executePipelineAsync(
        Object input,
        String tenantId,
        String idempotencyKey,
        boolean outputStreaming,
        String pipelineId,
        String contractVersion,
        String releaseVersion);

    /** Reads the provider-neutral state and release identity of an admitted execution. */
    Uni<ExecutionSemanticCheckpoint> getExecutionSemanticCheckpoint(String tenantId, String executionId);

    /** Looks up admission by client key. Absence never establishes execution completion. */
    Uni<Optional<ExecutionSemanticCheckpoint>> getExecutionSemanticCheckpointByClientKey(String tenantId, String clientKey);

    /** Looks up a client key within the execution's exact original Release. */
    default Uni<Optional<ExecutionSemanticCheckpoint>> getExecutionSemanticCheckpointByClientKey(
        String tenantId, String clientKey, String pipelineId, String releaseVersion) {
        return Uni.createFrom().failure(new UnsupportedOperationException("Scoped execution checkpoint lookup is unsupported"));
    }

    /** Observes the original native admission timestamp and release pin without submitting work. */
    default Uni<Optional<ExecutionClientAdmission>> getExecutionAdmissionByClientKey(
        String tenantId, String clientKey, String pipelineId, String releaseVersion) {
        return Uni.createFrom().failure(new UnsupportedOperationException("Execution client admission observation is unsupported"));
    }

    Uni<ExecutionStatusDto> getExecutionStatus(String tenantId, String executionId);

    <T> Uni<T> getExecutionResult(String tenantId, String executionId, Class<?> outputType, boolean outputStreaming);

    Uni<Object> getExecutionResultPayload(String tenantId, String executionId);

    /** Reads one successful result through its exact execution and Release pin. */
    default Uni<SerializedTransitionPayload> getExecutionTypedResult(ExecutionSemanticCheckpoint pin) {
        return Uni.createFrom().failure(new UnsupportedOperationException("Typed execution result is unsupported"));
    }

    /**
     * Executes one bounded timeout and due-execution sweep using the configured sweep limit.
     *
     * @param nowEpochMs caller-supplied current time in epoch milliseconds
     * @return the successful timeout and dispatch counts for this sweep
     */
    Uni<CoordinatorSweepResult> sweepOnce(long nowEpochMs);

    /** Runs ordinary due work, dispatching persisted item continuations to their selected original runtime. */
    default Uni<CoordinatorSweepResult> sweepOnce(long nowEpochMs, AwaitItemContinuationDispatcher dispatcher) {
        return Uni.createFrom().failure(new UnsupportedOperationException("Due item continuation dispatch is unsupported"));
    }

    Uni<ExecutionRedriveResult> redriveExecution(
        String tenantId,
        String executionId,
        Long expectedVersion,
        boolean allowFailed,
        String reason);

    default Uni<ExecutionRedriveResult> redriveExecution(
        String tenantId,
        String executionId,
        Long expectedVersion,
        boolean allowFailed,
        ExecutionRedriveIntent intent,
        String reason) {
        if (intent == null || intent == ExecutionRedriveIntent.REPLAY) {
            return redriveExecution(tenantId, executionId, expectedVersion, allowFailed, reason);
        }
        return Uni.createFrom().failure(new UnsupportedOperationException(
            "Pipeline control plane does not support deliberate Command retry redrive"));
    }

    default Uni<ExecutionRedriveResult> redriveExecution(
        String tenantId,
        String executionId,
        Long expectedVersion,
        boolean allowFailed,
        ExecutionRedriveIntent intent,
        String targetCommandId,
        String reason) {
        if (targetCommandId == null || targetCommandId.isBlank()) {
            return redriveExecution(
                tenantId, executionId, expectedVersion, allowFailed, intent, reason);
        }
        return Uni.createFrom().failure(new UnsupportedOperationException(
            "Pipeline control plane does not support targeted Command reissue"));
    }

    /**
     * Cancels a non-terminal execution under optimistic concurrency control.
     *
     * @param tenantId tenant identifier
     * @param executionId execution identifier
     * @param expectedVersion expected execution version
     * @param reason cancellation reason
     * @return cancellation result
     */
    default Uni<ExecutionCancelResult> cancelExecution(
        String tenantId,
        String executionId,
        Long expectedVersion,
        String reason) {
        return Uni.createFrom().failure(new UnsupportedOperationException(
            "Pipeline control plane does not support execution cancellation"));
    }

    Uni<AwaitCompletionResult> completeAwait(AwaitCompletionCommand command);

    /** Explicit trusted human completion, scoped to an original execution and Release. */
    default Uni<AwaitCompletionResult> completeHumanAwait(ExecutionSemanticCheckpoint pin, AwaitCompletionCommand command,
        AwaitItemContinuationHandler itemContinuationHandler) {
        return Uni.createFrom().failure(new UnsupportedOperationException("Human Await completion is unsupported"));
    }

    /** Reads one exact interaction's canonical request and immutable completion classification. */
    default Uni<Optional<AwaitInteractionView>> getAwaitInteractionView(ExecutionSemanticCheckpoint pin, String interactionId) {
        return Uni.createFrom().failure(new UnsupportedOperationException("Scoped Await interaction reads are unsupported"));
    }

    Uni<AwaitCompletionResult> completeAwait(
        AwaitCompletionCommand command,
        AwaitItemContinuationHandler itemContinuationHandler);

    Uni<List<AwaitInteractionRecord>> queryPendingAwaitInteractions(
        String tenantId,
        String assignee,
        String group,
        String stepId,
        int limit);

    /** First native admission/parent-release evidence; absent legacy facts remain UNKNOWN. */
    Uni<AwaitCompletionObservation> getAwaitCompletionObservation(String tenantId, String interactionId);

    /** One bounded OPEN page. No cross-page snapshot or completeness over pre-protocol data is implied. */
    Uni<AwaitCompletionObservationPage> queryAwaitCompletionObservations(
        String tenantId, int limit, Optional<org.pipelineframework.awaitable.AwaitCompletionCursor> cursor);

    /** Reads one provider-neutral Await checkpoint without exposing the backing store schema. */
    Uni<Optional<AwaitSemanticCheckpoint>> getAwaitSemanticCheckpoint(
        String tenantId,
        String interactionId);

    /** Reads an Await checkpoint by its tenant-scoped correlation, with the same admission as an interaction read. */
    default Uni<Optional<AwaitSemanticCheckpoint>> getAwaitSemanticCheckpointByCorrelation(
        String tenantId, String correlationId) {
        return Uni.createFrom().failure(new UnsupportedOperationException("Await checkpoint correlation reads are unavailable"));
    }

    /**
     * Observes the primary interaction or the first bounded page of an itemised current Await unit.
     * Use the cursor overload for itemised units that may span multiple pages.
     * Completion status is preserved: a completed interaction may still have pending consequences.
     * This bounded semantic observation contains no hosting or callback identity.
     */
    Uni<Optional<AwaitSemanticCheckpoint>> getCurrentAwaitSemanticCheckpoint(
        String tenantId, String executionId);

    /**
     * Reads one bounded current-unit page. Carry the returned cursor into the next observation.
     * An empty checkpoint does not imply unit completion, even after cursor exhaustion.
     * When this execution advanced to another unit, a validated prior-unit cursor produces
     * an explicit reset observation. Cross-tenant or unrelated-unit cursors are rejected.
     */
    Uni<AwaitSemanticSelection> getCurrentAwaitSemanticCheckpoint(
        String tenantId, String executionId, Optional<AwaitInteractionCursor> cursor);

    /** Reads bounded provider-neutral Await checkpoints for one TPF execution. */
    Uni<List<AwaitSemanticCheckpoint>> getAwaitSemanticCheckpoints(
        String tenantId,
        String executionId,
        int limit);

    /**
     * Processes one bounded itemized-Await continuation attempt.
     *
     * <p>The caller owns retry timing and repeated invocation.</p>
     */
    Uni<AwaitItemContinuationResult> processAwaitItemContinuation(
        AwaitItemContinuationCommand command);

    Uni<Void> processExecutionWorkItem(ExecutionWorkItem workItem, PipelineTransitionWorker worker);

    Uni<Void> processExecutionWorkItem(
        ExecutionWorkItem workItem,
        PipelineTransitionWorker worker,
        AwaitItemContinuationHandler itemContinuationHandler);

    /**
     * Places or idempotently renews an explicit caller-initiated proactive maintenance hold
     * ({@link org.pipelineframework.runtime.core.resilience.SharedCircuitStatus#HELD}) and returns
     * the authoritative drain-barrier observation.
     */
    default Uni<MaintenanceHoldObservation> placeMaintenanceHold(MaintenanceHoldCommand command) {
        return Uni.createFrom().failure(new UnsupportedOperationException(
            "Pipeline control plane does not support proactive maintenance holds"));
    }

    /**
     * Releases an active proactive maintenance hold idempotently and returns the current observation.
     */
    default Uni<MaintenanceHoldObservation> releaseMaintenanceHold(MaintenanceHoldReleaseCommand command) {
        return Uni.createFrom().failure(new UnsupportedOperationException(
            "Pipeline control plane does not support proactive maintenance holds"));
    }

    /**
     * Observes the authoritative proactive maintenance hold state and in-flight execution drain barrier.
     */
    default Uni<MaintenanceHoldObservation> observeMaintenanceHold(MaintenanceHoldQuery query) {
        return Uni.createFrom().failure(new UnsupportedOperationException(
            "Pipeline control plane does not support proactive maintenance holds"));
    }
}
