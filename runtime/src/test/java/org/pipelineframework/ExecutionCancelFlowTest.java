package org.pipelineframework;

import java.util.List;
import java.util.Map;
import java.util.Optional;

import io.smallrye.mutiny.Uni;
import jakarta.enterprise.inject.Instance;
import org.junit.jupiter.api.Test;
import org.pipelineframework.awaitable.AwaitCoordinator;
import org.pipelineframework.awaitable.AwaitCreateCommand;
import org.pipelineframework.awaitable.AwaitInteractionRecord;
import org.pipelineframework.awaitable.AwaitInteractionStatus;
import org.pipelineframework.awaitable.spi.AwaitInteractionStore;
import org.pipelineframework.awaitable.store.InMemoryAwaitInteractionStore;
import org.pipelineframework.orchestrator.ControlPlaneAdmissionDecision;
import org.pipelineframework.orchestrator.ControlPlaneAdmissionPolicy;
import org.pipelineframework.orchestrator.ExecutionCancelResult;
import org.pipelineframework.orchestrator.ExecutionCreateCommand;
import org.pipelineframework.orchestrator.ExecutionRecord;
import org.pipelineframework.orchestrator.ExecutionRedriveResult;
import org.pipelineframework.orchestrator.ExecutionResultShape;
import org.pipelineframework.orchestrator.ExecutionStatus;
import org.pipelineframework.orchestrator.ExecutionWorkItem;
import org.pipelineframework.orchestrator.InMemoryExecutionStateStore;
import org.pipelineframework.orchestrator.JsonTransitionPayloadCodec;
import org.pipelineframework.orchestrator.OrchestratorMode;
import org.pipelineframework.orchestrator.PipelineOrchestratorConfig;
import org.pipelineframework.orchestrator.WorkDispatcher;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class ExecutionCancelFlowTest {

    @Test
    void cancelsQueuedRunningWaitingExternalAndWaitRetryAndCancelsPendingAwaits() {
        InMemoryExecutionStateStore store = new InMemoryExecutionStateStore();
        InMemoryAwaitInteractionStore awaitStore = new InMemoryAwaitInteractionStore();
        AwaitCoordinator awaitCoordinator = awaitCoordinatorWith(awaitStore);
        QueueAsyncCancelFlow cancelFlow = cancelFlow(store, awaitCoordinator);
        long now = System.currentTimeMillis();

        // 1. QUEUED
        ExecutionRecord<Object, Object> queued = create(store, "exec-queued", now);
        ExecutionCancelResult queuedCancel = cancelFlow.cancel("tenant-1", queued.executionId(), queued.version(),
            "  operator\nrequested\tcancel  ").await().indefinitely();
        assertEquals(ExecutionStatus.QUEUED, queuedCancel.previousStatus());
        assertEquals(ExecutionStatus.CANCELLED, queuedCancel.status());
        assertEquals(queued.version() + 1, queuedCancel.version());
        assertFalse(queuedCancel.alreadyCancelled());
        assertEquals(0, queuedCancel.cancelledAwaits());
        assertEquals("operatorrequestedcancel", queuedCancel.reason());

        // Idempotent repeat cancel returns alreadyCancelled=true without advancing version.
        ExecutionCancelResult repeat = cancelFlow.cancel("tenant-1", queued.executionId(), queued.version(), "retry")
            .await().indefinitely();
        assertTrue(repeat.alreadyCancelled());
        assertEquals(queuedCancel.version(), repeat.version());
        assertEquals(0, repeat.cancelledAwaits());

        // 2. RUNNING + cooperative lease fencing
        ExecutionRecord<Object, Object> running = create(store, "exec-running", now);
        ExecutionRecord<Object, Object> claimed = store.claimLease(
            "tenant-1", running.executionId(), "worker-1", now, 30_000L).await().indefinitely().orElseThrow();
        ExecutionCancelResult runningCancel = cancelFlow.cancel(
            "tenant-1", claimed.executionId(), claimed.version(), "").await().indefinitely();
        assertEquals(ExecutionStatus.RUNNING, runningCancel.previousStatus());
        assertEquals(ExecutionStatus.CANCELLED, runningCancel.status());
        assertEquals("operator", runningCancel.reason());

        // In-flight worker holding old version is fenced across every state mutation.
        assertTrue(store.markSucceeded("tenant-1", claimed.executionId(), claimed.version(), "t1", "out", now + 10)
            .await().indefinitely().isEmpty());
        assertTrue(store.markWaitingExternal(
            "tenant-1", claimed.executionId(), claimed.version(), "t1", "unit-1", 1, now + 10)
            .await().indefinitely().isEmpty());
        assertTrue(store.scheduleRetry(
            "tenant-1", claimed.executionId(), claimed.version(), 1, now + 5000, "t1", "ERR", "msg", now + 10)
            .await().indefinitely().isEmpty());
        assertTrue(store.markTerminalFailure(
            "tenant-1", claimed.executionId(), claimed.version(), ExecutionStatus.FAILED, "t1", "ERR", "msg", now + 10)
            .await().indefinitely().isEmpty());
        assertTrue(store.renewLease("tenant-1", claimed.executionId(), claimed.version(), "worker-1", now + 10, 30_000L)
            .await().indefinitely().isEmpty());
        assertTrue(store.claimLease("tenant-1", claimed.executionId(), "worker-2", now + 60_000L, 30_000L)
            .await().indefinitely().isEmpty());
        assertTrue(store.findDueExecutions(now + 60_000L, 100).await().indefinitely().stream()
            .noneMatch(record -> record.executionId().equals(claimed.executionId())));

        // 3. WAITING_EXTERNAL with two pending Await interactions
        ExecutionRecord<Object, Object> waitingBase = create(store, "exec-waiting", now);
        ExecutionRecord<Object, Object> waitingClaimed = store.claimLease(
            "tenant-1", waitingBase.executionId(), "worker-1", now, 30_000L).await().indefinitely().orElseThrow();
        String awaitUnitId = new org.pipelineframework.awaitable.AwaitUnitOccurrence(
            "tenant-1", waitingClaimed.executionId(), waitingClaimed.executionId(), "step-review", 1,
            waitingClaimed.awaitOccurrenceCause().orElseThrow()).unitId();
        ExecutionRecord<Object, Object> waiting = store.markWaitingExternal(
            "tenant-1", waitingClaimed.executionId(), waitingClaimed.version(), "t-wait", awaitUnitId, 1, now + 1)
            .await().indefinitely().orElseThrow();
        AwaitInteractionRecord await1 = createAwait(awaitStore, waiting.executionId(), awaitUnitId, "corr-1", now);
        AwaitInteractionRecord await2 = createAwait(awaitStore, waiting.executionId(), awaitUnitId, "corr-2", now);

        ExecutionCancelResult waitingCancel = cancelFlow.cancel(
            "tenant-1", waiting.executionId(), waiting.version(), "user aborted wait").await().indefinitely();
        assertEquals(ExecutionStatus.WAITING_EXTERNAL, waitingCancel.previousStatus());
        assertEquals(ExecutionStatus.CANCELLED, waitingCancel.status());
        assertEquals(2, waitingCancel.cancelledAwaits());
        assertEquals(AwaitInteractionStatus.CANCELLED,
            awaitStore.get("tenant-1", await1.interactionId()).await().indefinitely().orElseThrow().status());
        assertEquals(AwaitInteractionStatus.CANCELLED,
            awaitStore.get("tenant-1", await2.interactionId()).await().indefinitely().orElseThrow().status());
        // Late await completion cannot reopen the cancelled execution, and await release acknowledgement is recorded.
        assertTrue(store.markAwaitCompleted("tenant-1", waiting.executionId(), awaitUnitId, 2, now + 100)
            .await().indefinitely().isEmpty());
        assertTrue(store.getAwaitUnitReleaseAcknowledgement("tenant-1", waiting.executionId(), awaitUnitId)
            .await().indefinitely().isPresent());

        // Idempotent replay of cancel still cleans up any straggling non-terminal await interaction.
        AwaitInteractionRecord straggler = createAwait(awaitStore, waiting.executionId(), awaitUnitId, "corr-3", now + 10);
        ExecutionCancelResult replayWithCleanup = cancelFlow.cancel(
            "tenant-1", waiting.executionId(), waiting.version(), "retry cleanup").await().indefinitely();
        assertTrue(replayWithCleanup.alreadyCancelled());
        assertEquals(waitingCancel.version(), replayWithCleanup.version());
        assertEquals("user aborted wait", replayWithCleanup.reason());
        assertEquals(1, replayWithCleanup.cancelledAwaits());
        assertEquals(AwaitInteractionStatus.CANCELLED,
            awaitStore.get("tenant-1", straggler.interactionId()).await().indefinitely().orElseThrow().status());

        // 4. WAIT_RETRY
        ExecutionRecord<Object, Object> retryBase = create(store, "exec-retry", now);
        ExecutionRecord<Object, Object> retryClaimed = store.claimLease(
            "tenant-1", retryBase.executionId(), "worker-1", now, 30_000L).await().indefinitely().orElseThrow();
        ExecutionRecord<Object, Object> waitRetry = store.scheduleRetry(
            "tenant-1", retryClaimed.executionId(), retryClaimed.version(), 1, now + 10_000L, "t-r", "ERR", "retry", now + 1)
            .await().indefinitely().orElseThrow();
        ExecutionCancelResult retryCancel = cancelFlow.cancel(
            "tenant-1", waitRetry.executionId(), waitRetry.version(), "stop retry").await().indefinitely();
        assertEquals(ExecutionStatus.WAIT_RETRY, retryCancel.previousStatus());
        assertEquals(ExecutionStatus.CANCELLED, retryCancel.status());
    }

    @Test
    void rejectsTerminalAndAmbiguousStatusesAndVersionMismatch() {
        InMemoryExecutionStateStore store = new InMemoryExecutionStateStore();
        QueueAsyncCancelFlow cancelFlow = cancelFlow(store, null);
        long now = System.currentTimeMillis();

        // Version mismatch
        ExecutionRecord<Object, Object> queued = create(store, "exec-version", now);
        assertThrows(IllegalStateException.class, () ->
            cancelFlow.cancel("tenant-1", queued.executionId(), queued.version() + 99, "cancel").await().indefinitely());
        assertThrows(IllegalArgumentException.class, () ->
            cancelFlow.cancel("tenant-1", queued.executionId(), null, "cancel").await().indefinitely());

        // SUCCEEDED
        ExecutionRecord<Object, Object> succeeded = create(store, "exec-succeeded", now);
        ExecutionRecord<Object, Object> done = store.markSucceeded(
            "tenant-1", succeeded.executionId(), succeeded.version(), "t-ok", "result", now + 1)
            .await().indefinitely().orElseThrow();
        assertThrows(IllegalStateException.class, () ->
            cancelFlow.cancel("tenant-1", done.executionId(), done.version(), "cancel").await().indefinitely());

        // FAILED
        ExecutionRecord<Object, Object> failedBase = create(store, "exec-failed", now);
        ExecutionRecord<Object, Object> failed = store.markTerminalFailure(
            "tenant-1", failedBase.executionId(), failedBase.version(), ExecutionStatus.FAILED, "t-f", "ERR", "boom", now + 1)
            .await().indefinitely().orElseThrow();
        assertThrows(IllegalStateException.class, () ->
            cancelFlow.cancel("tenant-1", failed.executionId(), failed.version(), "cancel").await().indefinitely());

        // DLQ
        ExecutionRecord<Object, Object> dlqBase = create(store, "exec-dlq", now);
        ExecutionRecord<Object, Object> dlq = store.markTerminalFailure(
            "tenant-1", dlqBase.executionId(), dlqBase.version(), ExecutionStatus.DLQ, "t-d", "ERR", "dlq", now + 1)
            .await().indefinitely().orElseThrow();
        assertThrows(IllegalStateException.class, () ->
            cancelFlow.cancel("tenant-1", dlq.executionId(), dlq.version(), "cancel").await().indefinitely());

        // REMOTE_OUTCOME_UNKNOWN
        ExecutionRecord<Object, Object> unknownBase = create(store, "exec-unknown", now);
        ExecutionRecord<Object, Object> unknown = store.markRemoteOutcomeUnknown(
            "tenant-1", unknownBase.executionId(), unknownBase.version(), "t-u", "TIMEOUT", "uncertain", now + 1)
            .await().indefinitely().orElseThrow();
        assertThrows(IllegalStateException.class, () ->
            cancelFlow.cancel("tenant-1", unknown.executionId(), unknown.version(), "cancel").await().indefinitely());

        // Reason truncation to 160 chars
        String longReason = "r".repeat(250);
        assertEquals(160, ExecutionCancelPlan.normalizeReason(longReason).length());
    }

    @Test
    void redriveToSucceededMaintainsConsistentStatusAndResultReads() {
        InMemoryExecutionStateStore store = new InMemoryExecutionStateStore();
        PipelineOrchestratorConfig config = queueAsyncConfig();
        ExecutionInputPolicy inputPolicy = new ExecutionInputPolicy();
        ControlPlaneAdmissionPolicy allowAll = request -> ControlPlaneAdmissionDecision.allow();
        WorkDispatcher dispatcher = new WorkDispatcher() {
            @Override
            public Uni<Void> enqueueNow(ExecutionWorkItem item) {
                return Uni.createFrom().voidItem();
            }

            @Override
            public Uni<Void> enqueueDelayed(ExecutionWorkItem item, java.time.Duration delay) {
                return Uni.createFrom().voidItem();
            }
        };
        QueueAsyncRedriveFlow redriveFlow = new QueueAsyncRedriveFlow(
            config, inputPolicy, store, dispatcher, allowAll, () -> "pipeline-1", () -> "release-1");
        ExecutionReadModel readModel = new ExecutionReadModel(
            config, inputPolicy, store, new AwaitCoordinator(), allowAll, () -> "pipeline-1", () -> "release-1",
            JsonTransitionPayloadCodec::new);

        long now = System.currentTimeMillis();
        ExecutionRecord<Object, Object> created = create(store, "exec-redrive-obs-v5", now);
        ExecutionRecord<Object, Object> dlq = store.markTerminalFailure(
            "tenant-1", created.executionId(), created.version(), ExecutionStatus.DLQ, "t-fail", "ERR", "transient", now + 1)
            .await().indefinitely().orElseThrow();

        ExecutionRedriveResult redriven = redriveFlow.redrive(
            "tenant-1", dlq.executionId(), dlq.version(), true, "retry after fix").await().indefinitely();
        assertEquals(ExecutionStatus.QUEUED, redriven.status());
        assertEquals(ExecutionStatus.QUEUED,
            readModel.getExecutionStatus("tenant-1", dlq.executionId()).await().indefinitely().status());

        long claimNow = Math.max(now + 10, System.currentTimeMillis());
        ExecutionRecord<Object, Object> claimed = store.claimLease(
            "tenant-1", dlq.executionId(), "worker-2", claimNow, 30_000L).await().indefinitely().orElseThrow();
        store.markSucceeded(
            "tenant-1", claimed.executionId(), claimed.version(), "t-ok", List.of("recovered-output"), claimNow + 10)
            .await().indefinitely().orElseThrow();

        var statusDto = readModel.getExecutionStatus("tenant-1", dlq.executionId()).await().indefinitely();
        assertEquals(ExecutionStatus.SUCCEEDED, statusDto.status());
        assertEquals("recovered-output",
            readModel.getExecutionResult("tenant-1", dlq.executionId(), String.class, false).await().indefinitely());
        assertEquals(ExecutionStatus.SUCCEEDED,
            readModel.getExecutionSemanticCheckpoint("tenant-1", dlq.executionId()).await().indefinitely().status());
    }

    private static ExecutionRecord<Object, Object> create(
        InMemoryExecutionStateStore store, String key, long now
    ) {
        return store.createOrGetExecution(new ExecutionCreateCommand(
            "tenant-1", key, "payload", ExecutionResultShape.SINGLE, now, now / 1000 + 3600))
            .await().indefinitely().record();
    }

    private static AwaitInteractionRecord createAwait(
        InMemoryAwaitInteractionStore awaitStore, String executionId, String unitId, String correlationId, long now
    ) {
        return awaitStore.createOrGet(new AwaitCreateCommand(
            "tenant-1",
            executionId,
            "step-review",
            1,
            "java.lang.String",
            "cause-" + correlationId,
            "idemp-" + correlationId,
            correlationId,
            "req",
            "assignee-1",
            "group-1",
            "interaction-api",
            unitId,
            null,
            now,
            now + 60_000L,
            now / 1000 + 3600))
            .await().indefinitely().record();
    }

    @SuppressWarnings("unchecked")
    private static AwaitCoordinator awaitCoordinatorWith(AwaitInteractionStore store) {
        AwaitCoordinator coordinator = new AwaitCoordinator();
        Instance<AwaitInteractionStore> instance = mock(Instance.class);
        when(instance.stream()).thenAnswer(ignored -> java.util.stream.Stream.of(store));
        try {
            var field = AwaitCoordinator.class.getDeclaredField("interactionStores");
            field.setAccessible(true);
            field.set(coordinator, instance);
        } catch (ReflectiveOperationException e) {
            throw new IllegalStateException(e);
        }
        return coordinator;
    }

    private static QueueAsyncCancelFlow cancelFlow(
        InMemoryExecutionStateStore store,
        AwaitCoordinator awaitCoordinator
    ) {
        return new QueueAsyncCancelFlow(
            queueAsyncConfig(),
            new ExecutionInputPolicy(),
            store,
            awaitCoordinator,
            request -> ControlPlaneAdmissionDecision.allow(),
            () -> "pipeline-1",
            () -> "release-1");
    }

    private static PipelineOrchestratorConfig queueAsyncConfig() {
        PipelineOrchestratorConfig config = mock(PipelineOrchestratorConfig.class);
        when(config.mode()).thenReturn(OrchestratorMode.QUEUE_ASYNC);
        return config;
    }
}
