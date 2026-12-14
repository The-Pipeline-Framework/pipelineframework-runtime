package org.pipelineframework;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;

import io.smallrye.mutiny.Uni;
import org.junit.jupiter.api.Test;
import org.pipelineframework.awaitable.AwaitCoordinator;
import org.pipelineframework.awaitable.AwaitInteractionRecord;
import org.pipelineframework.awaitable.AwaitInteractionStatus;
import org.pipelineframework.awaitable.AwaitUnitOccurrence;
import org.pipelineframework.awaitable.AwaitUnitRecord;
import org.pipelineframework.awaitable.AwaitUnitStatus;
import org.pipelineframework.orchestrator.AwaitItemContinuationCommand;
import org.pipelineframework.orchestrator.AwaitItemContinuationDisposition;
import org.pipelineframework.orchestrator.AwaitItemContinuationResult;
import org.pipelineframework.orchestrator.ControlPlaneAdmissionDecision;
import org.pipelineframework.orchestrator.ControlPlaneAdmissionPolicy;
import org.pipelineframework.orchestrator.ControlPlaneAdmissionRequest;
import org.pipelineframework.orchestrator.ControlPlaneRejectionCode;
import org.pipelineframework.orchestrator.ControlPlaneTransitionAdmission;
import org.pipelineframework.orchestrator.CoordinatorStepUsageRecorder;
import org.pipelineframework.orchestrator.DeadLetterPublisher;
import org.pipelineframework.orchestrator.ExecutionCreateCommand;
import org.pipelineframework.orchestrator.ExecutionRecord;
import org.pipelineframework.orchestrator.ExecutionRedriveIntent;
import org.pipelineframework.orchestrator.ExecutionResultShape;
import org.pipelineframework.orchestrator.ExecutionStateStore;
import org.pipelineframework.orchestrator.ExecutionStatus;
import org.pipelineframework.orchestrator.InMemoryExecutionStateStore;
import org.pipelineframework.orchestrator.InMemoryTenantUsageStore;
import org.pipelineframework.orchestrator.JsonTransitionPayloadCodec;
import org.pipelineframework.orchestrator.NoopStepUsageSink;
import org.pipelineframework.orchestrator.PipelineOrchestratorConfig;
import org.pipelineframework.orchestrator.SerializedTransitionPayload;
import org.pipelineframework.orchestrator.TenantBudgetPolicy;
import org.pipelineframework.orchestrator.TenantBudgetPolicyProvider;
import org.pipelineframework.orchestrator.TransitionCommandEnvelope;
import org.pipelineframework.orchestrator.TransitionPayloadTooLargeException;
import org.pipelineframework.orchestrator.TransitionResultEnvelope;
import org.pipelineframework.orchestrator.TransitionWireResult;
import org.pipelineframework.orchestrator.TransitionWorkerExecutor;
import org.pipelineframework.orchestrator.TransitionWorkerOutcome;
import org.pipelineframework.orchestrator.WorkDispatcher;
import org.pipelineframework.orchestrator.controlplane.InMemoryControlPlaneJournal;
import org.pipelineframework.orchestrator.controlplane.SegmentBoundaryLedger;

class MultiTenantFailureAndItemContinuationTest {

  private static final Clock FIXED_CLOCK =
      Clock.fixed(Instant.parse("2026-12-14T12:00:00Z"), ZoneOffset.UTC);

  @Test
  void exhaustedRegionalRetriesSettleWithoutQueryingTenantPolicy() {
    PipelineOrchestratorConfig config = mock(PipelineOrchestratorConfig.class);
    when(config.maxRetries()).thenReturn(1);

    CoordinatorStepUsageRecorder failingRecorder = mock(CoordinatorStepUsageRecorder.class);
    when(failingRecorder.effectiveMaxRetriesPerStepAsync(anyString(), anyInt()))
        .thenReturn(Uni.createFrom().failure(new IllegalStateException("policy lookup must not run")));

    ExecutionFailureHandler handler = new ExecutionFailureHandler();
    handler.orchestratorConfig = config;
    handler.stepUsageRecorder = failingRecorder;
    handler.segmentBoundaryLedger = new SegmentBoundaryLedger(new InMemoryControlPlaneJournal());

    ExecutionRecord<Object, Object> record = new ExecutionRecord<>(
        "tenant-1", "exec-reg", "key-reg", ExecutionResultShape.SINGLE, ExecutionStatus.RUNNING,
        2L, 0, 1, "worker-1", 10_000L, 0L, "tk-1", "in", null, null, null, null,
        1L, 2L, 999_999L);

    ExecutionStateStore stateStore = mock(ExecutionStateStore.class);
    when(stateStore.markTerminalFailure(any(), any(), anyLong(), any(), any(), any(), any(), anyLong()))
        .thenReturn(Uni.createFrom().item(Optional.empty()));
    when(stateStore.markTerminalFailure(any(), any(), anyLong(), any(), any(), any(), any(),
        anyInt(), any(), anyLong())).thenReturn(Uni.createFrom().item(Optional.empty()));
    WorkDispatcher workDispatcher = mock(WorkDispatcher.class);
    DeadLetterPublisher dlq = mock(DeadLetterPublisher.class);
    when(dlq.publish(any())).thenReturn(Uni.createFrom().voidItem());

    handler.handleExecutionFailure(record, "tk-1", new RuntimeException("transient"), stateStore, workDispatcher, dlq)
        .await().indefinitely();

    verify(failingRecorder, never()).effectiveMaxRetriesPerStepAsync(anyString(), anyInt());
    verify(stateStore).markTerminalFailure(any(), any(), anyLong(), any(), any(), any(), any(), anyLong());
  }

  @Test
  void stepScopedRetryAllowanceDoesNotConsumeNextStepAllowanceAcrossAwait() {
    PipelineOrchestratorConfig config = mock(PipelineOrchestratorConfig.class);
    when(config.maxRetries()).thenReturn(5);

    TenantBudgetPolicy policy = TenantBudgetPolicy.builder("tenant-1").maxRetriesPerStep(1).build();
    TenantBudgetPolicyProvider provider = (t, s) -> Uni.createFrom().item(policy);
    CoordinatorStepUsageRecorder recorder = new CoordinatorStepUsageRecorder(
        null, provider, new InMemoryTenantUsageStore(), new NoopStepUsageSink(), FIXED_CLOCK);

    InMemoryControlPlaneJournal journal = new InMemoryControlPlaneJournal();
    SegmentBoundaryLedger ledger = new SegmentBoundaryLedger(journal);
    InMemoryExecutionStateStore stateStore = new InMemoryExecutionStateStore();

    ExecutionFailureHandler handler = new ExecutionFailureHandler();
    handler.orchestratorConfig = config;
    handler.stepUsageRecorder = recorder;
    handler.segmentBoundaryLedger = ledger;

    long now = System.currentTimeMillis();
    long ttl = now / 1000L + 3_600L;
    var created = stateStore.createOrGetExecution(
        new ExecutionCreateCommand("tenant-1", "k-step-retry", "in", ExecutionResultShape.SINGLE, now, ttl))
        .await().indefinitely().record();
    // Simulate step 0 consumed 1 retry before completing into Await
    var step0Retried = stateStore.scheduleRetry(
        "tenant-1", created.executionId(), created.version(), 1, now, "tk-0", "Err", "msg", now)
        .await().indefinitely().orElseThrow();
    var step0Claimed = stateStore.claimLease("tenant-1", step0Retried.executionId(), "w1", now, 5_000L)
        .await().indefinitely().orElseThrow();
    String unitId = new AwaitUnitOccurrence(
        "tenant-1", step0Claimed.executionId(), step0Claimed.executionId(), "AwaitStep", 0,
        step0Claimed.awaitOccurrenceCause().orElseThrow()).unitId();
    stateStore.markWaitingExternal("tenant-1", step0Claimed.executionId(), step0Claimed.version(),
        "tk-await", unitId, 0, now + 1).await().indefinitely().orElseThrow();
    var step2Queued = stateStore.markAwaitCompleted("tenant-1", step0Claimed.executionId(), unitId, 2, now + 2)
        .await().indefinitely().orElseThrow();
    var step2Running = stateStore.claimLease("tenant-1", step2Queued.executionId(), "w1", now + 2, 5_000L)
        .await().indefinitely().orElseThrow();
    assertEquals(1, step2Running.attempt()); // Execution-wide attempt preserved across await

    // Verify step-local retry allowance still enforces limit cleanly even with no SegmentBoundaryLedger facts
    ledger = new SegmentBoundaryLedger(new InMemoryControlPlaneJournal());
    handler.segmentBoundaryLedger = ledger;

    WorkDispatcher workDispatcher = mock(WorkDispatcher.class);
    when(workDispatcher.enqueueDelayed(any(), any())).thenReturn(Uni.createFrom().voidItem());
    DeadLetterPublisher dlq = mock(DeadLetterPublisher.class);
    when(dlq.publish(any())).thenReturn(Uni.createFrom().voidItem());

    // First failure at step 2 MUST be retried even though step 0 already used attempt=1 and maxRetriesPerStep=1
    handler.handleExecutionFailure(
            step2Running, step2Running.executionId() + ":2:1", new RuntimeException("step2-err1"),
            stateStore, workDispatcher, dlq)
        .await().indefinitely();
    ExecutionRecord<Object, Object> afterRetry = stateStore.getExecution("tenant-1", step2Running.executionId())
        .await().indefinitely().orElseThrow();
    assertEquals(ExecutionStatus.WAIT_RETRY, afterRetry.status());
    assertEquals(2, afterRetry.attempt());

    // Record step 2's second attempt -> second failure exceeds maxRetriesPerStep=1 without relying on journal
    var step2Attempt2 = stateStore.claimLease("tenant-1", afterRetry.executionId(), "w1", afterRetry.nextDueEpochMs(), 5_000L)
        .await().indefinitely().orElseThrow();
    handler.handleExecutionFailure(
            step2Attempt2, step2Attempt2.executionId() + ":2:2", new RuntimeException("step2-err2"),
            stateStore, workDispatcher, dlq)
        .await().indefinitely();
    ExecutionRecord<Object, Object> terminal = stateStore.getExecution("tenant-1", step2Running.executionId())
        .await().indefinitely().orElseThrow();
    assertEquals(ExecutionStatus.FAILED, terminal.status());
    assertEquals(ControlPlaneRejectionCode.EXECUTION_MAX_RETRIES_EXCEEDED, terminal.errorCode());
  }

  @Test
  void itemContinuationCancellationDuringAdmissionReleasesWorkerPermitAndClaim() {
    InMemoryExecutionStateStore stateStore = new InMemoryExecutionStateStore();
    long now = System.currentTimeMillis();
    long ttl = now / 1000L + 3_600L;
    var parent = stateStore.createOrGetExecution(
        new ExecutionCreateCommand("tenant-1", "k-cancel", "in", ExecutionResultShape.MATERIALIZED_MULTI, now, ttl))
        .await().indefinitely().record();
    var unitId = new AwaitUnitOccurrence(
        "tenant-1", parent.executionId(), parent.executionId(), "AwaitStep", 1,
        parent.awaitOccurrenceCause().orElseThrow()).unitId();
    stateStore.markWaitingExternal("tenant-1", parent.executionId(), parent.version(), "tk-a", unitId, 1, now + 1)
        .await().indefinitely().orElseThrow();

    AwaitCoordinator awaitCoordinator = mock(AwaitCoordinator.class);
    TransitionWorkerExecutor executor = workerExecutor(1);
    ItemContinuationClaims claims = new ItemContinuationClaims();
    CompletableFuture<Void> emitterCancelled = new CompletableFuture<>();
    ControlPlaneAdmissionPolicy pendingPolicy = new ControlPlaneAdmissionPolicy() {
      @Override
      public ControlPlaneAdmissionDecision admit(ControlPlaneAdmissionRequest request) {
        return ControlPlaneAdmissionDecision.allow();
      }

      @Override
      public Uni<ControlPlaneTransitionAdmission> admitTransitionAsync(ControlPlaneAdmissionRequest request) {
        return Uni.createFrom().<ControlPlaneTransitionAdmission>emitter(emitter ->
            emitter.onTermination(() -> emitterCancelled.complete(null)));
      }
    };

    ItemizedAwaitContinuationFlow flow = new ItemizedAwaitContinuationFlow(
        stateStore, mock(WorkDispatcher.class), awaitCoordinator, executor,
        () -> new SegmentBoundaryLedger(new InMemoryControlPlaneJournal()), e -> {},
        new AwaitContinuationPlanner(), claims, JsonTransitionPayloadCodec::new,
        pendingPolicy, null);

    AwaitInteractionRecord interaction = interaction(parent.executionId(), unitId, 0);
    AwaitUnitRecord unit = unit(parent.executionId(), unitId, 1, 1);
    var sub = flow.processResolved(
        new AwaitItemContinuationCommand(
            "tenant-1", parent.executionId(), unitId, interaction.interactionId(), 0, 1, now + 5),
        interaction, unit, mock(AwaitItemContinuationHandler.class), 250L)
        .subscribe().with(ignored -> {});
    sub.cancel();

    assertTrue(emitterCancelled.isDone());
    try (var reacquired = executor.tryAdmit().orElse(null)) {
      assertNotNull(reacquired, "Worker permit leaked after Mutiny cancellation");
    }
    var key = new ItemContinuationKey("tenant-1", parent.executionId(), parent.executionId(), unitId, 0);
    assertTrue(claims.claimDispatch(key), "Dispatch claim leaked after Mutiny cancellation");
    claims.releaseDispatch(key);
  }

  @Test
  void itemContinuationReconcilesSucceededChildWithoutBudgetAdmissionOrStepCharge() {
    InMemoryExecutionStateStore stateStore = new InMemoryExecutionStateStore();
    long now = System.currentTimeMillis();
    long ttl = now / 1000L + 3_600L;
    var parent = stateStore.createOrGetExecution(
        new ExecutionCreateCommand("tenant-1", "k-reconcile", "in", ExecutionResultShape.MATERIALIZED_MULTI, now, ttl))
        .await().indefinitely().record();
    var unitId = new AwaitUnitOccurrence(
        "tenant-1", parent.executionId(), parent.executionId(), "AwaitStep", 1,
        parent.awaitOccurrenceCause().orElseThrow()).unitId();
    stateStore.markWaitingExternal("tenant-1", parent.executionId(), parent.version(), "tk-a", unitId, 1, now + 1)
        .await().indefinitely().orElseThrow();

    AwaitInteractionRecord interaction = interaction(parent.executionId(), unitId, 0);
    AwaitUnitRecord unit = unit(parent.executionId(), unitId, 1, 1);
    String childKey = ItemContinuationKey.from(parent, unit, interaction).childExecutionKey();
    var child = stateStore.createOrGetExecution(
        new ExecutionCreateCommand("tenant-1", childKey, "out", ExecutionResultShape.SINGLE, now + 2, ttl))
        .await().indefinitely().record();
    stateStore.markSucceeded("tenant-1", child.executionId(), child.version(), "tk-child", "ok", now + 3)
        .await().indefinitely().orElseThrow();

    AwaitCoordinator awaitCoordinator = mock(AwaitCoordinator.class);
    AwaitUnitRecord completedUnit = new AwaitUnitRecord(
        "tenant-1", unitId, parent.executionId(), "AwaitStep", 1, "ONE_TO_ONE", 2L,
        AwaitUnitStatus.COMPLETED, null, 1, 1,
        Set.of("item:0", AwaitUnitRecord.continuationCompletionKey(0)),
        true, 1L, 2L, ttl);
    when(awaitCoordinator.recordItemContinuationCompleted("tenant-1", unitId, 0, now + 10))
        .thenReturn(Uni.createFrom().item(completedUnit));

    TransitionWorkerExecutor saturatedExecutor = workerExecutor(1);
    saturatedExecutor.tryAdmit().orElseThrow();
    ControlPlaneAdmissionPolicy denyingPolicy = req ->
        ControlPlaneAdmissionDecision.deny(ControlPlaneRejectionCode.THROTTLED_BUDGET_EXCEEDED, "over budget");

    AwaitItemContinuationHandler handler = mock(AwaitItemContinuationHandler.class);
    when(handler.releaseAwaitParentIfReady(any(), any(), anyInt(), anyLong()))
        .thenReturn(Uni.createFrom().voidItem());

    ItemizedAwaitContinuationFlow flow = new ItemizedAwaitContinuationFlow(
        stateStore, mock(WorkDispatcher.class), awaitCoordinator, saturatedExecutor,
        () -> new SegmentBoundaryLedger(new InMemoryControlPlaneJournal()), e -> {},
        new AwaitContinuationPlanner(), new ItemContinuationClaims(), JsonTransitionPayloadCodec::new,
        denyingPolicy, null);

    AwaitItemContinuationResult result = flow.processResolved(
        new AwaitItemContinuationCommand(
            "tenant-1", parent.executionId(), unitId, interaction.interactionId(), 0, 1, now + 10),
        interaction, unit, handler, 250L)
        .await().indefinitely();

    assertEquals(AwaitItemContinuationDisposition.ALREADY_COMPLETED, result.disposition());
    verify(handler, never()).continueAwaitItem(any(), any(), anyInt(), any(), anyLong());
    verify(handler).releaseAwaitParentIfReady(any(), any(), anyInt(), anyLong());
  }

  @Test
  void itemContinuationEnforcesMaxStepsAndResilientUsageRecovery() {
    InMemoryExecutionStateStore stateStore = new InMemoryExecutionStateStore();
    long now = System.currentTimeMillis();
    long ttl = now / 1000L + 3_600L;
    var parent = stateStore.createOrGetExecution(
        new ExecutionCreateCommand("tenant-1", "k-item-limit", "in", ExecutionResultShape.MATERIALIZED_MULTI, now, ttl))
        .await().indefinitely().record();
    var claimed = stateStore.claimLease("tenant-1", parent.executionId(), "w1", now, 5_000L)
        .await().indefinitely().orElseThrow();
    var unitId = new AwaitUnitOccurrence(
        "tenant-1", parent.executionId(), parent.executionId(), "AwaitStep", 1,
        parent.awaitOccurrenceCause().orElseThrow()).unitId();
    stateStore.markWaitingExternal("tenant-1", claimed.executionId(), claimed.version(), "tk-a", unitId, 1, now + 1)
        .await().indefinitely().orElseThrow();

    TenantBudgetPolicy policy = TenantBudgetPolicy.builder("tenant-1").maxStepsPerExecution(2).build();
    TenantBudgetPolicyProvider provider = (t, s) -> Uni.createFrom().item(policy);
    CoordinatorStepUsageRecorder recorder = new CoordinatorStepUsageRecorder(
        null, provider, new InMemoryTenantUsageStore(), new NoopStepUsageSink(), FIXED_CLOCK);

    AwaitCoordinator awaitCoordinator = mock(AwaitCoordinator.class);
    AwaitItemContinuationHandler handler = mock(AwaitItemContinuationHandler.class);
    when(handler.continueAwaitItem(any(), any(), anyInt(), any(), anyLong()))
        .thenReturn(Uni.createFrom().voidItem());

    ItemizedAwaitContinuationFlow flow = new ItemizedAwaitContinuationFlow(
        stateStore, mock(WorkDispatcher.class), awaitCoordinator, workerExecutor(4),
        () -> new SegmentBoundaryLedger(new InMemoryControlPlaneJournal()), e -> {},
        new AwaitContinuationPlanner(), new ItemContinuationClaims(), JsonTransitionPayloadCodec::new,
        null, recorder);

    AwaitUnitRecord unit = unit(parent.executionId(), unitId, 2, 2);
    AwaitInteractionRecord i0 = interaction(parent.executionId(), unitId, 0);
    AwaitItemContinuationResult item0 = flow.processResolved(
        new AwaitItemContinuationCommand(
            "tenant-1", parent.executionId(), unitId, i0.interactionId(), 0, 1, now + 5),
        i0, unit, handler, 250L)
        .await().indefinitely();
    assertEquals(AwaitItemContinuationDisposition.COMPLETED, item0.disposition());

    AwaitInteractionRecord i1 = interaction(parent.executionId(), unitId, 1);
    AwaitItemContinuationResult item1 = flow.processResolved(
        new AwaitItemContinuationCommand(
            "tenant-1", parent.executionId(), unitId, i1.interactionId(), 1, 1, now + 6),
        i1, unit, handler, 250L)
        .await().indefinitely();
    assertEquals(AwaitItemContinuationDisposition.TERMINAL_FAILURE, item1.disposition());
    verify(handler, never()).continueAwaitItem(
        org.mockito.ArgumentMatchers.argThat(i -> i != null && i.itemIndex() == 1),
        any(), anyInt(), any(), anyLong());

    ExecutionStateStore spyStore = mock(ExecutionStateStore.class);
    var ufOccurrence = new AwaitUnitOccurrence("tenant-1", "exec-usage-fail", "exec-usage-fail", "AwaitStep", 1, "cause-uf");
    String ufUnitId = ufOccurrence.unitId();
    ExecutionRecord<Object, Object> activeParent = new ExecutionRecord<>(
        "tenant-1", "exec-usage-fail", "k-uf", ExecutionResultShape.MATERIALIZED_MULTI,
        ExecutionStatus.WAITING_EXTERNAL, 1L, 1, 0, null, 0L, Long.MAX_VALUE, "tk",
        "in", ufUnitId, null, null, null, 1L, 2L, ttl);
    when(spyStore.getExecution("tenant-1", "exec-usage-fail"))
        .thenReturn(Uni.createFrom().item(Optional.of(activeParent)))
        .thenReturn(Uni.createFrom().failure(new IllegalStateException("secondary read error")));
    when(spyStore.getExecutionByKey(any(), any())).thenReturn(Uni.createFrom().item(Optional.empty()));
    AwaitItemContinuationHandler failingWorker = new AwaitItemContinuationHandler() {
      @Override
      public Uni<Void> continueAwaitItem(
          AwaitInteractionRecord record, AwaitUnitRecord unitRec, int nextStepIndex,
          Optional<ExecutionRecord<Object, Object>> p, long ts) {
        return Uni.createFrom().failure(new RuntimeException("transient worker failure"));
      }

      @Override
      public Uni<Void> releaseAwaitParentIfReady(
          ExecutionRecord<Object, Object> p, AwaitUnitRecord unitRec, int nextStepIndex, long ts) {
        return Uni.createFrom().voidItem();
      }
    };

    ItemizedAwaitContinuationFlow resilientFlow = new ItemizedAwaitContinuationFlow(
        spyStore, mock(WorkDispatcher.class), awaitCoordinator, workerExecutor(2),
        () -> new SegmentBoundaryLedger(new InMemoryControlPlaneJournal()), e -> {},
        new AwaitContinuationPlanner(), new ItemContinuationClaims(), JsonTransitionPayloadCodec::new,
        null, recorder);
    AwaitInteractionRecord uf = interaction("exec-usage-fail", ufUnitId, 0);
    AwaitItemContinuationResult retryRes = resilientFlow.processResolved(
        new AwaitItemContinuationCommand(
            "tenant-1", "exec-usage-fail", ufUnitId, uf.interactionId(), 0, 1, now + 5),
        uf, unit("exec-usage-fail", ufUnitId, 1, 1), failingWorker, 250L)
        .await().indefinitely();
    assertEquals(AwaitItemContinuationDisposition.RETRY, retryRes.disposition());
  }

  @Test
  void sharedPayloadHelpersRejectOversizedItemCommandAndReturnPayloads() {
    TenantBudgetPolicy policy = TenantBudgetPolicy.builder("tenant-1").maxTransitionPayloadBytes(16).build();
    TenantBudgetPolicyProvider provider = (t, s) -> Uni.createFrom().item(policy);
    CoordinatorStepUsageRecorder recorder = new CoordinatorStepUsageRecorder(
        null, provider, new InMemoryTenantUsageStore(), new NoopStepUsageSink(), FIXED_CLOCK);
    ExecutionRecord<Object, Object> rec = new ExecutionRecord<>(
        "tenant-1", "exec-pl", "k-pl", ExecutionResultShape.SINGLE, ExecutionStatus.RUNNING,
        1L, 0, 0, "w1", 10_000L, 0L, "tk", "in", null, null, null, null, 1L, 2L, 999_999L);

    TransitionCommandEnvelope oversizedCmd = new TransitionCommandEnvelope(
        "tenant-1", "exec-pl", "orders", "1.0.0", "1.0.0-r1", 0, -1, 0,
        ExecutionResultShape.SINGLE, 1L, "tk", "trace", "T", "JSON",
        "\"0123456789abcdef0123456789\"", ExecutionRedriveIntent.REPLAY,
        -1, Optional.empty());
    assertThrows(TransitionPayloadTooLargeException.class,
        () -> SegmentPerimeterGuard.checkOutboundPayloadAsync(recorder, rec, oversizedCmd).await().indefinitely());

    TransitionResultEnvelope oversizedRet = TransitionResultEnvelope.fromWireResult(new TransitionWireResult(
        TransitionWorkerOutcome.COMPLETED,
        List.of(new SerializedTransitionPayload("Out", "JSON", "\"0123456789abcdef0123456789\"")),
        null, null, false, false, null));
    assertThrows(TransitionPayloadTooLargeException.class,
        () -> SegmentPerimeterGuard.checkReturnPayloadAsync(recorder, rec, oversizedRet).await().indefinitely());

    Object unserializable = new Object() {
      @SuppressWarnings("unused")
      public String getBoom() {
        throw new IllegalStateException("unserializable");
      }

      @Override
      public String toString() {
        return "short";
      }
    };
    TransitionResultEnvelope unserializableRet = TransitionResultEnvelope.completedInProcess(List.of(unserializable));
    assertThrows(TransitionPayloadTooLargeException.class,
        () -> SegmentPerimeterGuard.checkReturnPayloadWithCap(unserializableRet, 64));
  }

  @Test
  void failedTenantPolicyLookupSettlesExecutionDurablyWithoutRerunningWorker() {
    PipelineOrchestratorConfig config = mock(PipelineOrchestratorConfig.class);
    when(config.maxRetries()).thenReturn(3);
    CoordinatorStepUsageRecorder failingRecorder = mock(CoordinatorStepUsageRecorder.class);
    when(failingRecorder.effectiveMaxRetriesPerStepAsync(anyString(), anyInt()))
        .thenReturn(Uni.createFrom().failure(new IllegalStateException("policy store offline")));

    ExecutionFailureHandler handler = new ExecutionFailureHandler();
    handler.orchestratorConfig = config;
    handler.stepUsageRecorder = failingRecorder;

    InMemoryExecutionStateStore stateStore = new InMemoryExecutionStateStore();
    long now = System.currentTimeMillis();
    var created = stateStore.createOrGetExecution(
        new ExecutionCreateCommand("tenant-1", "k-pol-err", "in", ExecutionResultShape.SINGLE, now, now / 1000L + 3600L))
        .await().indefinitely().record();
    var running = stateStore.claimLease("tenant-1", created.executionId(), "w1", now, 5_000L)
        .await().indefinitely().orElseThrow();

    WorkDispatcher workDispatcher = mock(WorkDispatcher.class);
    DeadLetterPublisher dlq = mock(DeadLetterPublisher.class);
    when(dlq.publish(any())).thenReturn(Uni.createFrom().voidItem());

    handler.handleExecutionFailure(running, "tk-pol-err", new RuntimeException("transient"), stateStore, workDispatcher, dlq)
        .await().indefinitely();

    ExecutionRecord<Object, Object> settled = stateStore.getExecution("tenant-1", running.executionId())
        .await().indefinitely().orElseThrow();
    assertEquals(ExecutionStatus.FAILED, settled.status());
    assertEquals("TENANT_POLICY_UNAVAILABLE", settled.errorCode());
    verify(workDispatcher, never()).enqueueDelayed(any(), any());

    // Persistence failures during scheduleRetry must propagate untouched rather than becoming TENANT_POLICY_UNAVAILABLE
    CoordinatorStepUsageRecorder healthyRecorder = mock(CoordinatorStepUsageRecorder.class);
    when(healthyRecorder.effectiveMaxRetriesPerStepAsync(anyString(), anyInt()))
        .thenReturn(Uni.createFrom().item(2));
    ExecutionStateStore failingScheduleStore = mock(ExecutionStateStore.class);
    when(failingScheduleStore.scheduleRetry(any(), any(), anyLong(), anyInt(), anyLong(), any(), any(), any(), anyLong()))
        .thenReturn(Uni.createFrom().failure(new IllegalStateException("dynamo write timeout")));
    handler.stepUsageRecorder = healthyRecorder;
    IllegalStateException propagated = assertThrows(IllegalStateException.class, () ->
        handler.handleExecutionFailure(
                running, "tk-persist-err", new RuntimeException("transient"),
                failingScheduleStore, workDispatcher, dlq)
            .await().indefinitely());
    assertEquals("dynamo write timeout", propagated.getMessage());
    verify(failingScheduleStore, never()).markTerminalFailure(
        any(), any(), anyLong(), any(), any(), any(), any(), anyInt(), any(), anyLong());
  }

  private static TransitionWorkerExecutor workerExecutor(int maxInFlight) {
    PipelineOrchestratorConfig config = mock(PipelineOrchestratorConfig.class);
    PipelineOrchestratorConfig.WorkerConfig worker = mock(PipelineOrchestratorConfig.WorkerConfig.class);
    when(worker.maxInFlight()).thenReturn(maxInFlight);
    when(config.worker()).thenReturn(worker);
    return new TransitionWorkerExecutor(config);
  }

  private static AwaitInteractionRecord interaction(String executionId, String unitId, int itemIndex) {
    return new AwaitInteractionRecord(
        "tenant-1", executionId, "AwaitStep", 1, String.class.getCanonicalName(),
        "interaction-" + itemIndex, "corr-" + itemIndex, "cause-1", "idem-" + itemIndex,
        1L, AwaitInteractionStatus.COMPLETED, Map.of("v", "in"), Map.of("v", "out"),
        unitId, itemIndex, "user-1", null, null, "kafka", Map.of(), 10_000L, 1L, 2L, 999_999L);
  }

  private static AwaitUnitRecord unit(String executionId, String unitId, int expected, int completed) {
    return new AwaitUnitRecord(
        "tenant-1", unitId, executionId, "AwaitStep", 1, "ONE_TO_ONE", 1L,
        AwaitUnitStatus.COMPLETED, null, expected, completed,
        expected == 1 ? Set.of("item:0") : Set.of("item:0", "item:1"),
        true, 1L, 2L, 999_999L);
  }
}
