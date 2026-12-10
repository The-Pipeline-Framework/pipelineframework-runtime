package org.pipelineframework;

import java.time.Duration;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Supplier;
import java.util.stream.Stream;

import io.smallrye.mutiny.Uni;
import jakarta.enterprise.inject.Instance;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.pipelineframework.orchestrator.ControlPlaneAdmissionRequest;
import org.pipelineframework.orchestrator.ControlPlaneAdmissionOperation;
import org.pipelineframework.orchestrator.ControlPlaneAdmissionDecision;
import org.pipelineframework.orchestrator.ControlPlaneAdmissionException;
import org.pipelineframework.orchestrator.ControlPlaneAdmissionPolicy;
import org.pipelineframework.orchestrator.ControlPlaneTransitionAdmission;
import org.pipelineframework.orchestrator.CoordinatorSweepResult;
import org.pipelineframework.orchestrator.CreateExecutionResult;
import org.pipelineframework.orchestrator.DeadLetterPublisher;
import org.pipelineframework.orchestrator.ExecutionInputShape;
import org.pipelineframework.orchestrator.ExecutionInputSnapshot;
import org.pipelineframework.orchestrator.ExecutionRecord;
import org.pipelineframework.orchestrator.ExecutionRedriveResult;
import org.pipelineframework.orchestrator.ExecutionResultShape;
import org.pipelineframework.orchestrator.ExecutionResultShapeResolver;
import org.pipelineframework.orchestrator.ExecutionStateStore;
import org.pipelineframework.orchestrator.ExecutionStatus;
import org.pipelineframework.orchestrator.ExecutionWorkItem;
import org.pipelineframework.orchestrator.EventWorkDispatcher;
import org.pipelineframework.orchestrator.InMemoryExecutionStateStore;
import org.pipelineframework.orchestrator.LoggingDeadLetterPublisher;
import org.pipelineframework.orchestrator.OrchestratorIdempotencyPolicy;
import org.pipelineframework.orchestrator.OrchestratorMode;
import org.pipelineframework.orchestrator.PipelineOrchestratorConfig;
import org.pipelineframework.orchestrator.PipelineReleaseIdentityResolver;
import org.pipelineframework.orchestrator.JsonTransitionPayloadCodec;
import org.pipelineframework.orchestrator.LocalControlPlaneAdmissionPolicy;
import org.pipelineframework.orchestrator.SerializedTransitionPayload;
import org.pipelineframework.orchestrator.TransitionAwaitSuspension;
import org.pipelineframework.orchestrator.TransitionWorkerExecutor;
import org.pipelineframework.orchestrator.TransitionWorkerExecutionMode;
import org.pipelineframework.orchestrator.TransitionResultEnvelope;
import org.pipelineframework.orchestrator.TransitionWorkerOutcome;
import org.pipelineframework.orchestrator.WorkDispatcher;
import org.pipelineframework.orchestrator.DurableStoreMetadata;
import org.pipelineframework.orchestrator.controlplane.BoundaryUnitStatus;
import org.pipelineframework.orchestrator.controlplane.ControlPlaneProjection;
import org.pipelineframework.orchestrator.controlplane.InMemoryControlPlaneJournal;
import org.pipelineframework.orchestrator.controlplane.SegmentBoundaryLedger;
import org.pipelineframework.orchestrator.dto.ExecutionStatusDto;
import org.pipelineframework.orchestrator.release.PipelineContractDescriptor;
import org.pipelineframework.orchestrator.release.PipelineReleaseRecord;
import org.pipelineframework.orchestrator.release.PipelineReleaseRegistry;
import org.pipelineframework.awaitable.AwaitCompletionCommand;
import org.pipelineframework.awaitable.AwaitCompletionResult;
import org.pipelineframework.awaitable.AwaitCoordinator;
import org.pipelineframework.awaitable.AwaitInteractionRecord;
import org.pipelineframework.awaitable.AwaitInteractionCursor;
import org.pipelineframework.awaitable.AwaitInteractionPage;
import org.pipelineframework.awaitable.AwaitInteractionStatus;
import org.pipelineframework.awaitable.AwaitLiveCompletionRegistry;
import org.pipelineframework.awaitable.AwaitSuspendedException;
import org.pipelineframework.awaitable.AwaitUnitRecord;
import org.pipelineframework.awaitable.AwaitUnitOccurrence;
import org.pipelineframework.awaitable.AwaitUnitStatus;
import org.pipelineframework.checkpoint.CheckpointPublicationService;
import org.pipelineframework.command.CommandEffectStore;
import org.pipelineframework.invocation.PipelineInvocationRuntime;
import org.pipelineframework.objectpublish.ObjectPublishCompletionService;
import org.pipelineframework.query.QueryCaptureStore;
import org.pipelineframework.telemetry.AwaitReplayLifecycleEvent;
import org.pipelineframework.telemetry.PipelineTelemetry;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.lenient;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.after;
import static org.mockito.Mockito.timeout;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class QueueAsyncCoordinatorTest {

  @Test
  void pipelineStepCountIsResolvedOncePerCoordinatorInstance() {
    AtomicInteger resolutions = new AtomicInteger();
    CachedIntSupplier count = new CachedIntSupplier(() -> {
      resolutions.incrementAndGet();
      return 7;
    });

    assertEquals(7, count.getAsInt());
    assertEquals(7, count.getAsInt());
    assertEquals(1, resolutions.get());
  }

    private QueueAsyncCoordinator coordinator;
    private ExecutionInputPolicy inputPolicy;
    private ExecutionFailureHandler failureHandler;
    private JsonTransitionPayloadCodec payloadCodec;

    @Mock
    private PipelineOrchestratorConfig orchestratorConfig;

    @Mock
    private PipelineOrchestratorConfig.WorkerConfig workerConfig;

    @Mock
    private ExecutionStateStore executionStateStore;

    @Mock
    private WorkDispatcher workDispatcher;

    @Mock
    private DeadLetterPublisher deadLetterPublisher;

    @Mock
    private AwaitCoordinator awaitCoordinator;

    @Mock
    private AwaitLiveCompletionRegistry awaitLiveCompletionRegistry;

    @Mock
    private CheckpointPublicationService checkpointPublicationService;

    @Mock
    private PipelineTelemetry telemetry;

    @Mock
    private Instance<ExecutionStateStore> executionStateStores;

    @Mock
    private Instance<WorkDispatcher> workDispatchers;

    @Mock
    private Instance<DeadLetterPublisher> deadLetterPublishers;

    @Mock
    private ExecutionResultShapeResolver executionResultShapeResolver;

    @Mock
    private PipelineReleaseRegistry releaseRegistry;

    @Mock
    private Instance<CommandEffectStore> commandStores;

    @Mock
    private Instance<QueryCaptureStore> queryStores;

    @BeforeEach
    void setUp() {
        inputPolicy = new ExecutionInputPolicy();
        inputPolicy.orchestratorConfig = orchestratorConfig;

        failureHandler = new ExecutionFailureHandler();
        failureHandler.orchestratorConfig = orchestratorConfig;
        payloadCodec = new JsonTransitionPayloadCodec();

        lenient().when(executionStateStore.getExecutionByKey(any(), any()))
            .thenReturn(Uni.createFrom().item(Optional.empty()));
        coordinator = new QueueAsyncCoordinator();
        coordinator.orchestratorConfig = orchestratorConfig;
        coordinator.executionStateStore = executionStateStore;
        coordinator.workDispatcher = workDispatcher;
        coordinator.deadLetterPublisher = deadLetterPublisher;
        coordinator.awaitCoordinator = awaitCoordinator;
        coordinator.awaitLiveCompletionRegistry = awaitLiveCompletionRegistry;
        coordinator.transitionWorkerExecutor = new TransitionWorkerExecutor(
            orchestratorConfig,
            new PipelineInvocationRuntime());
        coordinator.transitionPayloadCodec = payloadCodec;
        coordinator.telemetry = telemetry;
        coordinator.checkpointPublicationService = checkpointPublicationService;
        coordinator.executionStateStores = executionStateStores;
        coordinator.workDispatchers = workDispatchers;
        coordinator.deadLetterPublishers = deadLetterPublishers;
        coordinator.executionInputPolicy = inputPolicy;
        coordinator.executionFailureHandler = failureHandler;
        coordinator.executionResultShapeResolver = executionResultShapeResolver;
        coordinator.releaseRegistry = releaseRegistry;
        lenient().when(orchestratorConfig.worker()).thenReturn(workerConfig);
        lenient().when(workerConfig.executionMode()).thenReturn(TransitionWorkerExecutionMode.SAME_THREAD);
        lenient().when(workerConfig.maxInFlight()).thenReturn(64);
        lenient().when(workerConfig.saturatedDelay()).thenReturn(Duration.ofSeconds(1));
        lenient().when(executionStateStore.supportsLeaseRenewal()).thenReturn(true);
        lenient().when(awaitCoordinator.importSuspension(any())).thenReturn(Uni.createFrom().voidItem());
        lenient().when(awaitCoordinator.completeItemContinuation(any())).thenReturn(Uni.createFrom().voidItem());
        lenient().when(awaitCoordinator.rescheduleItemContinuation(
                any(), org.mockito.ArgumentMatchers.anyInt(), org.mockito.ArgumentMatchers.anyLong()))
            .thenReturn(Uni.createFrom().voidItem());
        lenient().when(awaitLiveCompletionRegistry.signal(any()))
            .thenReturn(Uni.createFrom().item(false));
    }

    @Test
    void remoteExecutionLeavesTerminalPositionToPinnedWorkerWithoutLoadingApplicationMetadata() {
        var controlPlane = mock(PipelineOrchestratorConfig.ControlPlaneConfig.class);
        when(orchestratorConfig.controlPlane()).thenReturn(controlPlane);
        when(controlPlane.enabled()).thenReturn(true);
        when(controlPlane.requireRemoteWorker()).thenReturn(true);
        coordinator.releaseIdentityResolver = mock(PipelineReleaseIdentityResolver.class);
        var execution = mock(ExecutionRecord.class);
        assertTrue(coordinator.pipelineStepCountFor(execution).isEmpty());
        verifyNoInteractions(coordinator.releaseIdentityResolver, releaseRegistry, execution);
    }

    @Test
    void runtimeIdentityMatchesLoadedContractAndReportsTheSelectedStores() {
        when(orchestratorConfig.mode()).thenReturn(OrchestratorMode.QUEUE_ASYNC);
        when(orchestratorConfig.strictStartup()).thenReturn(true);
        var identities = mock(PipelineReleaseIdentityResolver.class);
        coordinator.releaseIdentityResolver = identities;
        when(identities.pipelineId(orchestratorConfig)).thenReturn("pipeline");
        when(identities.releaseVersion(orchestratorConfig)).thenReturn("release");
        var compiled = mock(PipelineContractDescriptor.class);
        when(compiled.pipelineId()).thenReturn("pipeline");
        when(compiled.contractVersion()).thenReturn("contract");
        when(compiled.steps()).thenReturn(List.of(mock(org.pipelineframework.orchestrator.PipelineBundleStepDescriptor.class)));
        when(identities.contract()).thenReturn(compiled);
        var release = mock(PipelineReleaseRecord.class);
        when(release.tenantId()).thenReturn("tenant");
        when(release.pipelineId()).thenReturn("pipeline");
        when(release.contractVersion()).thenReturn("contract");
        when(release.releaseVersion()).thenReturn("release");
        when(release.contract()).thenReturn(compiled);
        when(releaseRegistry.get("tenant", "pipeline", "release")).thenReturn(Uni.createFrom().item(Optional.of(release)));
        when(releaseRegistry.get("other-tenant", "pipeline", "release")).thenReturn(Uni.createFrom().item(Optional.of(release)));
        coordinator.commandEffectStores = commandStores;
        coordinator.queryCaptureStores = queryStores;
        var command = mock(CommandEffectStore.class, org.mockito.Mockito.withSettings().extraInterfaces(DurableStoreMetadata.class));
        var query = mock(QueryCaptureStore.class, org.mockito.Mockito.withSettings().extraInterfaces(DurableStoreMetadata.class));
        when(commandStores.iterator()).thenAnswer(call -> List.<CommandEffectStore>of(command).iterator());
        when(command.supportsRecovery()).thenReturn(true);
        when(((DurableStoreMetadata) command).providerName()).thenReturn("dynamo");
        when(((DurableStoreMetadata) command).tableName()).thenReturn("effect-table");
        when(queryStores.iterator()).thenAnswer(call -> List.<QueryCaptureStore>of(query).iterator());
        when(query.providerName()).thenReturn("dynamo");
        when(((DurableStoreMetadata) query).tableName()).thenReturn("capture-table");

        var identity = coordinator.runtimeIdentity("tenant", 1).await().indefinitely();
        assertTrue(identity.ready());
        assertEquals(compiled, identity.compiledContract());
        assertEquals("release", identity.releaseVersion());
        assertEquals("dynamo", identity.commandEffectStoreProvider());
        assertTrue(identity.commandEffectStoreRecoverySupported());
        assertEquals("effect-table", identity.commandEffectStoreTable());
        assertEquals("capture-table", identity.queryCaptureStoreTable());
        var invalidLayout = assertDoesNotThrow(() -> coordinator.runtimeIdentity("tenant", 2));
        assertThrows(IllegalStateException.class, () -> invalidLayout.await().indefinitely());
        assertThrows(IllegalStateException.class, () -> coordinator.runtimeIdentity("other-tenant", 1).await().indefinitely());

        var customQuery = mock(QueryCaptureStore.class);
        when(customQuery.providerName()).thenReturn("custom-query");
        when(queryStores.iterator()).thenAnswer(call -> List.of(customQuery).iterator());
        when(commandStores.iterator()).thenAnswer(call -> List.<CommandEffectStore>of().iterator());
        var custom = coordinator.runtimeIdentity("tenant", 1).await().indefinitely();
        assertEquals("custom-query", custom.queryCaptureStoreProvider());
        assertEquals("", custom.queryCaptureStoreTable());
        assertEquals("", custom.commandEffectStoreProvider());
        assertFalse(custom.commandEffectStoreRecoverySupported());

        when(commandStores.iterator()).thenAnswer(call -> List.of(command, mock(CommandEffectStore.class)).iterator());
        var ambiguous = assertThrows(IllegalStateException.class,
            () -> coordinator.runtimeIdentity("tenant", 1).await().indefinitely());
        assertTrue(ambiguous.getMessage().contains("Multiple CommandEffectStore"));
    }

    @Test
    void executePipelineAsyncDelegatesToSubmissionFlow() {
        configureQueueModeDefaults();
        when(executionStateStore.createOrGetExecution(any()))
            .thenReturn(Uni.createFrom().item(new CreateExecutionResult(
                createRecord("tenant-1", "exec-submit", "key-submit"),
                true)));

        coordinator.executePipelineAsync("input", "tenant-1", "client-key", false)
            .await().indefinitely();

        ArgumentCaptor<org.pipelineframework.orchestrator.ExecutionCreateCommand> captor =
            ArgumentCaptor.forClass(org.pipelineframework.orchestrator.ExecutionCreateCommand.class);
        verify(executionStateStore).createOrGetExecution(captor.capture());
        assertEquals("local-pipeline", captor.getValue().pipelineId());
        assertEquals("local-contract", captor.getValue().contractVersion());
        assertEquals("local-contract", captor.getValue().releaseVersion());
    }

    @Test
    void currentAwaitReadFollowsParkedUnitWithoutListingHistoricalInteractionsOrDroppingCompletedOnes() {
        when(orchestratorConfig.mode()).thenReturn(OrchestratorMode.QUEUE_ASYNC);
        @SuppressWarnings("unchecked")
        ExecutionRecord<Object, Object> waiting = mock(ExecutionRecord.class);
        when(waiting.status()).thenReturn(ExecutionStatus.WAITING_EXTERNAL);
        when(waiting.awaitUnitId()).thenReturn("unit-1");
        when(waiting.executionId()).thenReturn("exec-1");
        when(executionStateStore.getExecution("tenant-1", "exec-1"))
            .thenReturn(Uni.createFrom().item(Optional.of(waiting)),
                Uni.createFrom().item(Optional.of(createRecord("tenant-1", "exec-1", "key-1"))));
        AwaitUnitRecord unit = mock(AwaitUnitRecord.class);
        when(unit.tenantId()).thenReturn("tenant-1");
        when(unit.executionId()).thenReturn("exec-1");
        when(unit.unitId()).thenReturn("unit-1");
        when(unit.primaryInteractionId()).thenReturn("interaction-1");
        when(awaitCoordinator.getUnit("tenant-1", "unit-1")).thenReturn(Uni.createFrom().item(unit));
        when(awaitCoordinator.getInteraction("tenant-1", "interaction-1"))
            .thenReturn(Uni.createFrom().item(Optional.of(awaitRecord())));

        var observed = coordinator.getCurrentAwaitSemanticCheckpoint("tenant-1", "exec-1").await().indefinitely().orElseThrow();

        assertEquals("interaction-1", observed.interactionId());
        assertEquals(AwaitInteractionStatus.COMPLETED, observed.status());
        verify(awaitCoordinator, never()).findByExecution(any(), any(), org.mockito.ArgumentMatchers.anyInt());
        verify(awaitCoordinator, never()).findByUnit(any(), any());
    }

    @Test
    void currentAwaitReadReturnsEmptyAfterExecutionLeavesWaiting() {
        when(orchestratorConfig.mode()).thenReturn(OrchestratorMode.QUEUE_ASYNC);
        when(executionStateStore.getExecution("tenant-1", "exec-1"))
            .thenReturn(Uni.createFrom().item(Optional.of(createRecord("tenant-1", "exec-1", "key-1"))));
        assertTrue(coordinator.getCurrentAwaitSemanticCheckpoint("tenant-1", "exec-1").await().indefinitely().isEmpty());
        verifyNoInteractions(awaitCoordinator);
    }

    @Test
    void currentItemisedAwaitSelectsAnUnresolvedMemberWithoutExecutionHistoryTruncation() {
        when(orchestratorConfig.mode()).thenReturn(OrchestratorMode.QUEUE_ASYNC);
        ExecutionRecord<Object, Object> waiting = mock(ExecutionRecord.class);
        when(waiting.status()).thenReturn(ExecutionStatus.WAITING_EXTERNAL);
        when(waiting.awaitUnitId()).thenReturn("unit-1");
        when(waiting.executionId()).thenReturn("exec-1");
        when(executionStateStore.getExecution("tenant-1", "exec-1"))
            .thenReturn(Uni.createFrom().item(Optional.of(waiting)),
                Uni.createFrom().item(Optional.of(createRecord("tenant-1", "exec-1", "key-1"))));
        AwaitUnitRecord unit = mock(AwaitUnitRecord.class);
        when(unit.tenantId()).thenReturn("tenant-1");
        when(unit.executionId()).thenReturn("exec-1");
        when(unit.unitId()).thenReturn("unit-1");
        when(awaitCoordinator.getUnit("tenant-1", "unit-1")).thenReturn(Uni.createFrom().item(unit));
        when(waiting.pipelineId()).thenReturn("pipeline-1");
        when(waiting.contractVersion()).thenReturn("contract-1");
        when(waiting.releaseVersion()).thenReturn("release-1");
        var members = new java.util.ArrayList<AwaitInteractionRecord>();
        for (int item = 0; item < 101; item++) {
            members.add(itemAwaitRecord(item, AwaitInteractionStatus.COMPLETED, "done"));
        }
        var cursor = new AwaitInteractionCursor("tenant-1", "unit-1", "after-first-100");
        when(awaitCoordinator.findByUnitPage("tenant-1", "unit-1", 100, Optional.empty()))
            .thenReturn(Uni.createFrom().item(new AwaitInteractionPage(members.subList(0, 100), Optional.of(cursor))));
        var next = unresolvedItem(101);
        when(awaitCoordinator.findByUnitPage("tenant-1", "unit-1", 100, Optional.of(cursor)))
            .thenReturn(Uni.createFrom().item(new AwaitInteractionPage(
                java.util.List.of(members.getLast(), unresolvedItem(102), next), Optional.empty())));
        when(awaitCoordinator.getInteraction("tenant-1", "interaction-101"))
            .thenReturn(Uni.createFrom().item(Optional.of(next)));
        // Keep the parent parked across bounded observations; the second page must not depend on execution history.
        when(executionStateStore.getExecution("tenant-1", "exec-1"))
            .thenReturn(Uni.createFrom().item(Optional.of(waiting)));

        var first = coordinator.getCurrentAwaitSemanticCheckpoint("tenant-1", "exec-1", Optional.empty())
            .await().indefinitely();
        assertTrue(first.checkpoint().isEmpty());
        assertEquals(Optional.of(cursor), first.nextCursor());
        var observed = coordinator.getCurrentAwaitSemanticCheckpoint("tenant-1", "exec-1", first.nextCursor())
            .await().indefinitely().checkpoint().orElseThrow();

        assertEquals("interaction-101", observed.interactionId());
        assertEquals(AwaitInteractionStatus.DISPATCHED, observed.status());
        verify(awaitCoordinator, never()).findByExecution(any(), any(), org.mockito.ArgumentMatchers.anyInt());
        verify(awaitCoordinator, never()).findByUnit(any(), any());
    }

    @Test
    void currentItemisedAwaitRechecksStaleIndexEntryBeforeSelectingNextPendingMember() {
        currentItemUnit();
        var stale = unresolvedItem(0);
        var pending = unresolvedItem(1);
        when(awaitCoordinator.findByUnitPage("tenant-1", "unit-1", 100, Optional.empty()))
            .thenReturn(Uni.createFrom().item(new AwaitInteractionPage(java.util.List.of(stale, pending), Optional.empty())));
        when(awaitCoordinator.getInteraction("tenant-1", "interaction-0"))
            .thenReturn(Uni.createFrom().item(Optional.of(itemAwaitRecord(0, AwaitInteractionStatus.COMPLETED, "done"))));
        when(awaitCoordinator.getInteraction("tenant-1", "interaction-1"))
            .thenReturn(Uni.createFrom().item(Optional.of(pending)));
        assertEquals("interaction-1", coordinator.getCurrentAwaitSemanticCheckpoint("tenant-1", "exec-1", Optional.empty())
            .await().indefinitely().checkpoint().orElseThrow().interactionId());
    }

    @Test
    void emptyFilteredPagePreservesCursorAndDoesNotReleaseParent() {
        currentItemUnit();
        var cursor = new AwaitInteractionCursor("tenant-1", "unit-1", "next-page");
        when(awaitCoordinator.findByUnitPage("tenant-1", "unit-1", 100, Optional.empty()))
            .thenReturn(Uni.createFrom().item(new AwaitInteractionPage(java.util.List.of(), Optional.of(cursor))));
        var selection = coordinator.getCurrentAwaitSemanticCheckpoint("tenant-1", "exec-1", Optional.empty())
            .await().indefinitely();
        assertTrue(selection.checkpoint().isEmpty());
        assertEquals(Optional.of(cursor), selection.nextCursor());
        verify(awaitCoordinator, never()).getInteraction(any(), any());
    }

    @Test
    void allCompletedMembersDoNotImplyParentConsequencesHaveFinished() {
        currentItemUnit();
        when(awaitCoordinator.findByUnitPage("tenant-1", "unit-1", 100, Optional.empty()))
            .thenReturn(Uni.createFrom().item(new AwaitInteractionPage(java.util.List.of(
                itemAwaitRecord(0, AwaitInteractionStatus.COMPLETED, "done")), Optional.empty())));
        var selection = coordinator.getCurrentAwaitSemanticCheckpoint("tenant-1", "exec-1", Optional.empty())
            .await().indefinitely();
        assertTrue(selection.checkpoint().isEmpty());
        assertTrue(selection.nextCursor().isEmpty());
        verify(executionStateStore).getExecution("tenant-1", "exec-1");
        assertTrue(org.mockito.Mockito.mockingDetails(executionStateStore).getInvocations().stream()
            .allMatch(invocation -> java.util.Set.of("getExecution", "supportsLeaseRenewal", "startupValidationError")
                .contains(invocation.getMethod().getName())));
    }

    @Test
    void currentAwaitRejectsForeignUnitCursorBeforeInteractionRead() {
        currentItemUnit();
        AwaitUnitRecord foreign = mock(AwaitUnitRecord.class);
        when(foreign.tenantId()).thenReturn("tenant-1");
        when(foreign.executionId()).thenReturn("foreign-execution");
        when(awaitCoordinator.getUnit("tenant-1", "foreign-unit")).thenReturn(Uni.createFrom().item(foreign));
        assertThrows(IllegalArgumentException.class, () -> coordinator.getCurrentAwaitSemanticCheckpoint(
            "tenant-1", "exec-1", Optional.of(new AwaitInteractionCursor("tenant-1", "foreign-unit", "position")))
            .await().indefinitely());
        verify(awaitCoordinator, never()).findByUnitPage(any(), any(), org.mockito.ArgumentMatchers.anyInt(), any());
        verify(awaitCoordinator, never()).getInteraction(any(), any());
    }

    @Test
    void validatedCursorFromPriorUnitResetsObservationAfterExecutionAdvances() {
        currentItemUnit();
        AwaitUnitRecord old = mock(AwaitUnitRecord.class);
        when(old.tenantId()).thenReturn("tenant-1");
        when(old.executionId()).thenReturn("exec-1");
        when(awaitCoordinator.getUnit("tenant-1", "prior-unit")).thenReturn(Uni.createFrom().item(old));
        var selection = coordinator.getCurrentAwaitSemanticCheckpoint("tenant-1", "exec-1",
            Optional.of(new AwaitInteractionCursor("tenant-1", "prior-unit", "opaque-position"))).await().indefinitely();
        assertTrue(selection.cursorReset());
        assertTrue(selection.checkpoint().isEmpty());
        assertTrue(selection.nextCursor().isEmpty());
        verify(awaitCoordinator, never()).findByUnitPage(any(), any(), org.mockito.ArgumentMatchers.anyInt(), any());
        verify(awaitCoordinator, never()).getInteraction(any(), any());
    }

    @Test
    void foreignTenantCursorCannotReadAnyInteractionOrPriorUnit() {
        when(orchestratorConfig.mode()).thenReturn(OrchestratorMode.QUEUE_ASYNC);
        assertThrows(IllegalArgumentException.class, () -> coordinator.getCurrentAwaitSemanticCheckpoint(
            "tenant-1", "exec-1", Optional.of(new AwaitInteractionCursor("tenant-other", "prior-unit", "position")))
            .await().indefinitely());
        verifyNoInteractions(awaitCoordinator);
        verify(executionStateStore, never()).getExecution(any(), any());
    }

    private void currentItemUnit() {
        when(orchestratorConfig.mode()).thenReturn(OrchestratorMode.QUEUE_ASYNC);
        ExecutionRecord<Object, Object> waiting = mock(ExecutionRecord.class);
        when(waiting.status()).thenReturn(ExecutionStatus.WAITING_EXTERNAL);
        when(waiting.awaitUnitId()).thenReturn("unit-1");
        when(waiting.executionId()).thenReturn("exec-1");
        org.mockito.Mockito.lenient().when(waiting.pipelineId()).thenReturn("pipeline-1");
        org.mockito.Mockito.lenient().when(waiting.contractVersion()).thenReturn("contract-1");
        org.mockito.Mockito.lenient().when(waiting.releaseVersion()).thenReturn("release-1");
        when(executionStateStore.getExecution("tenant-1", "exec-1"))
            .thenReturn(Uni.createFrom().item(Optional.of(waiting)));
        AwaitUnitRecord unit = mock(AwaitUnitRecord.class);
        when(unit.tenantId()).thenReturn("tenant-1");
        when(unit.executionId()).thenReturn("exec-1");
        when(unit.unitId()).thenReturn("unit-1");
        when(awaitCoordinator.getUnit("tenant-1", "unit-1")).thenReturn(Uni.createFrom().item(unit));
    }

    private AwaitInteractionRecord unresolvedItem(int index) {
        return itemAwaitRecord(index, AwaitInteractionStatus.DISPATCHED, "pending");
    }

    @Test
    void correlationReadReturnsTheAwaitAndItsOriginalExecutionRelease() {
        when(orchestratorConfig.mode()).thenReturn(OrchestratorMode.QUEUE_ASYNC);
        var interaction = itemAwaitRecord(0, AwaitInteractionStatus.COMPLETED, "approved");
        when(awaitCoordinator.getInteractionByCorrelation("tenant-1", interaction.correlationId()))
            .thenReturn(Uni.createFrom().item(Optional.of(interaction)));
        ExecutionRecord<Object, Object> execution = mock(ExecutionRecord.class);
        when(execution.pipelineId()).thenReturn("pipeline-1");
        when(execution.contractVersion()).thenReturn("contract-1");
        when(execution.releaseVersion()).thenReturn("release-1");
        when(executionStateStore.getExecution("tenant-1", interaction.executionId()))
            .thenReturn(Uni.createFrom().item(Optional.of(execution)));

        var checkpoint = coordinator.getAwaitSemanticCheckpointByCorrelation("tenant-1", interaction.correlationId())
            .await().indefinitely().orElseThrow();
        assertEquals(interaction.interactionId(), checkpoint.interactionId());
        assertEquals(interaction.correlationId(), checkpoint.correlationId());
        assertEquals("release-1", checkpoint.releaseVersion());
    }

    @Test
    void semanticCheckpointReadsApplyTenantAdmissionBeforeStorageAccess() {
        when(orchestratorConfig.mode()).thenReturn(OrchestratorMode.QUEUE_ASYNC);
        ControlPlaneAdmissionPolicy policy = mock(ControlPlaneAdmissionPolicy.class);
        coordinator.controlPlaneAdmissionPolicy = policy;
        when(policy.admit(any())).thenReturn(ControlPlaneAdmissionDecision.deny(
            ControlPlaneAdmissionDecision.TENANT_NOT_ALLOWED,
            "tenant denied"));

        assertThrows(ControlPlaneAdmissionException.class, () -> coordinator
            .getAwaitSemanticCheckpoint("tenant-denied", "interaction-1")
            .await().indefinitely());
        assertThrows(ControlPlaneAdmissionException.class, () -> coordinator
            .getAwaitSemanticCheckpointByCorrelation("tenant-denied", "correlation-1")
            .await().indefinitely());
        assertThrows(ControlPlaneAdmissionException.class, () -> coordinator
            .getAwaitSemanticCheckpoints("tenant-denied", "exec-1", 10)
            .await().indefinitely());

        ArgumentCaptor<ControlPlaneAdmissionRequest> requests =
            ArgumentCaptor.forClass(ControlPlaneAdmissionRequest.class);
        assertThrows(ControlPlaneAdmissionException.class, () -> coordinator
            .getCurrentAwaitSemanticCheckpoint("tenant-denied", "exec-1").await().indefinitely());
        assertThrows(ControlPlaneAdmissionException.class, () -> coordinator
            .getCurrentAwaitSemanticCheckpoint("tenant-denied", "exec-1", Optional.empty()).await().indefinitely());
        verify(policy, times(5)).admit(requests.capture());
        assertTrue(requests.getAllValues().stream().allMatch(request ->
            request.operation() == ControlPlaneAdmissionOperation.READ_AWAIT_SEMANTIC_CHECKPOINT));
        verifyNoInteractions(awaitCoordinator);
        verify(executionStateStore, never()).getExecution(any(), any());
    }

    @Test
    void initializeQueueModeFailsFastWhenSelectedProviderReportsStartupError() {
        when(orchestratorConfig.mode()).thenReturn(OrchestratorMode.QUEUE_ASYNC);
        when(orchestratorConfig.stateProvider()).thenReturn("dynamo");
        when(orchestratorConfig.dispatcherProvider()).thenReturn("event");
        when(orchestratorConfig.dlqProvider()).thenReturn("log");
        when(orchestratorConfig.strictStartup()).thenReturn(true);

        ExecutionStateStore unconfiguredStore = mock(ExecutionStateStore.class);
        when(unconfiguredStore.providerName()).thenReturn("dynamo");
        when(unconfiguredStore.supportsLeaseRenewal()).thenReturn(true);
        when(unconfiguredStore.startupValidationError()).thenReturn(Optional.of("table name is required"));
        when(executionStateStores.stream()).thenReturn(Stream.of(unconfiguredStore));
        when(workDispatchers.stream()).thenReturn(Stream.of(new EventWorkDispatcher()));
        when(deadLetterPublishers.stream()).thenReturn(Stream.of(new LoggingDeadLetterPublisher()));

        IllegalStateException error = assertThrows(IllegalStateException.class, coordinator::initializeQueueMode);
        assertTrue(error.getMessage().contains("ExecutionStateStore(dynamo)"));
    }

    @Test
    void initializeQueueModeFailsFastWhenSelectedStoreCannotRenewLeases() {
        when(orchestratorConfig.mode()).thenReturn(OrchestratorMode.QUEUE_ASYNC);
        when(orchestratorConfig.stateProvider()).thenReturn("legacy");
        when(orchestratorConfig.dispatcherProvider()).thenReturn("event");
        when(orchestratorConfig.dlqProvider()).thenReturn("log");
        when(orchestratorConfig.strictStartup()).thenReturn(true);
        when(executionStateStore.providerName()).thenReturn("legacy");
        when(executionStateStore.supportsLeaseRenewal()).thenReturn(false);
        when(executionStateStore.startupValidationError()).thenReturn(Optional.empty());

        when(executionStateStores.stream()).thenReturn(Stream.of(executionStateStore));
        when(workDispatchers.stream()).thenReturn(Stream.of(new EventWorkDispatcher()));
        when(deadLetterPublishers.stream()).thenReturn(Stream.of(new LoggingDeadLetterPublisher()));

        IllegalStateException error = assertThrows(IllegalStateException.class, coordinator::initializeQueueMode);

        assertTrue(error.getMessage().contains("live lease renewal is not supported"));
    }

    @Test
    void sweepOnceEmitsProviderReadinessFailureFromUni() {
        configureProviderReadinessFailure();

        Uni<CoordinatorSweepResult> sweep = assertDoesNotThrow(() -> coordinator.sweepOnce(123L));
        IllegalStateException error = assertThrows(IllegalStateException.class, () -> sweep.await().indefinitely());

        assertTrue(error.getMessage().contains("Queue async provider startup validation failed"));
    }

    @Test
    void completeAwaitEmitsProviderReadinessFailureFromUni() {
        configureProviderReadinessFailure();
        AwaitCompletionCommand command = new AwaitCompletionCommand(
            "tenant-1",
            "interaction-1",
            null,
            null,
            java.util.Map.of("value", "approved"),
            "user-1",
            System.currentTimeMillis());

        Uni<AwaitCompletionResult> completion = assertDoesNotThrow(() -> coordinator.completeAwait(command));
        IllegalStateException error = assertThrows(
            IllegalStateException.class,
            () -> completion.await().indefinitely());

        assertTrue(error.getMessage().contains("Queue async provider startup validation failed"));
    }

    @Test
    void processExecutionWorkItemEmitsProviderReadinessFailureFromUni() {
        configureProviderReadinessFailure();

        Uni<Void> processing = assertDoesNotThrow(() -> coordinator.processExecutionWorkItem(
            new ExecutionWorkItem("tenant-1", "execution-1"),
            command -> Uni.createFrom().failure(new AssertionError("worker must not be invoked"))));
        IllegalStateException error = assertThrows(
            IllegalStateException.class,
            () -> processing.await().indefinitely());

        assertTrue(error.getMessage().contains("Queue async provider startup validation failed"));
    }

    @Test
    void queryPendingAwaitInteractionsEmitsProviderReadinessFailureFromUni() {
        configureProviderReadinessFailure();

        Uni<List<AwaitInteractionRecord>> query = assertDoesNotThrow(
            () -> coordinator.queryPendingAwaitInteractions("tenant-1", null, null, null, 10));
        IllegalStateException error = assertThrows(
            IllegalStateException.class,
            () -> query.await().indefinitely());

        assertTrue(error.getMessage().contains("Queue async provider startup validation failed"));
    }

    @Test
    void directActionAndQueueInitializationOnlyInitializeProviders() {
        when(orchestratorConfig.mode()).thenReturn(OrchestratorMode.QUEUE_ASYNC);
        coordinator.executionStateStore = null;
        coordinator.workDispatcher = null;
        coordinator.deadLetterPublisher = null;
        when(executionStateStore.providerName()).thenReturn("memory");
        when(workDispatcher.providerName()).thenReturn("memory");
        when(deadLetterPublisher.providerName()).thenReturn("log");
        when(executionStateStore.startupValidationError()).thenReturn(Optional.empty());
        when(workDispatcher.startupValidationError()).thenReturn(Optional.empty());
        when(deadLetterPublisher.startupValidationError()).thenReturn(Optional.empty());
        when(executionStateStores.stream()).thenReturn(Stream.of(executionStateStore));
        when(workDispatchers.stream()).thenReturn(Stream.of(workDispatcher));
        when(deadLetterPublishers.stream()).thenReturn(Stream.of(deadLetterPublisher));
        ExecutionRecord<Object, Object> record = createRecord("tenant-1", "exec-1", "key-1");
        when(executionStateStore.getExecution("tenant-1", "exec-1"))
            .thenReturn(Uni.createFrom().item(Optional.of(record)));

        ExecutionStatusDto dto = coordinator.getExecutionStatus("tenant-1", "exec-1").await().indefinitely();

        assertEquals("exec-1", dto.executionId());
        assertSame(executionStateStore, coordinator.executionStateStore);
        assertSame(workDispatcher, coordinator.workDispatcher);
        coordinator.initializeQueueMode();
        coordinator.initializeQueueMode();

        verify(executionStateStores, times(1)).stream();
        verify(workDispatchers, times(1)).stream();
        verify(deadLetterPublishers, times(1)).stream();
    }

    @Test
    void getExecutionStatusReturnsRecordStateInQueueMode() {
        when(orchestratorConfig.mode()).thenReturn(OrchestratorMode.QUEUE_ASYNC);
        ExecutionRecord<Object, Object> record = new ExecutionRecord<>(
            "tenant-1",
            "exec-1",
            "key-1",
            ExecutionResultShape.SINGLE,
            ExecutionStatus.RUNNING,
            1L,
            0,
            0,
            null,
            0L,
            0L,
            null,
            "input",
            null,
            null,
            null,
            null,
            1L,
            1L,
            99999999L);
        when(executionStateStore.getExecution("tenant-1", "exec-1"))
            .thenReturn(Uni.createFrom().item(Optional.of(record)));

        ExecutionStatusDto dto = coordinator.getExecutionStatus("tenant-1", "exec-1").await().indefinitely();

        assertNotNull(dto);
        assertEquals("exec-1", dto.executionId());
        assertEquals(ExecutionStatus.RUNNING, dto.status());
        verify(executionStateStore).getExecution("tenant-1", "exec-1");
    }

    @Test
    void redriveExecutionQueuesTerminalDlqWithOriginalExecutionId() {
        when(orchestratorConfig.mode()).thenReturn(OrchestratorMode.QUEUE_ASYNC);
        ExecutionRecord<Object, Object> terminal = recordWithStatus(
            createRecord(
                "tenant-1",
                "exec-redrive",
                "key-redrive",
                "pipeline-a",
                "contract-a",
                "release-a",
                ExecutionResultShape.SINGLE),
            ExecutionStatus.DLQ,
            4L,
            2);
        ExecutionRecord<Object, Object> redriven = recordWithStatus(terminal, ExecutionStatus.QUEUED, 5L, 3);

        when(executionStateStore.getExecution("tenant-1", "exec-redrive"))
            .thenReturn(Uni.createFrom().item(Optional.of(terminal)));
        when(executionStateStore.redriveTerminalExecution(
                org.mockito.ArgumentMatchers.eq("tenant-1"),
                org.mockito.ArgumentMatchers.eq("exec-redrive"),
                org.mockito.ArgumentMatchers.eq(4L),
                org.mockito.ArgumentMatchers.eq(false),
                org.mockito.ArgumentMatchers.startsWith("redrive:"),
                org.mockito.ArgumentMatchers.anyLong()))
            .thenReturn(Uni.createFrom().item(Optional.of(redriven)));
        when(workDispatcher.enqueueNow(any())).thenReturn(Uni.createFrom().voidItem());

        ExecutionRedriveResult result = coordinator.redriveExecution(
                "tenant-1",
                "exec-redrive",
                null,
                false,
                "operator checked downstream idempotency")
            .await().indefinitely();

        assertEquals("exec-redrive", result.executionId());
        assertEquals(ExecutionStatus.DLQ, result.previousStatus());
        assertEquals(ExecutionStatus.QUEUED, result.status());
        assertEquals("pipeline-a", result.pipelineId());
        assertEquals("contract-a", result.contractVersion());
        assertEquals("release-a", result.releaseVersion());
        assertEquals(3, result.attempt());
        verify(workDispatcher).enqueueNow(new ExecutionWorkItem("tenant-1", "exec-redrive"));
    }

    @Test
    void redriveExecutionRejectsFailedWithoutExplicitAllowFlag() {
        when(orchestratorConfig.mode()).thenReturn(OrchestratorMode.QUEUE_ASYNC);
        ExecutionRecord<Object, Object> failed = recordWithStatus(
            createRecord("tenant-1", "exec-failed", "key-failed"),
            ExecutionStatus.FAILED,
            2L,
            1);
        when(executionStateStore.getExecution("tenant-1", "exec-failed"))
            .thenReturn(Uni.createFrom().item(Optional.of(failed)));

        assertThrows(IllegalStateException.class, () -> coordinator.redriveExecution(
                "tenant-1",
                "exec-failed",
                null,
                false,
                "operator retry")
            .await().indefinitely());

        verify(executionStateStore, never()).redriveTerminalExecution(
            any(), any(), org.mockito.ArgumentMatchers.anyLong(), org.mockito.ArgumentMatchers.anyBoolean(), any(), org.mockito.ArgumentMatchers.anyLong());
        verify(workDispatcher, never()).enqueueNow(any());
    }

    @Test
    void redriveExecutionRejectsStaleExpectedVersion() {
        when(orchestratorConfig.mode()).thenReturn(OrchestratorMode.QUEUE_ASYNC);
        ExecutionRecord<Object, Object> terminal = recordWithStatus(
            createRecord("tenant-1", "exec-stale", "key-stale"),
            ExecutionStatus.DLQ,
            7L,
            1);
        when(executionStateStore.getExecution("tenant-1", "exec-stale"))
            .thenReturn(Uni.createFrom().item(Optional.of(terminal)));

        assertThrows(IllegalStateException.class, () -> coordinator.redriveExecution(
                "tenant-1",
                "exec-stale",
                6L,
                false,
                "operator retry")
            .await().indefinitely());

        verify(executionStateStore, never()).redriveTerminalExecution(
            any(), any(), org.mockito.ArgumentMatchers.anyLong(), org.mockito.ArgumentMatchers.anyBoolean(), any(), org.mockito.ArgumentMatchers.anyLong());
        verify(workDispatcher, never()).enqueueNow(any());
    }

    @Test
    void executePipelineAsyncExplicitIdentityOverloadDelegatesToSubmissionFlow() {
        configureQueueModeDefaults();
        PipelineReleaseRecord release = mock(PipelineReleaseRecord.class);
        when(release.contractVersion()).thenReturn("contract-explicit");
        when(release.contract()).thenReturn(PipelineContractDescriptor.localFallback());
        when(releaseRegistry.get("tenant-1", "pipeline-explicit", "release-explicit"))
            .thenReturn(Uni.createFrom().item(Optional.of(release)));
        when(executionStateStore.createOrGetExecution(any()))
            .thenReturn(Uni.createFrom().item(new CreateExecutionResult(
                createRecord("tenant-1", "exec-explicit", "key-explicit"),
                true)));

        coordinator.executePipelineAsync(
                "input",
                "tenant-1",
                "client-key",
                false,
                "pipeline-explicit",
                "contract-explicit",
                "release-explicit")
            .await().indefinitely();

        ArgumentCaptor<org.pipelineframework.orchestrator.ExecutionCreateCommand> captor =
            ArgumentCaptor.forClass(org.pipelineframework.orchestrator.ExecutionCreateCommand.class);
        verify(executionStateStore).createOrGetExecution(captor.capture());
        assertEquals("pipeline-explicit", captor.getValue().pipelineId());
        assertEquals("contract-explicit", captor.getValue().contractVersion());
        assertEquals("release-explicit", captor.getValue().releaseVersion());
    }

    @Test
    void sweepOnceRedispatchesPersistedDueExecutionsAndReturnsSummary() {
        when(orchestratorConfig.mode()).thenReturn(OrchestratorMode.QUEUE_ASYNC);
        when(orchestratorConfig.sweepLimit()).thenReturn(100);
        when(awaitCoordinator.findDueTimeoutConsequences(org.mockito.ArgumentMatchers.anyLong(), org.mockito.ArgumentMatchers.eq(100)))
            .thenReturn(Uni.createFrom().item(java.util.List.of()));
        when(awaitCoordinator.findTimedOut(org.mockito.ArgumentMatchers.anyLong(), org.mockito.ArgumentMatchers.eq(100)))
            .thenReturn(Uni.createFrom().item(java.util.List.of()));
        when(executionStateStore.findDueExecutions(org.mockito.ArgumentMatchers.anyLong(), org.mockito.ArgumentMatchers.anyInt()))
            .thenReturn(Uni.createFrom().item(java.util.List.of(
                createRecord("tenant-a", "exec-5", "key-5"),
                createRecord("tenant-b", "exec-6", "key-6"))));
        when(workDispatcher.enqueueNow(any())).thenReturn(Uni.createFrom().voidItem());

        CoordinatorSweepResult result = coordinator.sweepOnce(1000L).await().indefinitely();

        ArgumentCaptor<ExecutionWorkItem> itemCaptor = ArgumentCaptor.forClass(ExecutionWorkItem.class);
        verify(workDispatcher, times(2)).enqueueNow(itemCaptor.capture());
        assertEquals(new CoordinatorSweepResult(1000L, 100, 0, 2), result);
    }

    @Test
    void hostedSweepTraversesRealControlPlaneWithoutResolvingCurrentApplicationContinuation() {
        when(orchestratorConfig.mode()).thenReturn(OrchestratorMode.QUEUE_ASYNC);
        when(orchestratorConfig.sweepLimit()).thenReturn(10);
        when(awaitCoordinator.findDueTimeoutConsequences(1000L, 10)).thenReturn(Uni.createFrom().item(List.of()));
        when(awaitCoordinator.findTimedOut(1000L, 10)).thenReturn(Uni.createFrom().item(List.of()));
        when(executionStateStore.findDueExecutions(1000L, 10)).thenReturn(Uni.createFrom().item(List.of()));
        var command = new org.pipelineframework.orchestrator.AwaitItemContinuationCommand(
            "tenant-a", "execution-a", "unit-a", "interaction-a", 0, 1, 1000L);
        when(awaitCoordinator.findDueItemContinuations(1000L, 10)).thenReturn(Uni.createFrom().item(List.of(command)));
        var controlPlane = new LocalPipelineControlPlane();
        controlPlane.queueAsyncCoordinator = coordinator;
        // No current application execution service is installed: this path must never resolve its local steps.
        var selected = new java.util.ArrayList<org.pipelineframework.orchestrator.AwaitItemContinuationCommand>();
        var result = controlPlane.sweepOnce(1000L, due -> {
            selected.add(due);
            return Uni.createFrom().item(org.pipelineframework.orchestrator.AwaitItemContinuationResult.completed(due));
        }).await().indefinitely();
        assertEquals(List.of(command), selected);
        assertEquals(new CoordinatorSweepResult(1000L, 10, 0, 0), result);
        verify(awaitCoordinator, never()).getUnit(any(), any());
        verify(awaitCoordinator, never()).completeItemContinuation(any());
        verify(awaitCoordinator, never()).rescheduleItemContinuation(any(), org.mockito.ArgumentMatchers.anyInt(), org.mockito.ArgumentMatchers.anyLong());
    }

    @Test
    void processExecutionWorkItemMarksWaitingExternalWhenAwaitSuspends() {
        when(orchestratorConfig.mode()).thenReturn(OrchestratorMode.QUEUE_ASYNC);
        when(orchestratorConfig.leaseMs()).thenReturn(1000L);
        InMemoryControlPlaneJournal journal = new InMemoryControlPlaneJournal();
        coordinator.segmentBoundaryLedger = new SegmentBoundaryLedger(journal);
        ExecutionRecord<Object, Object> claimed = createRecord("tenant-1", "exec-await", "key-await");
        when(executionStateStore.claimLease(any(), any(), any(), org.mockito.ArgumentMatchers.anyLong(), org.mockito.ArgumentMatchers.anyLong()))
            .thenReturn(Uni.createFrom().item(Optional.of(claimed)));
        when(executionStateStore.markWaitingExternal(
                org.mockito.ArgumentMatchers.eq("tenant-1"),
                org.mockito.ArgumentMatchers.eq("exec-await"),
                org.mockito.ArgumentMatchers.eq(0L),
                org.mockito.ArgumentMatchers.eq("exec-await:0:0"),
                org.mockito.ArgumentMatchers.eq("unit-1"),
                org.mockito.ArgumentMatchers.eq(0),
                org.mockito.ArgumentMatchers.anyLong()))
            .thenReturn(Uni.createFrom().item(Optional.of(claimed)));
        when(awaitCoordinator.getUnit("tenant-1", "unit-1"))
            .thenReturn(Uni.createFrom().item(awaitUnit("unit-1", AwaitUnitStatus.WAITING_EXTERNAL, 1, 0, false, null)));

        coordinator.processExecutionWorkItem(
                new ExecutionWorkItem("tenant-1", "exec-await"),
                command -> Uni.createFrom().item(TransitionResultEnvelope.waiting(new TransitionAwaitSuspension(
                    "tenant-1",
                    "exec-await",
                    "unit-1",
                    0))))
            .await().indefinitely();

        verify(executionStateStore).markWaitingExternal(
            org.mockito.ArgumentMatchers.eq("tenant-1"),
            org.mockito.ArgumentMatchers.eq("exec-await"),
            org.mockito.ArgumentMatchers.eq(0L),
            org.mockito.ArgumentMatchers.eq("exec-await:0:0"),
            org.mockito.ArgumentMatchers.eq("unit-1"),
            org.mockito.ArgumentMatchers.eq(0),
            org.mockito.ArgumentMatchers.anyLong());
        verify(executionStateStore, never()).markAwaitCompleted(
            org.mockito.ArgumentMatchers.any(),
            org.mockito.ArgumentMatchers.any(),
            org.mockito.ArgumentMatchers.any(),
            org.mockito.ArgumentMatchers.anyInt(),
            org.mockito.ArgumentMatchers.anyLong());
        verify(workDispatcher, never()).enqueueNow(any());
        ControlPlaneProjection projection = journal.projection("tenant-1", "exec-await").await().indefinitely();
        assertTrue(projection.factKeys().contains("segment-suspended:exec-await:0:0:unit-1"));
        assertEquals(BoundaryUnitStatus.OPEN, projection.boundaries().get("unit-1").status());
    }

    @Test
    void processExecutionWorkItemReleasesResumeWhenAwaitUnitCompletedBeforeWaitingPersists() {
        when(orchestratorConfig.mode()).thenReturn(OrchestratorMode.QUEUE_ASYNC);
        when(orchestratorConfig.leaseMs()).thenReturn(1000L);
        ExecutionRecord<Object, Object> claimed = createRecord("tenant-1", "exec-await", "key-await");
        ExecutionRecord<Object, Object> waiting = new ExecutionRecord<>(
            "tenant-1",
            "exec-await",
            "key-await",
            ExecutionResultShape.SINGLE,
            ExecutionStatus.WAITING_EXTERNAL,
            1L,
            2,
            0,
            null,
            0L,
            Long.MAX_VALUE,
            "exec-await:0:0",
            "input",
            "unit-1",
            null,
            null,
            null,
            1L,
            2L,
            99999999L);
        ExecutionRecord<Object, Object> resumed = new ExecutionRecord<>(
            "tenant-1",
            "exec-await",
            "key-await",
            ExecutionResultShape.SINGLE,
            ExecutionStatus.QUEUED,
            2L,
            3,
            0,
            null,
            0L,
            3L,
            "exec-await:0:0",
            "input",
            "unit-1",
            null,
            null,
            null,
            1L,
            3L,
            99999999L);
        when(executionStateStore.claimLease(any(), any(), any(), org.mockito.ArgumentMatchers.anyLong(), org.mockito.ArgumentMatchers.anyLong()))
            .thenReturn(Uni.createFrom().item(Optional.of(claimed)));
        when(executionStateStore.markWaitingExternal(
                org.mockito.ArgumentMatchers.eq("tenant-1"),
                org.mockito.ArgumentMatchers.eq("exec-await"),
                org.mockito.ArgumentMatchers.eq(0L),
                org.mockito.ArgumentMatchers.eq("exec-await:0:0"),
                org.mockito.ArgumentMatchers.eq("unit-1"),
                org.mockito.ArgumentMatchers.eq(2),
                org.mockito.ArgumentMatchers.anyLong()))
            .thenReturn(Uni.createFrom().item(Optional.of(waiting)));
        when(awaitCoordinator.getUnit("tenant-1", "unit-1"))
            .thenReturn(Uni.createFrom().item(awaitUnit("unit-1", AwaitUnitStatus.COMPLETED, 10, 10, true, "interaction-1")));
        when(awaitCoordinator.suspensionSnapshot(any(AwaitSuspendedException.class)))
            .thenReturn(Uni.createFrom().item(new TransitionAwaitSuspension("tenant-1", "exec-await", "unit-1", 2)));
        when(executionStateStore.markAwaitCompleted(
                org.mockito.ArgumentMatchers.eq("tenant-1"),
                org.mockito.ArgumentMatchers.eq("exec-await"),
                org.mockito.ArgumentMatchers.eq("unit-1"),
                org.mockito.ArgumentMatchers.eq(3),
                org.mockito.ArgumentMatchers.anyLong()))
            .thenReturn(Uni.createFrom().item(Optional.of(resumed)));
        when(workDispatcher.enqueueNow(any())).thenReturn(Uni.createFrom().voidItem());

        coordinator.processExecutionWorkItem(
                new ExecutionWorkItem("tenant-1", "exec-await"),
                command -> Uni.createFrom().failure(new AwaitSuspendedException(
                    "tenant-1",
                    "exec-await",
                    "unit-1",
                    2)))
            .await().indefinitely();

        verify(executionStateStore).markAwaitCompleted(
            org.mockito.ArgumentMatchers.eq("tenant-1"),
            org.mockito.ArgumentMatchers.eq("exec-await"),
            org.mockito.ArgumentMatchers.eq("unit-1"),
            org.mockito.ArgumentMatchers.eq(3),
            org.mockito.ArgumentMatchers.anyLong());
        verify(workDispatcher).enqueueNow(new ExecutionWorkItem("tenant-1", "exec-await"));
        ArgumentCaptor<AwaitReplayLifecycleEvent> lifecycleCaptor =
            ArgumentCaptor.forClass(AwaitReplayLifecycleEvent.class);
        verify(telemetry, org.mockito.Mockito.times(2)).recordAwaitLifecycle(lifecycleCaptor.capture());
        assertEquals(
            List.of(AwaitReplayLifecycleEvent.EXECUTION_WAITING, AwaitReplayLifecycleEvent.RESUME_RELEASED),
            lifecycleCaptor.getAllValues().stream().map(AwaitReplayLifecycleEvent::eventName).toList());
    }

    @Test
    void processExecutionWorkItemMarksWaitingExternalWhenAwaitSuspensionIsWrapped() {
        when(orchestratorConfig.mode()).thenReturn(OrchestratorMode.QUEUE_ASYNC);
        when(orchestratorConfig.leaseMs()).thenReturn(1000L);
        ExecutionRecord<Object, Object> claimed = createRecord("tenant-1", "exec-await", "key-await");
        when(executionStateStore.claimLease(any(), any(), any(), org.mockito.ArgumentMatchers.anyLong(), org.mockito.ArgumentMatchers.anyLong()))
            .thenReturn(Uni.createFrom().item(Optional.of(claimed)));
        when(executionStateStore.markWaitingExternal(
                org.mockito.ArgumentMatchers.eq("tenant-1"),
                org.mockito.ArgumentMatchers.eq("exec-await"),
                org.mockito.ArgumentMatchers.eq(0L),
                org.mockito.ArgumentMatchers.eq("exec-await:0:0"),
                org.mockito.ArgumentMatchers.eq("unit-1"),
                org.mockito.ArgumentMatchers.eq(0),
                org.mockito.ArgumentMatchers.anyLong()))
            .thenReturn(Uni.createFrom().item(Optional.of(claimed)));
        when(awaitCoordinator.suspensionSnapshot(any(AwaitSuspendedException.class)))
            .thenReturn(Uni.createFrom().item(new TransitionAwaitSuspension("tenant-1", "exec-await", "unit-1", 0)));
        when(awaitCoordinator.getUnit("tenant-1", "unit-1"))
            .thenReturn(Uni.createFrom().item(awaitUnit("unit-1", AwaitUnitStatus.WAITING_EXTERNAL, 1, 0, false, null)));

        coordinator.processExecutionWorkItem(
                new ExecutionWorkItem("tenant-1", "exec-await"),
                command -> Uni.createFrom().failure(new IllegalStateException(
                    "wrapped await failure",
                    new AwaitSuspendedException("tenant-1", "exec-await", "unit-1", 0))))
            .await().indefinitely();

        verify(executionStateStore).markWaitingExternal(
            org.mockito.ArgumentMatchers.eq("tenant-1"),
            org.mockito.ArgumentMatchers.eq("exec-await"),
            org.mockito.ArgumentMatchers.eq(0L),
            org.mockito.ArgumentMatchers.eq("exec-await:0:0"),
            org.mockito.ArgumentMatchers.eq("unit-1"),
            org.mockito.ArgumentMatchers.eq(0),
            org.mockito.ArgumentMatchers.anyLong());
        verify(workDispatcher, never()).enqueueNow(any());
    }

    @Test
    void processExecutionWorkItemFailsWhenWaitingExternalTransitionCannotBePersisted() {
        when(orchestratorConfig.mode()).thenReturn(OrchestratorMode.QUEUE_ASYNC);
        when(orchestratorConfig.leaseMs()).thenReturn(1000L);
        ExecutionRecord<Object, Object> claimed = createRecord("tenant-1", "exec-await", "key-await");
        when(executionStateStore.claimLease(any(), any(), any(), org.mockito.ArgumentMatchers.anyLong(), org.mockito.ArgumentMatchers.anyLong()))
            .thenReturn(Uni.createFrom().item(Optional.of(claimed)));
        when(executionStateStore.markWaitingExternal(
                org.mockito.ArgumentMatchers.eq("tenant-1"),
                org.mockito.ArgumentMatchers.eq("exec-await"),
                org.mockito.ArgumentMatchers.eq(0L),
                org.mockito.ArgumentMatchers.eq("exec-await:0:0"),
                org.mockito.ArgumentMatchers.eq("unit-1"),
                org.mockito.ArgumentMatchers.eq(0),
                org.mockito.ArgumentMatchers.anyLong()))
            .thenReturn(Uni.createFrom().item(Optional.empty()));
        when(orchestratorConfig.maxRetries()).thenReturn(0);
        when(executionStateStore.markTerminalFailure(
                org.mockito.ArgumentMatchers.eq("tenant-1"),
                org.mockito.ArgumentMatchers.eq("exec-await"),
                org.mockito.ArgumentMatchers.eq(0L),
                org.mockito.ArgumentMatchers.eq(ExecutionStatus.FAILED),
                org.mockito.ArgumentMatchers.eq("exec-await:0:0"),
                org.mockito.ArgumentMatchers.anyString(),
                org.mockito.ArgumentMatchers.contains("WAITING_EXTERNAL"),
                org.mockito.ArgumentMatchers.anyLong()))
            .thenReturn(Uni.createFrom().item(Optional.of(claimed)));
        when(deadLetterPublisher.publish(any())).thenReturn(Uni.createFrom().voidItem());

        coordinator.processExecutionWorkItem(
                new ExecutionWorkItem("tenant-1", "exec-await"),
                command -> Uni.createFrom().item(TransitionResultEnvelope.waiting(new TransitionAwaitSuspension(
                    "tenant-1",
                    "exec-await",
                    "unit-1",
                    0))))
            .await().indefinitely();

        verify(deadLetterPublisher).publish(any());
    }

    @Test
    void processExecutionWorkItemPersistsCollectedStreamingOutputs() {
        when(orchestratorConfig.mode()).thenReturn(OrchestratorMode.QUEUE_ASYNC);
        when(orchestratorConfig.leaseMs()).thenReturn(1000L);
        InMemoryControlPlaneJournal journal = new InMemoryControlPlaneJournal();
        coordinator.segmentBoundaryLedger = new SegmentBoundaryLedger(journal);
        ExecutionRecord<Object, Object> claimed = createRecord(
            "tenant-1",
            "exec-stream",
            "key-stream",
            ExecutionResultShape.MATERIALIZED_MULTI);
        ExecutionRecord<Object, Object> succeeded = new ExecutionRecord<>(
            "tenant-1",
            "exec-stream",
            "key-stream",
            ExecutionResultShape.MATERIALIZED_MULTI,
            ExecutionStatus.SUCCEEDED,
            1L,
            0,
            0,
            null,
            0L,
            0L,
            null,
            null,
            null,
            List.of("out-1", "out-2"),
            null,
            null,
            1L,
            1L,
            99999999L);
        when(executionStateStore.claimLease(any(), any(), any(), org.mockito.ArgumentMatchers.anyLong(), org.mockito.ArgumentMatchers.anyLong()))
            .thenReturn(Uni.createFrom().item(Optional.of(claimed)));
        when(executionStateStore.markSucceeded(
                org.mockito.ArgumentMatchers.eq("tenant-1"),
                org.mockito.ArgumentMatchers.eq("exec-stream"),
                org.mockito.ArgumentMatchers.eq(0L),
                org.mockito.ArgumentMatchers.eq("exec-stream:0:0"),
                org.mockito.ArgumentMatchers.eq(List.of("out-1", "out-2")),
                org.mockito.ArgumentMatchers.anyLong()))
            .thenReturn(Uni.createFrom().item(Optional.of(succeeded)));

        coordinator.processExecutionWorkItem(
                new ExecutionWorkItem("tenant-1", "exec-stream"),
                command -> Uni.createFrom().item(TransitionResultEnvelope.completedInProcess(List.of("out-1", "out-2"))))
            .await().indefinitely();

        verify(executionStateStore).markSucceeded(
            org.mockito.ArgumentMatchers.eq("tenant-1"),
            org.mockito.ArgumentMatchers.eq("exec-stream"),
            org.mockito.ArgumentMatchers.eq(0L),
            org.mockito.ArgumentMatchers.eq("exec-stream:0:0"),
            org.mockito.ArgumentMatchers.eq(List.of("out-1", "out-2")),
            org.mockito.ArgumentMatchers.anyLong());
        ControlPlaneProjection projection = journal.projection("tenant-1", "exec-stream").await().indefinitely();
        assertTrue(projection.factKeys().contains("segment-attempt-started:exec-stream:0:0"));
        assertTrue(projection.factKeys().contains("segment-completed:exec-stream:0:0"));
        assertTrue(projection.factKeys().contains("run-succeeded:exec-stream"));
    }

    @Test
    void processExecutionWorkItemUsesStoredInputForAggregateAwaitItemContinuation() {
        when(orchestratorConfig.mode()).thenReturn(OrchestratorMode.QUEUE_ASYNC);
        when(orchestratorConfig.leaseMs()).thenReturn(1000L);
        List<String> aggregateInput = List.of("payment-output-1", "payment-output-2");
        ExecutionRecord<Object, Object> claimed = new ExecutionRecord<>(
            "tenant-1",
            "exec-aggregate",
            "key-aggregate",
            "local-pipeline",
            "local-bundle",
            ExecutionResultShape.MATERIALIZED_MULTI,
            ExecutionStatus.QUEUED,
            0L,
            7,
            0,
            null,
            0L,
            0L,
            null,
            aggregateInput,
            null,
            null,
            null,
            null,
            1L,
            1L,
            99999999L);
        when(executionStateStore.claimLease(any(), any(), any(), org.mockito.ArgumentMatchers.anyLong(), org.mockito.ArgumentMatchers.anyLong()))
            .thenReturn(Uni.createFrom().item(Optional.of(claimed)));
        when(executionStateStore.markSucceeded(
                org.mockito.ArgumentMatchers.eq("tenant-1"),
                org.mockito.ArgumentMatchers.eq("exec-aggregate"),
                org.mockito.ArgumentMatchers.eq(0L),
                org.mockito.ArgumentMatchers.eq("exec-aggregate:7:0"),
                org.mockito.ArgumentMatchers.eq(List.of("output-file")),
                org.mockito.ArgumentMatchers.anyLong()))
            .thenReturn(Uni.createFrom().item(Optional.of(claimed)));
        java.util.concurrent.atomic.AtomicReference<Object> workerInput = new java.util.concurrent.atomic.AtomicReference<>();

        coordinator.processExecutionWorkItem(
                new ExecutionWorkItem("tenant-1", "exec-aggregate"),
                envelope -> {
                    workerInput.set(envelope.toCommand(payloadCodec).inputPayload());
                    return Uni.createFrom().item(TransitionResultEnvelope.completedInProcess(List.of("output-file")));
                })
            .await().indefinitely();

        assertEquals(aggregateInput, workerInput.get());
        verify(awaitCoordinator, never()).loadResumePayload(any(), any());
        verify(executionStateStore).markSucceeded(
            org.mockito.ArgumentMatchers.eq("tenant-1"),
            org.mockito.ArgumentMatchers.eq("exec-aggregate"),
            org.mockito.ArgumentMatchers.eq(0L),
            org.mockito.ArgumentMatchers.eq("exec-aggregate:7:0"),
            org.mockito.ArgumentMatchers.eq(List.of("output-file")),
            org.mockito.ArgumentMatchers.anyLong());
    }

    @Test
    void processExecutionWorkItemPersistsDecodedInProcessOutputWithoutSerialization() {
        when(orchestratorConfig.mode()).thenReturn(OrchestratorMode.QUEUE_ASYNC);
        when(orchestratorConfig.leaseMs()).thenReturn(1000L);
        ExecutionRecord<Object, Object> claimed = createRecord("tenant-1", "exec-local", "key-local");
        NonSerializableOutput output = new NonSerializableOutput(new Object());
        when(executionStateStore.claimLease(any(), any(), any(), org.mockito.ArgumentMatchers.anyLong(), org.mockito.ArgumentMatchers.anyLong()))
            .thenReturn(Uni.createFrom().item(Optional.of(claimed)));
        when(executionStateStore.markSucceeded(
                org.mockito.ArgumentMatchers.eq("tenant-1"),
                org.mockito.ArgumentMatchers.eq("exec-local"),
                org.mockito.ArgumentMatchers.eq(0L),
                org.mockito.ArgumentMatchers.eq("exec-local:0:0"),
                org.mockito.ArgumentMatchers.any(),
                org.mockito.ArgumentMatchers.anyLong()))
            .thenReturn(Uni.createFrom().item(Optional.of(claimed)));

        coordinator.processExecutionWorkItem(
                new ExecutionWorkItem("tenant-1", "exec-local"),
                command -> Uni.createFrom().item(TransitionResultEnvelope.completedInProcess(List.of(output))))
            .await().indefinitely();

        ArgumentCaptor<Object> resultCaptor = ArgumentCaptor.forClass(Object.class);
        verify(executionStateStore).markSucceeded(
            org.mockito.ArgumentMatchers.eq("tenant-1"),
            org.mockito.ArgumentMatchers.eq("exec-local"),
            org.mockito.ArgumentMatchers.eq(0L),
            org.mockito.ArgumentMatchers.eq("exec-local:0:0"),
            resultCaptor.capture(),
            org.mockito.ArgumentMatchers.anyLong());
        List<?> persisted = assertInstanceOf(List.class, resultCaptor.getValue());
        assertEquals(output, persisted.getFirst());
    }

    @Test
    void processExecutionWorkItemPersistsRemoteSerializedOutputWithoutDecoding() {
        when(orchestratorConfig.mode()).thenReturn(OrchestratorMode.QUEUE_ASYNC);
        when(orchestratorConfig.leaseMs()).thenReturn(1000L);
        ExecutionRecord<Object, Object> claimed = createRecord("tenant-1", "exec-remote", "key-remote");
        SerializedTransitionPayload serialized = new SerializedTransitionPayload(
            "com.example.remote.NotOnCoordinatorClasspath",
            JsonTransitionPayloadCodec.ENCODING,
            "{\"value\":\"remote\"}");
        when(executionStateStore.claimLease(any(), any(), any(), org.mockito.ArgumentMatchers.anyLong(), org.mockito.ArgumentMatchers.anyLong()))
            .thenReturn(Uni.createFrom().item(Optional.of(claimed)));
        when(executionStateStore.markSucceeded(
                org.mockito.ArgumentMatchers.eq("tenant-1"),
                org.mockito.ArgumentMatchers.eq("exec-remote"),
                org.mockito.ArgumentMatchers.eq(0L),
                org.mockito.ArgumentMatchers.eq("exec-remote:0:0"),
                org.mockito.ArgumentMatchers.any(),
                org.mockito.ArgumentMatchers.anyLong()))
            .thenReturn(Uni.createFrom().item(Optional.of(claimed)));

        coordinator.processExecutionWorkItem(
                new ExecutionWorkItem("tenant-1", "exec-remote"),
                command -> Uni.createFrom().item(new TransitionResultEnvelope(
                    TransitionWorkerOutcome.COMPLETED,
                    List.of(serialized),
                    null,
                    null)))
            .await().indefinitely();

        ArgumentCaptor<Object> resultCaptor = ArgumentCaptor.forClass(Object.class);
        verify(executionStateStore).markSucceeded(
            org.mockito.ArgumentMatchers.eq("tenant-1"),
            org.mockito.ArgumentMatchers.eq("exec-remote"),
            org.mockito.ArgumentMatchers.eq(0L),
            org.mockito.ArgumentMatchers.eq("exec-remote:0:0"),
            resultCaptor.capture(),
            org.mockito.ArgumentMatchers.anyLong());
        List<?> persisted = assertInstanceOf(List.class, resultCaptor.getValue());
        assertEquals(serialized, persisted.getFirst());
    }

    @Test
    void processExecutionWorkItemPublishesDecodedRemoteOutputWhenObjectPublishConfigured() {
        when(orchestratorConfig.mode()).thenReturn(OrchestratorMode.QUEUE_ASYNC);
        when(orchestratorConfig.leaseMs()).thenReturn(1000L);
        InMemoryControlPlaneJournal journal = new InMemoryControlPlaneJournal();
        coordinator.segmentBoundaryLedger = new SegmentBoundaryLedger(journal);
        ExecutionRecord<Object, Object> claimed = createRecord("tenant-1", "exec-publish", "key-publish");
        SerializedTransitionPayload serialized = payloadCodec.encode("published-output");
        ObjectPublishCompletionService publishService = mock(ObjectPublishCompletionService.class);
        AtomicReference<List<?>> publishedItems = new AtomicReference<>();
        coordinator.objectPublishCompletionService = publishService;
        when(executionStateStore.claimLease(any(), any(), any(), org.mockito.ArgumentMatchers.anyLong(), org.mockito.ArgumentMatchers.anyLong()))
            .thenReturn(Uni.createFrom().item(Optional.of(claimed)));
        when(publishService.enabled()).thenReturn(true);
        when(publishService.publishIfConfigured(org.mockito.ArgumentMatchers.<Supplier<List<?>>>any()))
            .thenAnswer(invocation -> {
                Supplier<List<?>> supplier = invocation.getArgument(0);
                publishedItems.set(supplier.get());
                return Uni.createFrom().voidItem();
            });
        when(executionStateStore.markSucceeded(
                org.mockito.ArgumentMatchers.eq("tenant-1"),
                org.mockito.ArgumentMatchers.eq("exec-publish"),
                org.mockito.ArgumentMatchers.eq(0L),
                org.mockito.ArgumentMatchers.eq("exec-publish:0:0"),
                org.mockito.ArgumentMatchers.any(),
                org.mockito.ArgumentMatchers.anyLong()))
            .thenReturn(Uni.createFrom().item(Optional.of(claimed)));

        coordinator.processExecutionWorkItem(
                new ExecutionWorkItem("tenant-1", "exec-publish"),
                command -> Uni.createFrom().item(new TransitionResultEnvelope(
                    TransitionWorkerOutcome.COMPLETED,
                    List.of(serialized),
                    null,
                    null)))
            .await().indefinitely();

        assertEquals(List.of("published-output"), publishedItems.get());
        ArgumentCaptor<Object> resultCaptor = ArgumentCaptor.forClass(Object.class);
        verify(executionStateStore).markSucceeded(
            org.mockito.ArgumentMatchers.eq("tenant-1"),
            org.mockito.ArgumentMatchers.eq("exec-publish"),
            org.mockito.ArgumentMatchers.eq(0L),
            org.mockito.ArgumentMatchers.eq("exec-publish:0:0"),
            resultCaptor.capture(),
            org.mockito.ArgumentMatchers.anyLong());
        List<?> persisted = assertInstanceOf(List.class, resultCaptor.getValue());
        assertEquals(serialized, persisted.getFirst());
        ControlPlaneProjection projection = journal.projection("tenant-1", "exec-publish").await().indefinitely();
        assertTrue(projection.terminalPublicationKeys()
            .contains("terminal-publication-completed:exec-publish:terminal-output:object-publish:exec-publish:terminal-output:object-publish:terminal-publication"));
    }

    @Test
    void transitionCommandUsesExecutionPinnedReleaseIdentity() {
        ClaimedSegment segment = ClaimedSegment.from(createRecord(
                "tenant-1",
                "exec-bundle",
                "key-bundle",
                "org.example.pinned",
                "sha256:contract",
                "sha256:release",
                ExecutionResultShape.SINGLE));
        var envelope = segment.transitionCommand("input", payloadCodec);

        assertEquals("org.example.pinned", envelope.pipelineId());
        assertEquals("sha256:contract", envelope.contractVersion());
        assertEquals("sha256:release", envelope.releaseVersion());
        assertEquals("exec-bundle:0:0", envelope.traceId());
    }

    @Test
    void processExecutionWorkItemDoesNotClaimLeaseWhenAdmissionIsSaturated() {
        when(orchestratorConfig.mode()).thenReturn(OrchestratorMode.QUEUE_ASYNC);
        when(workerConfig.maxInFlight()).thenReturn(1);
        when(workDispatcher.enqueueDelayed(any(), org.mockito.ArgumentMatchers.eq(Duration.ofMillis(25))))
            .thenReturn(Uni.createFrom().voidItem());
        when(workerConfig.saturatedDelay()).thenReturn(Duration.ofMillis(25));
        TransitionWorkerExecutor executor = new TransitionWorkerExecutor(
            orchestratorConfig,
            new PipelineInvocationRuntime());
        coordinator.transitionWorkerExecutor = executor;
        TransitionWorkerExecutor.TransitionAdmission heldPermit = executor.tryAdmit().orElseThrow();

        try {
            coordinator.processExecutionWorkItem(
                    new ExecutionWorkItem("tenant-1", "exec-saturated"),
                    command -> Uni.createFrom().item(TransitionResultEnvelope.completed(payloadCodec, List.of())))
                .await().indefinitely();
        } finally {
            heldPermit.close();
        }

        verify(executionStateStore, never()).claimLease(
            any(),
            any(),
            any(),
            org.mockito.ArgumentMatchers.anyLong(),
            org.mockito.ArgumentMatchers.anyLong());
        verify(workDispatcher).enqueueDelayed(
            org.mockito.ArgumentMatchers.eq(new ExecutionWorkItem("tenant-1", "exec-saturated")),
            org.mockito.ArgumentMatchers.eq(Duration.ofMillis(25)));
    }

    @Test
    void processExecutionWorkItemDoesNotClaimLeaseWhenTenantQuotaIsSaturated() {
        when(orchestratorConfig.mode()).thenReturn(OrchestratorMode.QUEUE_ASYNC);
        when(workerConfig.maxInFlight()).thenReturn(64);
        when(workerConfig.saturatedDelay()).thenReturn(Duration.ofMillis(25));
        when(workDispatcher.enqueueDelayed(any(), org.mockito.ArgumentMatchers.eq(Duration.ofMillis(25))))
            .thenReturn(Uni.createFrom().voidItem());
        PipelineOrchestratorConfig.TenancyConfig tenancy = mock(PipelineOrchestratorConfig.TenancyConfig.class);
        PipelineOrchestratorConfig.QuotaConfig quotas = mock(PipelineOrchestratorConfig.QuotaConfig.class);
        when(orchestratorConfig.tenancy()).thenReturn(tenancy);
        when(orchestratorConfig.quotas()).thenReturn(quotas);
        when(tenancy.allowedTenants()).thenReturn(List.of());
        when(tenancy.requireExplicitTenant()).thenReturn(false);
        when(quotas.maxInFlightTransitionsPerTenant()).thenReturn(1);
        LocalControlPlaneAdmissionPolicy policy = new LocalControlPlaneAdmissionPolicy(orchestratorConfig);
        coordinator.controlPlaneAdmissionPolicy = policy;
        ControlPlaneTransitionAdmission held = policy.admitTransition(new ControlPlaneAdmissionRequest(
            "tenant-1",
            ControlPlaneAdmissionOperation.PROCESS_WORK_ITEM,
            "local-pipeline",
            "local-bundle",
            "exec-held",
            "test",
            true));

        try {
            coordinator.processExecutionWorkItem(
                    new ExecutionWorkItem("tenant-1", "exec-saturated"),
                    command -> Uni.createFrom().item(TransitionResultEnvelope.completed(payloadCodec, List.of())))
                .await().indefinitely();
        } finally {
            held.permit().close();
        }

        verify(executionStateStore, never()).claimLease(
            any(),
            any(),
            any(),
            org.mockito.ArgumentMatchers.anyLong(),
            org.mockito.ArgumentMatchers.anyLong());
        verify(workDispatcher).enqueueDelayed(
            org.mockito.ArgumentMatchers.eq(new ExecutionWorkItem("tenant-1", "exec-saturated")),
            org.mockito.ArgumentMatchers.eq(Duration.ofMillis(25)));
    }

    @Test
    void segmentCommitPlanAllowsSingleShapeWithZeroOrOneItems() {
        ClaimedSegment segment = ClaimedSegment.from(createRecord("tenant-1", "exec-single", "key-single"));

        CompletedSegment none = assertInstanceOf(CompletedSegment.class,
            SegmentCommitPlan.from(segment, TransitionResultEnvelope.completedInProcess(List.of())));
        CompletedSegment one = assertInstanceOf(CompletedSegment.class,
            SegmentCommitPlan.from(segment, TransitionResultEnvelope.completedInProcess(List.of("only"))));

        assertTrue(none.outputItems().isEmpty());
        assertEquals(List.of("only"), one.outputItems());
    }

    @Test
    void segmentCommitPlanRejectsMultipleItemsForSingleShape() {
        ClaimedSegment segment = ClaimedSegment.from(createRecord("tenant-1", "exec-single", "key-single"));

        IllegalStateException error = assertThrows(IllegalStateException.class, () ->
            SegmentCommitPlan.from(segment, TransitionResultEnvelope.completedInProcess(List.of("a", "b"))));

        assertTrue(error.getMessage().contains("SINGLE result shape"));
        assertTrue(error.getMessage().contains("exec-single"));
    }

    @Test
    void getExecutionResultDelegatesToReadModel() {
        when(orchestratorConfig.mode()).thenReturn(OrchestratorMode.QUEUE_ASYNC);
        when(executionStateStore.getExecution("tenant-1", "exec-single"))
            .thenReturn(Uni.createFrom().item(Optional.of(succeededRecord(
                "tenant-1",
                "exec-single",
                "key-single",
                ExecutionResultShape.SINGLE,
                List.of("value")))));

        Object result = coordinator.getExecutionResult("tenant-1", "exec-single", String.class, false)
            .await().indefinitely();

        assertEquals("value", result);
        verify(executionStateStore).getExecution("tenant-1", "exec-single");
    }

    @Test
    void getExecutionResultPayloadDelegatesToReadModel() {
        when(orchestratorConfig.mode()).thenReturn(OrchestratorMode.QUEUE_ASYNC);
        when(executionStateStore.getExecution("tenant-1", "exec-payload"))
            .thenReturn(Uni.createFrom().item(Optional.of(succeededRecord(
                "tenant-1",
                "exec-payload",
                "key-payload",
                ExecutionResultShape.SINGLE,
                List.of("raw")))));

        Object result = coordinator.getExecutionResultPayload("tenant-1", "exec-payload")
            .await().indefinitely();

        assertEquals("raw", result);
        verify(executionStateStore).getExecution("tenant-1", "exec-payload");
    }

    @Test
    void completeAwaitPreservesDeterministicAdmissionFailures() {
        when(orchestratorConfig.mode()).thenReturn(OrchestratorMode.QUEUE_ASYNC);
        when(awaitCoordinator.complete(any()))
            .thenReturn(Uni.createFrom().failure(new org.pipelineframework.awaitable.AwaitInteractionNotFoundException("missing")));

        RuntimeException error = assertThrows(RuntimeException.class, () -> coordinator.completeAwait(new AwaitCompletionCommand(
            "tenant-1",
            "interaction-1",
            null,
            null,
            java.util.Map.of("value", "approved"),
            "user-1",
            System.currentTimeMillis())).await().indefinitely());

        assertInstanceOf(org.pipelineframework.awaitable.AwaitInteractionNotFoundException.class, error);
    }

    @Test
    void completeAwaitWrapsTransientAdmissionFailures() {
        when(orchestratorConfig.mode()).thenReturn(OrchestratorMode.QUEUE_ASYNC);
        when(awaitCoordinator.complete(any()))
            .thenReturn(Uni.createFrom().failure(new IllegalStateException("store down")));

        IllegalStateException error = assertThrows(IllegalStateException.class, () -> coordinator.completeAwait(new AwaitCompletionCommand(
            "tenant-1",
            "interaction-1",
            null,
            null,
            java.util.Map.of("value", "approved"),
            "user-1",
            System.currentTimeMillis())).await().indefinitely());

        assertTrue(error.getMessage().contains("Failed completing await interaction"));
        assertFalse(error.getCause() == null);
        assertEquals("store down", error.getCause().getMessage());
    }

    @Test
    void completeAwaitMarksUnitCompleteAndEnqueuesExecution() {
        when(orchestratorConfig.mode()).thenReturn(OrchestratorMode.QUEUE_ASYNC);
        AwaitInteractionRecord interaction = awaitRecord();
        AwaitUnitRecord completedUnit = awaitUnit("unit-1", AwaitUnitStatus.COMPLETED, null, 0, true, "interaction-1");
        AwaitCompletionCommand command = new AwaitCompletionCommand(
            "tenant-1",
            "interaction-1",
            null,
            null,
            java.util.Map.of("value", "approved"),
            "user-1",
            System.currentTimeMillis());
        when(awaitCoordinator.complete(command))
            .thenReturn(Uni.createFrom().item(new AwaitCompletionResult(interaction, false)));
        when(awaitCoordinator.recordCompletion(org.mockito.ArgumentMatchers.eq(interaction), org.mockito.ArgumentMatchers.anyLong()))
            .thenReturn(Uni.createFrom().item(completedUnit));
        ExecutionRecord<Object, Object> resumed = new ExecutionRecord<>(
            "tenant-1",
            "exec-1",
            "key-1",
            ExecutionResultShape.SINGLE,
            ExecutionStatus.QUEUED,
            8L,
            3,
            0,
            null,
            0L,
            0L,
            null,
            "input",
            null,
            null,
            null,
            null,
            1L,
            2L,
            99999999L);
        when(executionStateStore.markAwaitCompleted(
                org.mockito.ArgumentMatchers.eq("tenant-1"),
                org.mockito.ArgumentMatchers.eq("exec-1"),
                org.mockito.ArgumentMatchers.eq("unit-1"),
                org.mockito.ArgumentMatchers.eq(3),
                org.mockito.ArgumentMatchers.anyLong()))
            .thenReturn(Uni.createFrom().item(Optional.of(resumed)));
        when(workDispatcher.enqueueNow(any())).thenReturn(Uni.createFrom().voidItem());

        AwaitCompletionResult result = coordinator.completeAwait(command).await().indefinitely();

        assertEquals("interaction-1", result.record().interactionId());
        verify(executionStateStore).markAwaitCompleted(
            org.mockito.ArgumentMatchers.eq("tenant-1"),
            org.mockito.ArgumentMatchers.eq("exec-1"),
            org.mockito.ArgumentMatchers.eq("unit-1"),
            org.mockito.ArgumentMatchers.eq(3),
            org.mockito.ArgumentMatchers.anyLong());
        verify(workDispatcher).enqueueNow(new ExecutionWorkItem("tenant-1", "exec-1"));
    }

    @Test
    void completeAwaitPropagatesNestedOutputRecordAndUsesUnitId() {
        when(orchestratorConfig.mode()).thenReturn(OrchestratorMode.QUEUE_ASYNC);
        AwaitInteractionRecord interaction = new AwaitInteractionRecord(
            "tenant-1",
            "exec-1",
            "ProcessApprovalService",
            2,
            NestedDecisionEnvelope.Decision.class.getCanonicalName(),
            "interaction-1",
            "corr-1",
            "cause-1",
            "idem-1",
            1L,
            AwaitInteractionStatus.COMPLETED,
            java.util.Map.of("value", "request"),
            java.util.Map.of("value", "approved"),
            "unit-1",
            null,
            "user-1",
            null,
            null,
            "interaction-api",
            java.util.Map.of(),
            System.currentTimeMillis() + 1000,
            1L,
            2L,
            99999999L);
        AwaitCompletionCommand command = new AwaitCompletionCommand(
            "tenant-1",
            "interaction-1",
            null,
            null,
            java.util.Map.of("value", "approved"),
            "user-1",
            System.currentTimeMillis());
        when(awaitCoordinator.complete(command))
            .thenReturn(Uni.createFrom().item(new AwaitCompletionResult(interaction, false)));
        when(awaitCoordinator.recordCompletion(org.mockito.ArgumentMatchers.eq(interaction), org.mockito.ArgumentMatchers.anyLong()))
            .thenReturn(Uni.createFrom().item(awaitUnit("unit-1", AwaitUnitStatus.COMPLETED, null, 0, true, "interaction-1")));
        ExecutionRecord<Object, Object> resumed = new ExecutionRecord<>(
            "tenant-1",
            "exec-1",
            "key-1",
            ExecutionResultShape.SINGLE,
            ExecutionStatus.QUEUED,
            8L,
            3,
            0,
            null,
            0L,
            0L,
            null,
            "input",
            null,
            null,
            null,
            null,
            1L,
            2L,
            99999999L);
        when(executionStateStore.markAwaitCompleted(
                org.mockito.ArgumentMatchers.eq("tenant-1"),
                org.mockito.ArgumentMatchers.eq("exec-1"),
                org.mockito.ArgumentMatchers.eq("unit-1"),
                org.mockito.ArgumentMatchers.eq(3),
                org.mockito.ArgumentMatchers.anyLong()))
            .thenReturn(Uni.createFrom().item(Optional.of(resumed)));
        when(workDispatcher.enqueueNow(any())).thenReturn(Uni.createFrom().voidItem());

        coordinator.completeAwait(command).await().indefinitely();

        verify(executionStateStore).markAwaitCompleted(
            org.mockito.ArgumentMatchers.eq("tenant-1"),
            org.mockito.ArgumentMatchers.eq("exec-1"),
            org.mockito.ArgumentMatchers.eq("unit-1"),
            org.mockito.ArgumentMatchers.eq(3),
            org.mockito.ArgumentMatchers.anyLong());
    }

    @Test
    void completeAwaitRetriesResumeForDuplicateCompletedInteraction() {
        when(orchestratorConfig.mode()).thenReturn(OrchestratorMode.QUEUE_ASYNC);
        AwaitInteractionRecord interaction = awaitRecord();
        AwaitCompletionCommand command = new AwaitCompletionCommand(
            "tenant-1",
            "interaction-1",
            null,
            null,
            java.util.Map.of("value", "approved"),
            "user-1",
            System.currentTimeMillis());
        when(awaitCoordinator.complete(command))
            .thenReturn(Uni.createFrom().item(new AwaitCompletionResult(interaction, true)));
        when(awaitCoordinator.recordCompletion(org.mockito.ArgumentMatchers.eq(interaction), org.mockito.ArgumentMatchers.anyLong()))
            .thenReturn(Uni.createFrom().item(awaitUnit("unit-1", AwaitUnitStatus.COMPLETED, null, 0, true, "interaction-1")));
        ExecutionRecord<Object, Object> resumed = createRecordAtStep("tenant-1", "exec-1", "key-1", 3);
        when(executionStateStore.markAwaitCompleted(
                org.mockito.ArgumentMatchers.eq("tenant-1"),
                org.mockito.ArgumentMatchers.eq("exec-1"),
                org.mockito.ArgumentMatchers.eq("unit-1"),
                org.mockito.ArgumentMatchers.eq(3),
                org.mockito.ArgumentMatchers.anyLong()))
            .thenReturn(Uni.createFrom().item(Optional.of(resumed)));
        when(workDispatcher.enqueueNow(any())).thenReturn(Uni.createFrom().voidItem());

        AwaitCompletionResult result = coordinator.completeAwait(command).await().indefinitely();

        assertTrue(result.duplicate());
        verify(executionStateStore).markAwaitCompleted(
            org.mockito.ArgumentMatchers.eq("tenant-1"),
            org.mockito.ArgumentMatchers.eq("exec-1"),
            org.mockito.ArgumentMatchers.eq("unit-1"),
            org.mockito.ArgumentMatchers.eq(3),
            org.mockito.ArgumentMatchers.anyLong());
        verify(workDispatcher).enqueueNow(new ExecutionWorkItem("tenant-1", "exec-1"));
    }

    @Test
    void completeAwaitDoesNotResumeUntilUnitIsComplete() {
        when(orchestratorConfig.mode()).thenReturn(OrchestratorMode.QUEUE_ASYNC);
        AwaitInteractionRecord completed = itemAwaitRecord(0, AwaitInteractionStatus.COMPLETED, "approved");
        AwaitCompletionCommand command = new AwaitCompletionCommand(
            "tenant-1",
            completed.interactionId(),
            null,
            null,
            java.util.Map.of("value", "approved"),
            "user-1",
            System.currentTimeMillis());
        when(awaitCoordinator.complete(command))
            .thenReturn(Uni.createFrom().item(new AwaitCompletionResult(completed, false)));
        when(awaitCoordinator.recordCompletion(org.mockito.ArgumentMatchers.eq(completed), org.mockito.ArgumentMatchers.anyLong()))
            .thenReturn(Uni.createFrom().item(awaitUnit("unit-1", AwaitUnitStatus.WAITING_EXTERNAL, 2, 1, true, null)));

        AwaitCompletionResult result = coordinator.completeAwait(command).await().indefinitely();

        assertEquals(completed.interactionId(), result.record().interactionId());
        verify(executionStateStore, never()).markAwaitCompleted(
            org.mockito.ArgumentMatchers.any(),
            org.mockito.ArgumentMatchers.any(),
            org.mockito.ArgumentMatchers.any(),
            org.mockito.ArgumentMatchers.anyInt(),
            org.mockito.ArgumentMatchers.anyLong());
        verify(workDispatcher, never()).enqueueNow(any());
    }

    @Test
    void completeAwaitDoesNotDispatchItemContinuationUntilParentIsWaitingExternal() {
        when(orchestratorConfig.mode()).thenReturn(OrchestratorMode.QUEUE_ASYNC);
        AwaitInteractionRecord completed = itemAwaitRecord(0, AwaitInteractionStatus.COMPLETED, "approved");
        AwaitCompletionCommand command = new AwaitCompletionCommand(
            "tenant-1",
            completed.interactionId(),
            null,
            null,
            java.util.Map.of("value", "approved"),
            "user-1",
            System.currentTimeMillis());
        ExecutionRecord<Object, Object> runningParent = createRecord("tenant-1", "exec-1", "key-1");
        AwaitItemContinuationHandler handler = mock(AwaitItemContinuationHandler.class);
        when(awaitCoordinator.complete(command))
            .thenReturn(Uni.createFrom().item(new AwaitCompletionResult(completed, false)));
        when(awaitCoordinator.recordCompletion(org.mockito.ArgumentMatchers.eq(completed), org.mockito.ArgumentMatchers.anyLong()))
            .thenReturn(Uni.createFrom().item(awaitUnit("unit-1", AwaitUnitStatus.COMPLETED, 1, 1, true, null)));
        when(executionStateStore.getExecution("tenant-1", "exec-1"))
            .thenReturn(Uni.createFrom().item(Optional.of(runningParent)));

        AwaitCompletionResult result = coordinator.completeAwait(command, handler).await().indefinitely();

        assertEquals(completed.interactionId(), result.record().interactionId());
        verify(handler, never()).continueAwaitItem(
            org.mockito.ArgumentMatchers.any(),
            org.mockito.ArgumentMatchers.any(),
            org.mockito.ArgumentMatchers.anyInt(),
            org.mockito.ArgumentMatchers.any(),
            org.mockito.ArgumentMatchers.anyLong());
        verify(workDispatcher, never()).enqueueNow(any());
    }

    @Test
    void completeAwaitUsesLiveAwaitStreamInsteadOfDurableItemContinuationWhenAccepted() {
        when(orchestratorConfig.mode()).thenReturn(OrchestratorMode.QUEUE_ASYNC);
        AwaitInteractionRecord completed = itemAwaitRecord(0, AwaitInteractionStatus.COMPLETED, "approved");
        AwaitCompletionCommand command = new AwaitCompletionCommand(
            "tenant-1",
            completed.interactionId(),
            null,
            null,
            java.util.Map.of("value", "approved"),
            "user-1",
            System.currentTimeMillis());
        AwaitItemContinuationHandler handler = mock(AwaitItemContinuationHandler.class);
        when(awaitCoordinator.complete(command))
            .thenReturn(Uni.createFrom().item(new AwaitCompletionResult(completed, false)));
        when(awaitLiveCompletionRegistry.signal(completed))
            .thenReturn(Uni.createFrom().item(true));

        AwaitCompletionResult result = coordinator.completeAwait(command, handler).await().indefinitely();

        assertEquals(completed.interactionId(), result.record().interactionId());
        verify(awaitLiveCompletionRegistry).signal(completed);
        verify(handler, never()).continueAwaitItem(
            org.mockito.ArgumentMatchers.any(),
            org.mockito.ArgumentMatchers.any(),
            org.mockito.ArgumentMatchers.anyInt(),
            org.mockito.ArgumentMatchers.any(),
            org.mockito.ArgumentMatchers.anyLong());
        verify(handler, never()).releaseAwaitParentIfReady(
            org.mockito.ArgumentMatchers.any(),
            org.mockito.ArgumentMatchers.any(),
            org.mockito.ArgumentMatchers.anyInt(),
            org.mockito.ArgumentMatchers.anyLong());
        verify(executionStateStore, never()).getExecution(
            org.mockito.ArgumentMatchers.any(),
            org.mockito.ArgumentMatchers.any());
    }

    @Test
    void duplicateItemCompletionDoesNotDispatchContinuationTwiceAcrossCoordinatorCalls() {
        when(orchestratorConfig.mode()).thenReturn(OrchestratorMode.QUEUE_ASYNC);
        AwaitInteractionRecord completed = itemAwaitRecord(0, AwaitInteractionStatus.COMPLETED, "approved");
        AwaitUnitRecord unit = awaitUnit("unit-1", AwaitUnitStatus.COMPLETED, 1, 1, true, null);
        AwaitCompletionCommand command = new AwaitCompletionCommand(
            "tenant-1",
            completed.interactionId(),
            null,
            null,
            java.util.Map.of("value", "approved"),
            "user-1",
            System.currentTimeMillis());
        ExecutionRecord<Object, Object> waitingParent = new ExecutionRecord<>(
            "tenant-1",
            "exec-1",
            "key-1",
            ExecutionResultShape.MATERIALIZED_MULTI,
            ExecutionStatus.WAITING_EXTERNAL,
            7L,
            2,
            0,
            null,
            0L,
            0L,
            null,
            "input",
            "unit-1",
            null,
            null,
            null,
            1L,
            2L,
            99999999L);
        AwaitItemContinuationHandler handler = mock(AwaitItemContinuationHandler.class);
        when(awaitCoordinator.complete(command))
            .thenReturn(Uni.createFrom().item(new AwaitCompletionResult(completed, false)))
            .thenReturn(Uni.createFrom().item(new AwaitCompletionResult(completed, true)));
        when(awaitCoordinator.recordCompletion(org.mockito.ArgumentMatchers.eq(completed), org.mockito.ArgumentMatchers.anyLong()))
            .thenReturn(Uni.createFrom().item(unit));
        when(awaitCoordinator.findByUnit("tenant-1", "unit-1"))
            .thenReturn(Uni.createFrom().item(List.of(completed)));
        when(executionStateStore.getExecution("tenant-1", "exec-1"))
            .thenReturn(Uni.createFrom().item(Optional.of(waitingParent)));
        when(handler.continueAwaitItem(
                org.mockito.ArgumentMatchers.eq(completed),
                org.mockito.ArgumentMatchers.eq(unit),
                org.mockito.ArgumentMatchers.eq(3),
                org.mockito.ArgumentMatchers.any(),
                org.mockito.ArgumentMatchers.anyLong()))
            .thenReturn(Uni.createFrom().voidItem());

        coordinator.completeAwait(command, handler).await().indefinitely();
        verify(handler, timeout(1000).times(1)).continueAwaitItem(
            org.mockito.ArgumentMatchers.eq(completed),
            org.mockito.ArgumentMatchers.eq(unit),
            org.mockito.ArgumentMatchers.eq(3),
            org.mockito.ArgumentMatchers.any(),
            org.mockito.ArgumentMatchers.anyLong());

        coordinator.completeAwait(command, handler).await().indefinitely();

        verify(handler, after(300).times(1)).continueAwaitItem(
            org.mockito.ArgumentMatchers.eq(completed),
            org.mockito.ArgumentMatchers.eq(unit),
            org.mockito.ArgumentMatchers.eq(3),
            org.mockito.ArgumentMatchers.any(),
            org.mockito.ArgumentMatchers.anyLong());
    }

    @Test
    void completeAwaitPropagatesUnexpectedLiveAwaitSignalFailure() {
        when(orchestratorConfig.mode()).thenReturn(OrchestratorMode.QUEUE_ASYNC);
        AwaitInteractionRecord completed = itemAwaitRecord(0, AwaitInteractionStatus.COMPLETED, "approved");
        AwaitCompletionCommand command = new AwaitCompletionCommand(
            "tenant-1",
            completed.interactionId(),
            null,
            null,
            java.util.Map.of("value", "approved"),
            "user-1",
            System.currentTimeMillis());
        AwaitItemContinuationHandler handler = mock(AwaitItemContinuationHandler.class);
        when(awaitCoordinator.complete(command))
            .thenReturn(Uni.createFrom().item(new AwaitCompletionResult(completed, false)));
        when(awaitLiveCompletionRegistry.signal(completed))
            .thenReturn(Uni.createFrom().failure(new IllegalStateException("closed live session")));

        IllegalStateException error = assertThrows(IllegalStateException.class, () ->
            coordinator.completeAwait(command, handler).await().indefinitely());

	        assertEquals("closed live session", error.getMessage());
	        verify(awaitLiveCompletionRegistry).signal(completed);
	        verify(executionStateStore, never()).getExecution(any(), any());
	        verify(handler, never()).continueAwaitItem(
	            org.mockito.ArgumentMatchers.any(),
	            org.mockito.ArgumentMatchers.any(),
            org.mockito.ArgumentMatchers.anyInt(),
            org.mockito.ArgumentMatchers.any(),
            org.mockito.ArgumentMatchers.anyLong());
    }

    @Test
    void awaitItemContinuationDispatchAttemptRechecksParentWaitingExternalState() {
        when(orchestratorConfig.mode()).thenReturn(OrchestratorMode.QUEUE_ASYNC);
        AwaitInteractionRecord completed = itemAwaitRecord(0, AwaitInteractionStatus.COMPLETED, "approved");
        AwaitCompletionCommand command = new AwaitCompletionCommand(
            "tenant-1",
            completed.interactionId(),
            null,
            null,
            java.util.Map.of("value", "approved"),
            "user-1",
            System.currentTimeMillis());
        ExecutionRecord<Object, Object> waitingParent = new ExecutionRecord<>(
            "tenant-1",
            "exec-1",
            "key-1",
            ExecutionResultShape.MATERIALIZED_MULTI,
            ExecutionStatus.WAITING_EXTERNAL,
            1L,
            2,
            0,
            null,
            0L,
            Long.MAX_VALUE,
            "exec-1:0:0",
            "input",
            "unit-1",
            null,
            null,
            null,
            1L,
            2L,
            99999999L);
        ExecutionRecord<Object, Object> runningParent = createRecord("tenant-1", "exec-1", "key-1");
        AwaitItemContinuationHandler handler = mock(AwaitItemContinuationHandler.class);
        when(awaitCoordinator.complete(command))
            .thenReturn(Uni.createFrom().item(new AwaitCompletionResult(completed, false)));
	        when(awaitCoordinator.recordCompletion(org.mockito.ArgumentMatchers.eq(completed), org.mockito.ArgumentMatchers.anyLong()))
	            .thenReturn(Uni.createFrom().item(awaitUnit("unit-1", AwaitUnitStatus.COMPLETED, 1, 1, true, null)));
	        when(awaitCoordinator.findByUnit("tenant-1", "unit-1"))
	            .thenReturn(Uni.createFrom().item(List.of(completed)));
	        when(executionStateStore.getExecution("tenant-1", "exec-1"))
	            .thenReturn(Uni.createFrom().item(Optional.of(waitingParent)))
	            .thenReturn(Uni.createFrom().item(Optional.of(runningParent)));

        AwaitCompletionResult result = coordinator.completeAwait(command, handler).await().indefinitely();

        assertEquals(completed.interactionId(), result.record().interactionId());
        verify(handler, after(300).never()).continueAwaitItem(
            org.mockito.ArgumentMatchers.any(),
            org.mockito.ArgumentMatchers.any(),
            org.mockito.ArgumentMatchers.anyInt(),
            org.mockito.ArgumentMatchers.any(),
            org.mockito.ArgumentMatchers.anyLong());
    }

    @Test
    void processExecutionWorkItemDispatchesEarlyCompletedItemContinuationsAfterParentIsWaitingExternal() {
        when(orchestratorConfig.mode()).thenReturn(OrchestratorMode.QUEUE_ASYNC);
        when(orchestratorConfig.leaseMs()).thenReturn(1000L);
        ExecutionRecord<Object, Object> claimed = createRecord("tenant-1", "exec-await", "key-await");
        ExecutionRecord<Object, Object> waiting = new ExecutionRecord<>(
            "tenant-1",
            "exec-await",
            "key-await",
            ExecutionResultShape.MATERIALIZED_MULTI,
            ExecutionStatus.WAITING_EXTERNAL,
            1L,
            2,
            0,
            null,
            0L,
            Long.MAX_VALUE,
            "exec-await:0:0",
            "input",
            "unit-1",
            null,
            null,
            null,
            1L,
            2L,
            99999999L);
        AwaitUnitRecord completedUnit = awaitUnit("unit-1", AwaitUnitStatus.COMPLETED, 2, 2, true, null);
        AwaitItemContinuationHandler handler = mock(AwaitItemContinuationHandler.class);
        when(executionStateStore.claimLease(any(), any(), any(), org.mockito.ArgumentMatchers.anyLong(), org.mockito.ArgumentMatchers.anyLong()))
            .thenReturn(Uni.createFrom().item(Optional.of(claimed)));
        when(executionStateStore.markWaitingExternal(
                org.mockito.ArgumentMatchers.eq("tenant-1"),
                org.mockito.ArgumentMatchers.eq("exec-await"),
                org.mockito.ArgumentMatchers.eq(0L),
                org.mockito.ArgumentMatchers.eq("exec-await:0:0"),
                org.mockito.ArgumentMatchers.eq("unit-1"),
                org.mockito.ArgumentMatchers.eq(2),
                org.mockito.ArgumentMatchers.anyLong()))
            .thenReturn(Uni.createFrom().item(Optional.of(waiting)));
        when(awaitCoordinator.getUnit("tenant-1", "unit-1"))
            .thenReturn(Uni.createFrom().item(completedUnit));
        when(awaitCoordinator.suspensionSnapshot(any(AwaitSuspendedException.class)))
            .thenReturn(Uni.createFrom().item(new TransitionAwaitSuspension("tenant-1", "exec-await", "unit-1", 2)));
        when(awaitCoordinator.findByUnit("tenant-1", "unit-1"))
            .thenReturn(Uni.createFrom().item(List.of(
                itemAwaitRecord("exec-await", 0, AwaitInteractionStatus.COMPLETED, "approved-0"),
                itemAwaitRecord("exec-await", 1, AwaitInteractionStatus.COMPLETED, "approved-1"))));
        when(executionStateStore.getExecution("tenant-1", "exec-await"))
            .thenReturn(Uni.createFrom().item(Optional.of(waiting)));
        when(handler.continueAwaitItem(
                org.mockito.ArgumentMatchers.any(),
                org.mockito.ArgumentMatchers.eq(completedUnit),
                org.mockito.ArgumentMatchers.eq(3),
                org.mockito.ArgumentMatchers.any(),
                org.mockito.ArgumentMatchers.anyLong()))
            .thenReturn(Uni.createFrom().voidItem());
        when(handler.releaseAwaitParentIfReady(
                org.mockito.ArgumentMatchers.eq(waiting),
                org.mockito.ArgumentMatchers.eq(completedUnit),
                org.mockito.ArgumentMatchers.eq(3),
                org.mockito.ArgumentMatchers.anyLong()))
            .thenReturn(Uni.createFrom().voidItem());

        coordinator.processExecutionWorkItem(
                new ExecutionWorkItem("tenant-1", "exec-await"),
                command -> Uni.createFrom().failure(new AwaitSuspendedException(
                    "tenant-1",
                    "exec-await",
                    "unit-1",
                    2)),
                handler)
            .await().indefinitely();

        verify(handler, timeout(1000).times(2)).continueAwaitItem(
            org.mockito.ArgumentMatchers.any(),
            org.mockito.ArgumentMatchers.eq(completedUnit),
            org.mockito.ArgumentMatchers.eq(3),
            org.mockito.ArgumentMatchers.any(),
            org.mockito.ArgumentMatchers.anyLong());
        verify(handler, timeout(1000)).releaseAwaitParentIfReady(
            org.mockito.ArgumentMatchers.eq(waiting),
            org.mockito.ArgumentMatchers.eq(completedUnit),
            org.mockito.ArgumentMatchers.eq(3),
            org.mockito.ArgumentMatchers.anyLong());
    }

    @Test
    void completeAwaitDurablySchedulesFailedItemContinuation() {
        when(orchestratorConfig.mode()).thenReturn(OrchestratorMode.QUEUE_ASYNC);
        AwaitInteractionRecord completed = itemAwaitRecord(0, AwaitInteractionStatus.COMPLETED, "approved");
        AwaitCompletionCommand command = new AwaitCompletionCommand(
            "tenant-1",
            completed.interactionId(),
            null,
            null,
            java.util.Map.of("value", "approved"),
            "user-1",
            System.currentTimeMillis());
        AwaitUnitRecord unit = awaitUnit("unit-1", AwaitUnitStatus.COMPLETED, 1, 1, true, null);
        ExecutionRecord<Object, Object> waiting = new ExecutionRecord<>(
            "tenant-1",
            "exec-1",
            "key-1",
            ExecutionResultShape.MATERIALIZED_MULTI,
            ExecutionStatus.WAITING_EXTERNAL,
            7L,
            2,
            0,
            null,
            0L,
            0L,
            null,
            "input",
            "unit-1",
            null,
            null,
            null,
            1L,
            1L,
            99999999L);
        AwaitItemContinuationHandler failingHandler = new AwaitItemContinuationHandler() {
            @Override
            public Uni<Void> continueAwaitItem(
                AwaitInteractionRecord record,
                AwaitUnitRecord unit,
                int nextStepIndex,
                Optional<ExecutionRecord<Object, Object>> parent,
                long nowEpochMs) {
                return Uni.createFrom().failure(new IllegalStateException("segment failed"));
            }

            @Override
            public Uni<Void> releaseAwaitParentIfReady(
                ExecutionRecord<Object, Object> parent,
                AwaitUnitRecord unit,
                int nextStepIndex,
                long nowEpochMs) {
                return Uni.createFrom().voidItem();
            }
        };
        when(awaitCoordinator.complete(command))
            .thenReturn(Uni.createFrom().item(new AwaitCompletionResult(completed, false)));
	        when(awaitCoordinator.recordCompletion(org.mockito.ArgumentMatchers.eq(completed), org.mockito.ArgumentMatchers.anyLong()))
	            .thenReturn(Uni.createFrom().item(unit));
	        when(awaitCoordinator.findByUnit("tenant-1", "unit-1"))
	            .thenReturn(Uni.createFrom().item(List.of(completed)));
	        when(executionStateStore.getExecution("tenant-1", "exec-1"))
	            .thenReturn(Uni.createFrom().item(Optional.of(waiting)));
        coordinator.completeAwait(command, failingHandler).await().indefinitely();

        verify(awaitCoordinator).rescheduleItemContinuation(
            org.mockito.ArgumentMatchers.argThat(retry -> retry.interactionId().equals(completed.interactionId())),
            org.mockito.ArgumentMatchers.eq(2),
            org.mockito.ArgumentMatchers.anyLong());
        verify(executionStateStore, never()).markTerminalFailure(
            any(), any(), org.mockito.ArgumentMatchers.anyLong(), any(), any(), any(), any(),
            org.mockito.ArgumentMatchers.anyLong());
        verify(workDispatcher, never()).enqueueNow(any());
    }

    @Test
    void completeAwaitResumesCompletedItemUnitAndEnqueuesExecution() {
        when(orchestratorConfig.mode()).thenReturn(OrchestratorMode.QUEUE_ASYNC);
        InMemoryControlPlaneJournal journal = new InMemoryControlPlaneJournal();
        coordinator.segmentBoundaryLedger = new SegmentBoundaryLedger(journal);
        AwaitInteractionRecord second = awaitRecord();
        AwaitCompletionCommand command = new AwaitCompletionCommand(
            "tenant-1",
            second.interactionId(),
            null,
            null,
            java.util.Map.of("value", "review"),
            "user-1",
            System.currentTimeMillis());
        when(awaitCoordinator.complete(command))
            .thenReturn(Uni.createFrom().item(new AwaitCompletionResult(second, false)));
        when(awaitCoordinator.recordCompletion(org.mockito.ArgumentMatchers.eq(second), org.mockito.ArgumentMatchers.anyLong()))
            .thenReturn(Uni.createFrom().item(awaitUnit("unit-1", AwaitUnitStatus.COMPLETED, null, 0, false, "interaction-1")));
        when(awaitLiveCompletionRegistry.signal(org.mockito.ArgumentMatchers.eq(second)))
            .thenReturn(Uni.createFrom().item(false));
        ExecutionRecord<Object, Object> resumed = createRecordAtStep("tenant-1", "exec-1", "key-1", 3);
        when(executionStateStore.markAwaitCompleted(
                org.mockito.ArgumentMatchers.eq("tenant-1"),
                org.mockito.ArgumentMatchers.eq("exec-1"),
                org.mockito.ArgumentMatchers.eq("unit-1"),
                org.mockito.ArgumentMatchers.eq(3),
                org.mockito.ArgumentMatchers.anyLong()))
            .thenReturn(Uni.createFrom().item(Optional.of(resumed)));
        when(workDispatcher.enqueueNow(any())).thenReturn(Uni.createFrom().voidItem());

        coordinator.completeAwait(command).await().indefinitely();

        verify(executionStateStore).markAwaitCompleted(
            org.mockito.ArgumentMatchers.eq("tenant-1"),
            org.mockito.ArgumentMatchers.eq("exec-1"),
            org.mockito.ArgumentMatchers.eq("unit-1"),
            org.mockito.ArgumentMatchers.eq(3),
            org.mockito.ArgumentMatchers.anyLong());
        verify(workDispatcher).enqueueNow(new ExecutionWorkItem("tenant-1", "exec-1"));
        ControlPlaneProjection projection = journal.projection("tenant-1", "exec-1").await().indefinitely();
        assertTrue(projection.factKeys().contains("boundary-completion-admitted:unit-1:idem-1"));
        assertTrue(projection.factKeys().contains("continuation-segment-created:exec-1:segment:3"));
    }

    @Test
    void recordAwaitItemContinuationStoresChildrenAndReleasesParentAtAggregateBoundaryInOrder() {
        InMemoryExecutionStateStore store = new InMemoryExecutionStateStore();
        InMemoryControlPlaneJournal journal = new InMemoryControlPlaneJournal();
        coordinator.executionStateStore = store;
        coordinator.segmentBoundaryLedger = new SegmentBoundaryLedger(journal);
        when(workDispatcher.enqueueNow(any())).thenReturn(Uni.createFrom().voidItem());
        long now = System.currentTimeMillis();
        CreateExecutionResult parent = store.createOrGetExecution(new org.pipelineframework.orchestrator.ExecutionCreateCommand(
                "tenant-1",
                "parent-key",
                new ExecutionInputSnapshot(ExecutionInputShape.UNI, "input"),
                ExecutionResultShape.MATERIALIZED_MULTI,
                now,
                now + 100000))
            .await().indefinitely();
        String unitId = new AwaitUnitOccurrence(
            "tenant-1", parent.record().executionId(), parent.record().executionId(), "AwaitPaymentProvider", 2,
            parent.record().awaitOccurrenceCause().orElseThrow()).unitId();
        store.markWaitingExternal(
                "tenant-1",
                parent.record().executionId(),
                parent.record().version(),
                "transition",
                unitId,
                2,
                now)
            .await().indefinitely().orElseThrow();
        AwaitUnitRecord unit = awaitUnit(unitId, parent.record().executionId(),
            AwaitUnitStatus.COMPLETED, 2, 2, true, null);
        AtomicReference<AwaitUnitRecord> durableUnit = new AtomicReference<>(unit);
        when(awaitCoordinator.getUnit("tenant-1", unit.unitId()))
            .thenAnswer(ignored -> Uni.createFrom().item(durableUnit.get()));
        when(awaitCoordinator.recordItemContinuationCompleted(any(), any(), any(Integer.class), any(Long.class)))
            .thenAnswer(invocation -> {
                AwaitUnitRecord updated = withContinuationFact(
                    durableUnit.get(), invocation.getArgument(2, Integer.class));
                durableUnit.set(updated);
                return Uni.createFrom().item(updated);
            });

        coordinator.recordAwaitItemContinuation(
                itemAwaitRecord(parent.record().executionId(), 1, AwaitInteractionStatus.COMPLETED, "second", unitId),
                unit,
                4,
                new ExecutionInputSnapshot(ExecutionInputShape.UNI, "second-normalized"),
                List.of("out-1"),
                now)
            .await().indefinitely();
        verify(workDispatcher, never()).enqueueNow(any());

        coordinator.recordAwaitItemContinuation(
                itemAwaitRecord(parent.record().executionId(), 0, AwaitInteractionStatus.COMPLETED, "first", unitId),
                unit,
                4,
                new ExecutionInputSnapshot(ExecutionInputShape.UNI, "first-normalized"),
                List.of("out-0"),
                now)
            .await().indefinitely();

        ExecutionRecord<Object, Object> resumed = store.getExecution("tenant-1", parent.record().executionId())
            .await().indefinitely()
            .orElseThrow();
        assertEquals(ExecutionStatus.QUEUED, resumed.status());
        assertEquals(4, resumed.currentStepIndex());
        assertNull(resumed.awaitUnitId());
        assertInstanceOf(ExecutionInputSnapshot.class, resumed.inputPayload());
        ExecutionInputSnapshot snapshot = (ExecutionInputSnapshot) resumed.inputPayload();
        assertEquals(ExecutionInputShape.MULTI, snapshot.shape());
        assertEquals(List.of("out-0", "out-1"), snapshot.payload());
        ExecutionRecord<Object, Object> firstChild = store.getExecutionByKey(
                "tenant-1",
                "parent-key:await-item:" + unitId + ":0")
            .await().indefinitely()
            .orElseThrow();
        assertInstanceOf(ExecutionInputSnapshot.class, firstChild.inputPayload());
        ExecutionInputSnapshot firstChildInput = (ExecutionInputSnapshot) firstChild.inputPayload();
        assertEquals(ExecutionInputShape.UNI, firstChildInput.shape());
        assertEquals("first-normalized", firstChildInput.payload());
        verify(workDispatcher).enqueueNow(new ExecutionWorkItem("tenant-1", parent.record().executionId()));
        ControlPlaneProjection projection = journal.projection("tenant-1", parent.record().executionId()).await().indefinitely();
        assertTrue(projection.factKeys().contains("continuation-segment-created:"
            + parent.record().executionId() + ":segment:await-item:" + unitId + ":0"));
        assertTrue(projection.factKeys().contains("continuation-segment-created:"
            + parent.record().executionId() + ":segment:await-item:" + unitId + ":1"));
        assertTrue(projection.factKeys().contains("continuation-segment-created:"
            + parent.record().executionId() + ":segment:4"));
    }

    @Test
    void sweepTimesOutAwaitInteractionsAndFailsOwningExecution() {
        when(orchestratorConfig.mode()).thenReturn(OrchestratorMode.QUEUE_ASYNC);
        when(orchestratorConfig.sweepLimit()).thenReturn(100);
        InMemoryControlPlaneJournal journal = new InMemoryControlPlaneJournal();
        coordinator.segmentBoundaryLedger = new SegmentBoundaryLedger(journal);
        AwaitInteractionRecord interaction = awaitRecord();
        ExecutionRecord<Object, Object> waiting = new ExecutionRecord<>(
            "tenant-1",
            "exec-1",
            "key-1",
            ExecutionResultShape.SINGLE,
            ExecutionStatus.WAITING_EXTERNAL,
            7L,
            2,
            0,
            null,
            0L,
            0L,
            null,
            "input",
            "unit-1",
            null,
            null,
            null,
            1L,
            1L,
            99999999L);
        when(awaitCoordinator.findDueTimeoutConsequences(org.mockito.ArgumentMatchers.anyLong(), org.mockito.ArgumentMatchers.eq(100)))
            .thenReturn(Uni.createFrom().item(java.util.List.of()));
        when(awaitCoordinator.findTimedOut(org.mockito.ArgumentMatchers.anyLong(), org.mockito.ArgumentMatchers.eq(100)))
            .thenReturn(Uni.createFrom().item(java.util.List.of(interaction)));
        when(awaitCoordinator.reconcileTimedOut(org.mockito.ArgumentMatchers.eq(interaction), org.mockito.ArgumentMatchers.anyLong()))
            .thenReturn(Uni.createFrom().voidItem());
        when(awaitCoordinator.completeTimeoutConsequences(interaction)).thenReturn(Uni.createFrom().voidItem());
        when(awaitCoordinator.markTimedOut(org.mockito.ArgumentMatchers.eq(interaction), org.mockito.ArgumentMatchers.anyLong()))
            .thenReturn(Uni.createFrom().item(Optional.of(interaction)));
        when(executionStateStore.getExecution("tenant-1", "exec-1"))
            .thenReturn(Uni.createFrom().item(Optional.of(waiting)));
        when(executionStateStore.markTerminalFailure(
                org.mockito.ArgumentMatchers.eq("tenant-1"),
                org.mockito.ArgumentMatchers.eq("exec-1"),
                org.mockito.ArgumentMatchers.eq(7L),
                org.mockito.ArgumentMatchers.eq(ExecutionStatus.FAILED),
                org.mockito.ArgumentMatchers.eq("exec-1:2:0"),
                org.mockito.ArgumentMatchers.eq("AWAIT_TIMEOUT"),
                org.mockito.ArgumentMatchers.contains("interaction-1"),
                org.mockito.ArgumentMatchers.anyLong()))
            .thenReturn(Uni.createFrom().item(Optional.of(waiting)));
        when(executionStateStore.findDueExecutions(org.mockito.ArgumentMatchers.anyLong(), org.mockito.ArgumentMatchers.eq(100)))
            .thenReturn(Uni.createFrom().item(java.util.List.of()));

        coordinator.sweepOnce(System.currentTimeMillis()).await().indefinitely();

        verify(executionStateStore).markTerminalFailure(
            org.mockito.ArgumentMatchers.eq("tenant-1"),
            org.mockito.ArgumentMatchers.eq("exec-1"),
            org.mockito.ArgumentMatchers.eq(7L),
            org.mockito.ArgumentMatchers.eq(ExecutionStatus.FAILED),
            org.mockito.ArgumentMatchers.eq("exec-1:2:0"),
            org.mockito.ArgumentMatchers.eq("AWAIT_TIMEOUT"),
            org.mockito.ArgumentMatchers.contains("interaction-1"),
            org.mockito.ArgumentMatchers.anyLong());
        assertEventually(() -> {
            ControlPlaneProjection projection = journal.projection("tenant-1", "exec-1").await().indefinitely();
            assertTrue(projection.factKeys().contains("interaction-timed-out:unit-1:interaction-1"));
            assertTrue(projection.factKeys().contains("run-failed:exec-1:AWAIT_TIMEOUT"));
        });
    }

    private static void assertEventually(Runnable assertion) {
        AssertionError last = null;
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(1);
        while (System.nanoTime() < deadline) {
            try {
                assertion.run();
                return;
            } catch (AssertionError error) {
                last = error;
                try {
                    Thread.sleep(10L);
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                    throw error;
                }
            }
        }
        if (last != null) {
            throw last;
        }
        assertion.run();
    }

    @Test
    void runtimeIdentityRequiresStrictNativeReadiness() {
        assertThrows(IllegalStateException.class, () -> coordinator.runtimeIdentity("tenant-1", 1).await().indefinitely());
        verifyNoInteractions(releaseRegistry);
    }

    @Test
    void runtimeIdentityUsesClasspathContractAndRegisteredReleaseWithLoadedStepObservation() {
        byte[] fixtureContract = """
            {"schemaVersion":1,"pipelineId":"actual.pipeline","contractVersion":"actual-contract","contractHash":"actual-hash","steps":[
            {"index":0,"authoredName":"one","runtimeClass":"app.One","clientClass":"app.OneClient","cardinality":"ONE_TO_ONE","inputTypeId":"java.lang.String","outputTypeId":"java.lang.String"}]}
            """.getBytes(java.nio.charset.StandardCharsets.UTF_8);
        ClassLoader previous = Thread.currentThread().getContextClassLoader();
        Thread.currentThread().setContextClassLoader(new ClassLoader(previous) {
            @Override public java.io.InputStream getResourceAsStream(String path) {
                return path.equals(PipelineContractDescriptor.RESOURCE_PATH) ? new java.io.ByteArrayInputStream(fixtureContract) : super.getResourceAsStream(path);
            }
        });
        try {
            when(orchestratorConfig.strictStartup()).thenReturn(true);
            when(orchestratorConfig.mode()).thenReturn(OrchestratorMode.QUEUE_ASYNC);
            when(orchestratorConfig.idempotencyPolicy()).thenReturn(OrchestratorIdempotencyPolicy.CLIENT_KEY_REQUIRED);
            when(orchestratorConfig.pipelineId()).thenReturn("actual.pipeline");
            when(orchestratorConfig.releaseVersion()).thenReturn("registered-release");
            var actual = new org.pipelineframework.orchestrator.release.PipelineContractDescriptorLoader().load().orElseThrow();
            var release = mock(PipelineReleaseRecord.class);
            when(release.tenantId()).thenReturn("tenant-1"); when(release.pipelineId()).thenReturn("actual.pipeline");
            when(release.contractVersion()).thenReturn("actual-contract"); when(release.contract()).thenReturn(actual);
            when(release.releaseVersion()).thenReturn("registered-release");
            when(releaseRegistry.get("tenant-1", "actual.pipeline", "registered-release")).thenReturn(Uni.createFrom().item(Optional.of(release)));
            coordinator.commandEffectStores = commandStores;
            coordinator.queryCaptureStores = queryStores;
            when(commandStores.iterator()).thenAnswer(call -> List.<CommandEffectStore>of().iterator());
            when(queryStores.iterator()).thenAnswer(call -> List.<QueryCaptureStore>of().iterator());
            var observation = coordinator.runtimeIdentity("tenant-1", 1).await().indefinitely();
            assertTrue(observation.ready()); assertEquals(actual, observation.compiledContract());
            assertEquals("actual-contract", observation.contractVersion()); assertEquals("registered-release", observation.releaseVersion());
            assertEquals("", observation.commandEffectStoreProvider());
            assertFalse(observation.commandEffectStoreRecoverySupported());
            assertEquals("", observation.queryCaptureStoreProvider());
            assertEquals("", observation.queryCaptureStoreTable());
            var selected = mock(CommandEffectStore.class, org.mockito.Mockito.withSettings().extraInterfaces(DurableStoreMetadata.class));
            when(selected.supportsRecovery()).thenReturn(true);
            when(((DurableStoreMetadata) selected).providerName()).thenReturn("dynamo");
            when(((DurableStoreMetadata) selected).tableName()).thenReturn("observed-effects");
            when(commandStores.iterator()).thenAnswer(call -> List.<CommandEffectStore>of(selected).iterator());
            var queryStore = mock(QueryCaptureStore.class, org.mockito.Mockito.withSettings().extraInterfaces(DurableStoreMetadata.class));
            when(queryStore.providerName()).thenReturn("dynamo");
            when(((DurableStoreMetadata) queryStore).providerName()).thenReturn("dynamo");
            when(((DurableStoreMetadata) queryStore).tableName()).thenReturn("observed-captures");
            when(queryStores.iterator()).thenAnswer(call -> List.<QueryCaptureStore>of(queryStore).iterator());
            var durable = coordinator.runtimeIdentity("tenant-1", 1).await().indefinitely();
            assertEquals("dynamo", durable.commandEffectStoreProvider());
            assertTrue(durable.commandEffectStoreRecoverySupported());
            assertEquals("observed-effects", durable.commandEffectStoreTable());
            assertEquals("dynamo", durable.queryCaptureStoreProvider());
            assertEquals("observed-captures", durable.queryCaptureStoreTable());
            when(commandStores.iterator()).thenAnswer(call -> List.<CommandEffectStore>of(new org.pipelineframework.command.InMemoryCommandEffectStore()).iterator());
            when(queryStores.iterator()).thenAnswer(call -> List.<QueryCaptureStore>of(new org.pipelineframework.query.InMemoryQueryCaptureStore()).iterator());
            var memory = coordinator.runtimeIdentity("tenant-1", 1).await().indefinitely();
            assertEquals("memory", memory.commandEffectStoreProvider());
            assertTrue(memory.commandEffectStoreRecoverySupported()); // Existing memory SPI supports in-process recovery; provider/table distinguish durability.
            assertEquals("", memory.commandEffectStoreTable());
            assertEquals("memory", memory.queryCaptureStoreProvider());
            assertEquals("", memory.queryCaptureStoreTable());
            assertThrows(IllegalStateException.class, () -> coordinator.runtimeIdentity("tenant-1", 2).await().indefinitely());
            when(release.contractVersion()).thenReturn("other-contract");
            assertThrows(IllegalStateException.class, () -> coordinator.runtimeIdentity("tenant-1", 1).await().indefinitely());
        } finally { Thread.currentThread().setContextClassLoader(previous); }
    }

    private void configureQueueModeDefaults() {
        when(orchestratorConfig.mode()).thenReturn(OrchestratorMode.QUEUE_ASYNC);
        when(orchestratorConfig.executionTtlDays()).thenReturn(7);
        when(orchestratorConfig.idempotencyPolicy()).thenReturn(OrchestratorIdempotencyPolicy.OPTIONAL_CLIENT_KEY);
        when(executionResultShapeResolver.resolve()).thenReturn(ExecutionResultShape.SINGLE);
    }

    private void configureProviderReadinessFailure() {
        when(orchestratorConfig.mode()).thenReturn(OrchestratorMode.QUEUE_ASYNC);
        when(orchestratorConfig.strictStartup()).thenReturn(true);
        when(executionStateStore.startupValidationError()).thenReturn(Optional.of("store unavailable"));
    }

    private ExecutionRecord<Object, Object> createRecord(String tenantId, String executionId, String executionKey) {
        return createRecord(tenantId, executionId, executionKey, ExecutionResultShape.SINGLE);
    }

    private ExecutionRecord<Object, Object> createRecordAtStep(
        String tenantId,
        String executionId,
        String executionKey,
        int currentStepIndex) {
        ExecutionRecord<Object, Object> source = createRecord(tenantId, executionId, executionKey);
        return new ExecutionRecord<>(
            source.tenantId(),
            source.executionId(),
            source.executionKey(),
            source.pipelineId(),
            source.contractVersion(),
            source.releaseVersion(),
            source.resultShape(),
            source.status(),
            source.version(),
            currentStepIndex,
            source.attempt(),
            source.leaseOwner(),
            source.leaseExpiresEpochMs(),
            source.nextDueEpochMs(),
            source.lastTransitionKey(),
            source.inputPayload(),
            source.awaitUnitId(),
            source.resultPayload(),
            source.errorCode(),
            source.errorMessage(),
            source.createdAtEpochMs(),
            source.updatedAtEpochMs(),
            source.ttlEpochS());
    }

    private ExecutionRecord<Object, Object> recordWithStatus(
        ExecutionRecord<Object, Object> source,
        ExecutionStatus status,
        long version,
        int attempt) {
        return new ExecutionRecord<>(
            source.tenantId(),
            source.executionId(),
            source.executionKey(),
            source.pipelineId(),
            source.contractVersion(),
            source.releaseVersion(),
            source.resultShape(),
            status,
            version,
            source.currentStepIndex(),
            attempt,
            source.leaseOwner(),
            source.leaseExpiresEpochMs(),
            source.nextDueEpochMs(),
            source.lastTransitionKey(),
            source.inputPayload(),
            source.awaitUnitId(),
            source.resultPayload(),
            source.errorCode(),
            source.errorMessage(),
            source.createdAtEpochMs(),
            source.updatedAtEpochMs(),
            source.ttlEpochS());
    }

    private ExecutionRecord<Object, Object> createRecord(
        String tenantId,
        String executionId,
        String executionKey,
        ExecutionResultShape resultShape) {
        return createRecord(
            tenantId,
            executionId,
            executionKey,
            "local-pipeline",
            "local-contract",
            "local-contract",
            resultShape);
    }

    private ExecutionRecord<Object, Object> createRecord(
        String tenantId,
        String executionId,
        String executionKey,
        String pipelineId,
        String contractVersion,
        String releaseVersion,
        ExecutionResultShape resultShape) {
        return new ExecutionRecord<>(
            tenantId,
            executionId,
            executionKey,
            pipelineId,
            contractVersion,
            releaseVersion,
            resultShape,
            ExecutionStatus.QUEUED,
            0L,
            0,
            0,
            null,
            0L,
            0L,
            null,
            null,
            null,
            null,
            null,
            null,
            1L,
            1L,
            99999999L);
    }

    private ExecutionRecord<Object, Object> succeededRecord(
        String tenantId,
        String executionId,
        String executionKey,
        ExecutionResultShape resultShape,
        List<?> resultPayload) {
        return new ExecutionRecord<>(
            tenantId,
            executionId,
            executionKey,
            resultShape,
            ExecutionStatus.SUCCEEDED,
            1L,
            0,
            0,
            null,
            0L,
            0L,
            null,
            null,
            null,
            resultPayload,
            null,
            null,
            1L,
            1L,
            99999999L);
    }

    private record NonSerializableOutput(Object writer) {
    }

    private AwaitInteractionRecord awaitRecord() {
        return new AwaitInteractionRecord(
            "tenant-1",
            "exec-1",
            "ProcessApprovalService",
            2,
            Decision.class.getName(),
            "interaction-1",
            "corr-1",
            "cause-1",
            "idem-1",
            1L,
            AwaitInteractionStatus.COMPLETED,
            java.util.Map.of("value", "request"),
            java.util.Map.of("value", "approved"),
            "unit-1",
            null,
            "user-1",
            null,
            null,
            "interaction-api",
            java.util.Map.of(),
            System.currentTimeMillis() + 1000,
            1L,
            2L,
            99999999L);
    }

    private AwaitInteractionRecord itemAwaitRecord(
        int itemIndex,
        AwaitInteractionStatus status,
        String decision) {
        return itemAwaitRecord("exec-1", itemIndex, status, decision);
    }

    private AwaitInteractionRecord itemAwaitRecord(
        String executionId,
        int itemIndex,
        AwaitInteractionStatus status,
        String decision) {
        return itemAwaitRecord(executionId, itemIndex, status, decision, "unit-1");
    }

    private AwaitInteractionRecord itemAwaitRecord(
        String executionId,
        int itemIndex,
        AwaitInteractionStatus status,
        String decision,
        String unitId) {
        return new AwaitInteractionRecord(
            "tenant-1",
            executionId,
            "AwaitPaymentProvider",
            2,
            Decision.class.getName(),
            "interaction-" + itemIndex,
            "corr-" + itemIndex,
            "cause-" + itemIndex,
            "idem-" + itemIndex,
            1L,
            status,
            java.util.Map.of("value", "request-" + itemIndex),
            decision == null ? null : java.util.Map.of("value", decision),
            unitId,
            itemIndex,
            "user-1",
            null,
            null,
            "kafka",
            java.util.Map.of(),
            System.currentTimeMillis() + 1000,
            1L,
            2L,
            99999999L);
    }

    private AwaitUnitRecord awaitUnit(
        String unitId,
        AwaitUnitStatus status,
        Integer expectedItemCount,
        int completedItemCount,
        boolean dispatchComplete,
        String primaryInteractionId) {
        String executionId = AwaitUnitOccurrence.fromUnitId(unitId)
            .map(AwaitUnitOccurrence::executionId)
            .orElse("exec-1");
        return awaitUnit(unitId, executionId, status, expectedItemCount, completedItemCount,
            dispatchComplete, primaryInteractionId);
    }

    private AwaitUnitRecord awaitUnit(
        String unitId,
        String executionId,
        AwaitUnitStatus status,
        Integer expectedItemCount,
        int completedItemCount,
        boolean dispatchComplete,
        String primaryInteractionId) {
        AwaitUnitOccurrence.fromUnitId(unitId).ifPresent(occurrence -> assertTrue(
            occurrence.matches("tenant-1", executionId, "AwaitPaymentProvider", 2),
            "qualified Await unit must match the fixture execution and step"));
        return new AwaitUnitRecord(
            "tenant-1",
            unitId,
            executionId,
            "AwaitPaymentProvider",
            2,
            "ONE_TO_ONE",
            1L,
            status,
            primaryInteractionId,
            expectedItemCount,
            completedItemCount,
            primaryInteractionId != null || completedItemCount == 0
                ? java.util.Set.of()
                : completedItemCount == 1 ? java.util.Set.of("item:0") : java.util.Set.of("item:0", "item:1"),
            dispatchComplete,
            1L,
            1L,
            99999999L);
    }

    private AwaitUnitRecord withContinuationFact(AwaitUnitRecord unit, int itemIndex) {
        java.util.Set<String> completedItemKeys = new java.util.HashSet<>(unit.completedItemKeys());
        completedItemKeys.add(AwaitUnitRecord.continuationCompletionKey(itemIndex));
        return new AwaitUnitRecord(
            unit.tenantId(), unit.unitId(), unit.executionId(), unit.stepId(), unit.stepIndex(),
            unit.cardinality(), unit.version() + 1, unit.status(), unit.primaryInteractionId(),
            unit.expectedItemCount(), unit.completedItemCount(), completedItemKeys, unit.dispatchComplete(),
            unit.createdAtEpochMs(), unit.updatedAtEpochMs(), unit.ttlEpochS());
    }

    private record Decision(String value) {
    }

    private static final class NestedDecisionEnvelope {
        public record Decision(String value) {
        }
    }
}
