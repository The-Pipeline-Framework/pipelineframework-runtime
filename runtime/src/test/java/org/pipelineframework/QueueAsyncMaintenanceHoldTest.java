package org.pipelineframework;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.lenient;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import io.smallrye.mutiny.Uni;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.pipelineframework.awaitable.AwaitCoordinator;
import org.pipelineframework.config.PipelineResilienceConfig;
import org.pipelineframework.invocation.PipelineInvocationRuntime;
import org.pipelineframework.orchestrator.CoordinatorStepUsageRecorder;
import org.pipelineframework.orchestrator.CoordinatorSweepResult;
import org.pipelineframework.orchestrator.DeadLetterPublisher;
import org.pipelineframework.orchestrator.ExecutionRecord;
import org.pipelineframework.orchestrator.ExecutionResultShape;
import org.pipelineframework.orchestrator.ExecutionResultShapeResolver;
import org.pipelineframework.orchestrator.ExecutionStatus;
import org.pipelineframework.orchestrator.ExecutionWorkItem;
import org.pipelineframework.orchestrator.InMemoryExecutionStateStore;
import org.pipelineframework.orchestrator.JsonTransitionPayloadCodec;
import org.pipelineframework.orchestrator.LocalControlPlaneAdmissionPolicy;
import org.pipelineframework.orchestrator.MaintenanceHoldCommand;
import org.pipelineframework.orchestrator.MaintenanceHoldObservation;
import org.pipelineframework.orchestrator.MaintenanceHoldQuery;
import org.pipelineframework.orchestrator.MaintenanceHoldReleaseCommand;
import org.pipelineframework.orchestrator.OrchestratorIdempotencyPolicy;
import org.pipelineframework.orchestrator.OrchestratorMode;
import org.pipelineframework.orchestrator.PipelineOrchestratorConfig;
import org.pipelineframework.orchestrator.PipelineTransitionWorker;
import org.pipelineframework.orchestrator.TransitionResultEnvelope;
import org.pipelineframework.orchestrator.TransitionWorkerExecutionMode;
import org.pipelineframework.orchestrator.TransitionWorkerExecutor;
import org.pipelineframework.orchestrator.WorkDispatcher;
import org.pipelineframework.orchestrator.controlplane.InMemoryControlPlaneJournal;
import org.pipelineframework.orchestrator.controlplane.SegmentBoundaryLedger;
import org.pipelineframework.orchestrator.dto.RunAsyncAcceptedDto;
import org.pipelineframework.orchestrator.release.PipelineContractDescriptor;
import org.pipelineframework.orchestrator.release.PipelineReleaseRecord;
import org.pipelineframework.orchestrator.release.PipelineReleaseRegistry;
import org.pipelineframework.runtime.core.resilience.CircuitBreakerListener;
import org.pipelineframework.runtime.core.resilience.CircuitScope;
import org.pipelineframework.runtime.core.resilience.InMemorySharedCircuitStateStore;
import org.pipelineframework.runtime.core.resilience.ScopeRoutingCircuitBreaker;
import org.pipelineframework.runtime.core.resilience.SharedCircuitBreaker;
import org.pipelineframework.runtime.core.resilience.SharedCircuitStatus;
import org.pipelineframework.runtime.core.resilience.InMemoryCircuitBreaker;

class QueueAsyncMaintenanceHoldTest {

    private MutableClock clock;
    private InMemoryExecutionStateStore stateStore;
    private InMemorySharedCircuitStateStore circuitStore;
    private RecordingWorkDispatcher dispatcher;
    private DeadLetterPublisher dlq;
    private CoordinatorStepUsageRecorder usageRecorder;
    private PipelineOrchestratorConfig config;
    private QueueAsyncCoordinator coordinator;
    private LocalPipelineControlPlane controlPlane;
    private PipelineResilienceConfig resilienceConfig;
    private SharedCircuitBreaker sharedBreaker;

    @BeforeEach
    void setUp() {
        clock = new MutableClock(Instant.now());
        stateStore = new InMemoryExecutionStateStore();
        circuitStore = new InMemorySharedCircuitStateStore(clock);
        dispatcher = new RecordingWorkDispatcher();
        dlq = mock(DeadLetterPublisher.class);
        lenient().when(dlq.providerName()).thenReturn("mock-dlq");
        lenient().when(dlq.startupValidationError()).thenReturn(Optional.empty());
        lenient().when(dlq.publish(any())).thenReturn(Uni.createFrom().voidItem());

        usageRecorder = mock(CoordinatorStepUsageRecorder.class);
        lenient().when(usageRecorder.effectiveMaxStepsPerExecutionAsync(any())).thenReturn(Uni.createFrom().item(java.util.OptionalInt.empty()));
        lenient().when(usageRecorder.effectiveMaxTransitionPayloadBytesAsync(any())).thenReturn(Uni.createFrom().item(0));
        lenient().when(usageRecorder.recordStep(any()))
            .thenReturn(Uni.createFrom().item(mock(org.pipelineframework.orchestrator.TenantUsageRecordResult.class)));

        config = mockConfig(Optional.of(Duration.ofMinutes(15)), 2);
        resilienceConfig = resilienceConfig(
            Duration.ofSeconds(1), Duration.ofSeconds(2), Duration.ofMinutes(5), Duration.ofMillis(500));
        sharedBreaker = new SharedCircuitBreaker(
            circuitStore,
            clock,
            resilienceConfig.shared().maxStateStaleness(),
            resilienceConfig.shared().backendRetryDelay(),
            resilienceConfig.shared().maintenanceRetryDelay(),
            CircuitBreakerListener.NOOP);

        ExecutionFailureHandler failureHandler = new ExecutionFailureHandler();
        failureHandler.orchestratorConfig = config;
        failureHandler.segmentBoundaryLedger = new SegmentBoundaryLedger(new InMemoryControlPlaneJournal());
        failureHandler.stepUsageRecorder = usageRecorder;

        ExecutionInputPolicy inputPolicy = new ExecutionInputPolicy();
        inputPolicy.orchestratorConfig = config;

        AwaitCoordinator awaitCoordinator = mock(AwaitCoordinator.class);
        lenient().when(awaitCoordinator.findDueTimeoutConsequences(any(Long.class), any(Integer.class)))
            .thenReturn(Uni.createFrom().item(List.of()));
        lenient().when(awaitCoordinator.findTimedOut(any(Long.class), any(Integer.class)))
            .thenReturn(Uni.createFrom().item(List.of()));

        coordinator = new QueueAsyncCoordinator();
        coordinator.orchestratorConfig = config;
        coordinator.executionStateStore = stateStore;
        coordinator.workDispatcher = dispatcher;
        coordinator.deadLetterPublisher = dlq;
        coordinator.executionFailureHandler = failureHandler;
        coordinator.executionInputPolicy = inputPolicy;
        coordinator.executionResultShapeResolver = mockShapeResolver();
        coordinator.releaseRegistry = mockReleaseRegistry();
        coordinator.awaitCoordinator = awaitCoordinator;
        coordinator.transitionPayloadCodec = new JsonTransitionPayloadCodec();
        coordinator.controlPlaneAdmissionPolicy = new LocalControlPlaneAdmissionPolicy(config);
        coordinator.segmentBoundaryLedger = new SegmentBoundaryLedger(new InMemoryControlPlaneJournal());
        coordinator.stepUsageRecorder = usageRecorder;
        coordinator.transitionWorkerExecutor = new TransitionWorkerExecutor(config, new PipelineInvocationRuntime());
        coordinator.maintenanceHoldFlow = new QueueAsyncMaintenanceHoldFlow(
            config,
            Optional.of(resilienceConfig),
            Optional.of(circuitStore),
            Optional.of(new ScopeRoutingCircuitBreaker(new InMemoryCircuitBreaker(clock), sharedBreaker)),
            Optional.of(new PipelineInvocationRuntime()),
            stateStore,
            clock);
        coordinator.initializeQueueMode();
        controlPlane = new LocalPipelineControlPlane();
        controlPlane.queueAsyncCoordinator = coordinator;
    }

    @Test
    void intakeStaysOpenAndParksInWaitRetryWithoutBurningAttemptOrDlqDuringHold() {
        MaintenanceHoldObservation held = controlPlane.placeMaintenanceHold(new MaintenanceHoldCommand(
            Optional.empty(),
            Optional.of("tenant-a"),
            Optional.of("orders"),
            "hold-cutover-1",
            "db-upgrade-bot",
            "pg-major-version-cutover",
            Duration.ofSeconds(60))).await().indefinitely();
        assertEquals(SharedCircuitStatus.HELD, held.status());
        assertEquals("execution:tenant-a:orders", held.circuitIdentity());

        // Fresh hold with 0 active in-flight executions BEFORE propagation fence elapses must NOT report drained.
        assertEquals(0, held.activeInFlightExecutions());
        assertFalse(held.cacheFenceSatisfied());
        assertFalse(held.drained());

        AtomicInteger workerCalls = new AtomicInteger();
        PipelineTransitionWorker worker = command -> {
            workerCalls.incrementAndGet();
            return Uni.createFrom().item(TransitionResultEnvelope.completedInProcess(List.of("done")));
        };

        InMemoryExecutionStateStore spyStore = org.mockito.Mockito.spy(stateStore);
        coordinator.executionStateStore = spyStore;
        coordinator.maintenanceHoldFlow.bindExecutionStateStore(spyStore);
        coordinator.initializeQueueMode();

        List<String> executionIds = new ArrayList<>();
        for (int i = 0; i < 5; i++) {
            RunAsyncAcceptedDto accepted = coordinator.executePipelineAsync(
                "payload-" + i, "tenant-a", "key-" + i, false, "orders", "v1", "1.0.0").await().indefinitely();
            assertFalse(accepted.duplicate());
            assertEquals(ExecutionStatus.QUEUED,
                stateStore.getExecution("tenant-a", accepted.executionId()).await().indefinitely().orElseThrow().status());
            executionIds.add(accepted.executionId());
        }

        // Processing work items while HELD parks them cleanly in WAIT_RETRY via pre-claim deferral (zero claimLease calls).
        for (String id : executionIds) {
            coordinator.processExecutionWorkItem(new ExecutionWorkItem("tenant-a", id), worker).await().indefinitely();
            ExecutionRecord<Object, Object> record = stateStore.getExecution("tenant-a", id).await().indefinitely().orElseThrow();
            assertEquals(ExecutionStatus.WAIT_RETRY, record.status());
            assertEquals(0, record.attempt(), "Proactive maintenance deferral must never burn retry attempts");
            assertEquals("circuit_maintenance_hold", record.errorCode());
            assertEquals("execution:tenant-a:orders", record.circuitIdentity());
            assertEquals(1, record.circuitDeferralCount());
        }
        verify(spyStore, never()).claimLease(org.mockito.ArgumentMatchers.eq("tenant-a"), any(), any(), any(Long.class), any(Long.class));

        // Zero downstream worker calls, zero DLQ publications, zero step usage records.
        assertEquals(0, workerCalls.get());
        verify(dlq, never()).publish(any());
        verify(usageRecorder, never()).recordStep(any());

        // Sweep skips actively held WAIT_RETRY executions rather than churning SQS.
        int enqueuedBeforeSweep = dispatcher.enqueuedNow.size();
        CoordinatorSweepResult sweep = coordinator.sweepOnce(System.currentTimeMillis() + 10_000L).await().indefinitely();
        assertEquals(0, sweep.dispatchedExecutionCount());
        assertEquals(enqueuedBeforeSweep, dispatcher.enqueuedNow.size());

        // Another tenant/pipeline executes unaffected while tenant-a:orders is held.
        RunAsyncAcceptedDto tenantB = coordinator.executePipelineAsync(
            "payload-b", "tenant-b", "key-b", false, "billing", "v1", "1.0.0").await().indefinitely();
        coordinator.processExecutionWorkItem(new ExecutionWorkItem("tenant-b", tenantB.executionId()), worker)
            .await().indefinitely();
        assertEquals(1, workerCalls.get());
        assertEquals(ExecutionStatus.SUCCEEDED,
            stateStore.getExecution("tenant-b", tenantB.executionId()).await().indefinitely().orElseThrow().status());
    }

    @Test
    void drainBarrierRequiresPropagationFenceAndZeroInFlightWithoutRunningFlickerFromNewIntake() throws Exception {
        CountDownLatch workerEntered = new CountDownLatch(1);
        CountDownLatch releaseWorker = new CountDownLatch(1);
        AtomicInteger workerCalls = new AtomicInteger();

        PipelineTransitionWorker blockingWorker = command -> {
            workerCalls.incrementAndGet();
            workerEntered.countDown();
            return Uni.createFrom().item(() -> {
                try {
                    assertTrue(releaseWorker.await(5, TimeUnit.SECONDS));
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new IllegalStateException(e);
                }
                return TransitionResultEnvelope.completedInProcess(List.of("committed"));
            }).runSubscriptionOn(Executors.newSingleThreadExecutor());
        };

        // Start a pre-hold execution that is actively in-flight against downstream dependency.
        RunAsyncAcceptedDto preHold = coordinator.executePipelineAsync(
            "in-flight", "tenant-a", "pre-hold-key", false, "orders", "v1", "1.0.0").await().indefinitely();
        ExecutorService executor = Executors.newSingleThreadExecutor();
        try {
            Future<?> inFlightFuture = executor.submit(() -> coordinator.processExecutionWorkItem(
                new ExecutionWorkItem("tenant-a", preHold.executionId()), blockingWorker).await().indefinitely());
            assertTrue(workerEntered.await(5, TimeUnit.SECONDS));

            // Place hold while pre-hold execution is mid-flight.
            MaintenanceHoldObservation initial = controlPlane.placeMaintenanceHold(new MaintenanceHoldCommand(
                Optional.empty(), Optional.of("tenant-a"), Optional.of("orders"),
                "hold-drain", "cutover-bot", "switchover", Duration.ofSeconds(60))).await().indefinitely();
            assertEquals(SharedCircuitStatus.HELD, initial.status());
            assertFalse(initial.cacheFenceSatisfied(), "Cache fence cannot be satisfied immediately at T0");
            assertEquals(1, initial.activeInFlightExecutions());
            assertFalse(initial.drained());

            // Advance past propagation fence (1s staleness + 500ms clock skew margin = 1.5s) while pre-hold is still running.
            clock.advance(Duration.ofMillis(1600));
            MaintenanceHoldObservation stillRunning = controlPlane.observeMaintenanceHold(new MaintenanceHoldQuery(
                Optional.empty(), Optional.of("tenant-a"), Optional.of("orders"))).await().indefinitely();
            assertTrue(stillRunning.cacheFenceSatisfied());
            assertEquals(1, stillRunning.activeInFlightExecutions());
            assertFalse(stillRunning.drained());

            // Admit & process 3 new requests while pre-hold is running: pre-claim deferral must NOT touch RUNNING.
            InMemoryExecutionStateStore drainSpyStore = org.mockito.Mockito.spy(stateStore);
            coordinator.executionStateStore = drainSpyStore;
            coordinator.maintenanceHoldFlow.bindExecutionStateStore(drainSpyStore);
            coordinator.initializeQueueMode();
            for (int i = 0; i < 3; i++) {
                RunAsyncAcceptedDto arriving = coordinator.executePipelineAsync(
                    "new-" + i, "tenant-a", "arriving-" + i, false, "orders", "v1", "1.0.0").await().indefinitely();
                coordinator.processExecutionWorkItem(
                    new ExecutionWorkItem("tenant-a", arriving.executionId()), blockingWorker).await().indefinitely();
                assertEquals(ExecutionStatus.WAIT_RETRY,
                    stateStore.getExecution("tenant-a", arriving.executionId()).await().indefinitely().orElseThrow().status());
            }
            verify(drainSpyStore, never()).claimLease(any(), any(), any(), any(Long.class), any(Long.class));
            assertEquals(1, workerCalls.get(), "New arrivals must never invoke worker during hold");
            MaintenanceHoldObservation duringIntake = controlPlane.observeMaintenanceHold(new MaintenanceHoldQuery(
                Optional.empty(), Optional.of("tenant-a"), Optional.of("orders"))).await().indefinitely();
            assertEquals(1, duringIntake.activeInFlightExecutions());
            assertFalse(duringIntake.drained());

            // Let the pre-hold transition commit -> drain barrier deterministically flips to drained == true!
            releaseWorker.countDown();
            inFlightFuture.get(5, TimeUnit.SECONDS);

            MaintenanceHoldObservation drained = controlPlane.observeMaintenanceHold(new MaintenanceHoldQuery(
                Optional.empty(), Optional.of("tenant-a"), Optional.of("orders"))).await().indefinitely();
            assertEquals(SharedCircuitStatus.HELD, drained.status());
            assertTrue(drained.cacheFenceSatisfied());
            assertEquals(0, drained.activeInFlightExecutions());
            assertTrue(drained.drained());
        } finally {
            releaseWorker.countDown();
            executor.shutdownNow();
        }
    }

    @Test
    void explicitReleaseResumesParkedWorkRespectingConcurrencyCap() throws Exception {
        // Place 60s hold, park 8 executions, release early -> resumes promptly respecting maxInFlight=2.
        controlPlane.placeMaintenanceHold(new MaintenanceHoldCommand(
            Optional.empty(), Optional.of("tenant-a"), Optional.of("orders"),
            "hold-release", "ops", "cutover", Duration.ofSeconds(60))).await().indefinitely();

        AtomicInteger activeWorkers = new AtomicInteger();
        AtomicInteger peakWorkers = new AtomicInteger();
        PipelineTransitionWorker meteredWorker = command -> Uni.createFrom().item(() -> {
            int current = activeWorkers.incrementAndGet();
            peakWorkers.accumulateAndGet(current, Math::max);
            try {
                Thread.sleep(30L);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            } finally {
                activeWorkers.decrementAndGet();
            }
            return TransitionResultEnvelope.completedInProcess(List.of("ok"));
        }).runSubscriptionOn(Executors.newCachedThreadPool());

        List<String> ids = new ArrayList<>();
        long latestDueEpochMs = 0L;
        for (int i = 0; i < 8; i++) {
            RunAsyncAcceptedDto accepted = coordinator.executePipelineAsync(
                "item-" + i, "tenant-a", "rel-" + i, false, "orders", "v1", "1.0.0").await().indefinitely();
            ids.add(accepted.executionId());
            coordinator.processExecutionWorkItem(new ExecutionWorkItem("tenant-a", accepted.executionId()), meteredWorker)
                .await().indefinitely();
            // Confirm notBefore is bounded (~2-2.5s), NOT stranded at the 60s fail-safe TTL.
            Duration delayed = dispatcher.delayedEnqueues.getLast();
            assertTrue(delayed.toMillis() <= 3_500L, "Expected bounded maintenance retry delay, got " + delayed);
            latestDueEpochMs = Math.max(latestDueEpochMs,
                stateStore.getExecution("tenant-a", accepted.executionId()).await().indefinitely().orElseThrow().nextDueEpochMs());
        }

        // Release early (idempotent second release also succeeds).
        clock.advance(Duration.ofSeconds(10));
        MaintenanceHoldObservation released = controlPlane.releaseMaintenanceHold(new MaintenanceHoldReleaseCommand(
            Optional.empty(), Optional.of("tenant-a"), Optional.of("orders"), Optional.of("hold-release")))
            .await().indefinitely();
        assertEquals(SharedCircuitStatus.CLOSED, released.status());
        assertFalse(released.drained());

        MaintenanceHoldObservation releasedAgain = controlPlane.releaseMaintenanceHold(new MaintenanceHoldReleaseCommand(
            Optional.empty(), Optional.of("tenant-a"), Optional.of("orders"), Optional.of("hold-release")))
            .await().indefinitely();
        assertEquals(SharedCircuitStatus.CLOSED, releasedAgain.status());

        // Sweep dispatches all 8 once their short maintenance retry delay elapses.
        CoordinatorSweepResult postReleaseSweep = coordinator.sweepOnce(latestDueEpochMs + 100L)
            .await().indefinitely();
        assertEquals(8, postReleaseSweep.dispatchedExecutionCount());

        // Wait until the bounded maintenance retry window (~2-2.5s) elapses so all 8 contend simultaneously.
        long waitMs = latestDueEpochMs - System.currentTimeMillis() + 50L;
        if (waitMs > 0L) {
            Thread.sleep(waitMs);
        }

        ExecutorService pool = Executors.newFixedThreadPool(8);
        try {
            long deadlineMs = System.currentTimeMillis() + 5_000L;
            while (System.currentTimeMillis() < deadlineMs) {
                List<String> pending = ids.stream()
                    .filter(id -> stateStore.getExecution("tenant-a", id).await().indefinitely().orElseThrow().status()
                        != ExecutionStatus.SUCCEEDED)
                    .toList();
                if (pending.isEmpty()) {
                    break;
                }
                List<Future<?>> batch = new ArrayList<>();
                for (String id : pending) {
                    batch.add(pool.submit(() -> coordinator.processExecutionWorkItem(
                        new ExecutionWorkItem("tenant-a", id), meteredWorker).await().indefinitely()));
                }
                for (Future<?> f : batch) {
                    f.get(5, TimeUnit.SECONDS);
                }
                Thread.sleep(20L);
            }
            for (String id : ids) {
                assertEquals(ExecutionStatus.SUCCEEDED,
                    stateStore.getExecution("tenant-a", id).await().indefinitely().orElseThrow().status());
            }
            assertTrue(peakWorkers.get() <= 2, "Peak worker concurrency exceeded cap: " + peakWorkers.get());
        } finally {
            pool.shutdownNow();
        }
    }

    @Test
    void failSafeLeaseExpiryRecoversAutomaticallyAfterOperatorCrash() throws Exception {
        PipelineTransitionWorker worker = command ->
            Uni.createFrom().item(TransitionResultEnvelope.completedInProcess(List.of("ok")));

        // Place hold and never call release (simulating a crashed operator/automation process).
        controlPlane.placeMaintenanceHold(new MaintenanceHoldCommand(
            Optional.empty(), Optional.of("tenant-a"), Optional.of("orders"),
            "hold-crash", "crashed-bot", "rotation", Duration.ofSeconds(30))).await().indefinitely();
        RunAsyncAcceptedDto duringCrashHold = coordinator.executePipelineAsync(
            "after-crash", "tenant-a", "crash-key", false, "orders", "v1", "1.0.0").await().indefinitely();
        coordinator.processExecutionWorkItem(new ExecutionWorkItem("tenant-a", duringCrashHold.executionId()), worker)
            .await().indefinitely();
        ExecutionRecord<Object, Object> parked = stateStore.getExecution("tenant-a", duringCrashHold.executionId())
            .await().indefinitely().orElseThrow();
        assertEquals(ExecutionStatus.WAIT_RETRY, parked.status());
        assertEquals("circuit_maintenance_hold", parked.errorCode());

        // Advance past 30s fail-safe TTL without calling release -> automatically recovers to CLOSED.
        clock.advance(Duration.ofSeconds(31));
        MaintenanceHoldObservation expired = controlPlane.observeMaintenanceHold(new MaintenanceHoldQuery(
            Optional.empty(), Optional.of("tenant-a"), Optional.of("orders"))).await().indefinitely();
        assertEquals(SharedCircuitStatus.CLOSED, expired.status());
        assertFalse(expired.drained());

        // Once the short maintenance retry delay elapses, work item claims and completes cleanly.
        long waitMs = parked.nextDueEpochMs() - System.currentTimeMillis() + 50L;
        if (waitMs > 0L) {
            Thread.sleep(waitMs);
        }
        coordinator.processExecutionWorkItem(new ExecutionWorkItem("tenant-a", duringCrashHold.executionId()), worker)
            .await().indefinitely();
        assertEquals(ExecutionStatus.SUCCEEDED,
            stateStore.getExecution("tenant-a", duringCrashHold.executionId()).await().indefinitely().orElseThrow().status());
    }

    @Test
    void rejectsHoldWhenDeferralGuardrailWouldExhaustBeforeLeaseExpiry() {
        // TTL <= cache propagation fence (1s staleness + 500ms skew = 1.5s) fails closed so hold can drain.
        assertThrows(IllegalArgumentException.class, () -> controlPlane.placeMaintenanceHold(
            new MaintenanceHoldCommand(
                Optional.empty(), Optional.of("tenant-a"), Optional.of("orders"),
                "too-short", "ops", "upgrade", Duration.ofMillis(1_500))).await().indefinitely());

        // TTL exceeding max-maintenance-hold-ttl (PT5M) fails closed.
        assertThrows(IllegalArgumentException.class, () -> controlPlane.placeMaintenanceHold(
            new MaintenanceHoldCommand(
                Optional.empty(), Optional.of("tenant-a"), Optional.of("orders"),
                "too-long", "ops", "upgrade", Duration.ofMinutes(6))).await().indefinitely());

        // TTL >= max-circuit-deferral fails closed so planned holds cannot trigger circuit_deferral_exhausted DLQ.
        when(config.maxCircuitDeferral()).thenReturn(Optional.of(Duration.ofSeconds(30)));
        assertThrows(IllegalArgumentException.class, () -> controlPlane.placeMaintenanceHold(
            new MaintenanceHoldCommand(
                Optional.empty(), Optional.of("tenant-a"), Optional.of("orders"),
                "exceeds-deferral", "ops", "upgrade", Duration.ofSeconds(30))).await().indefinitely());

        // Missing max-circuit-deferral fails closed.
        when(config.maxCircuitDeferral()).thenReturn(Optional.empty());
        assertThrows(IllegalArgumentException.class, () -> controlPlane.placeMaintenanceHold(
            new MaintenanceHoldCommand(
                Optional.empty(), Optional.of("tenant-a"), Optional.of("orders"),
                "no-deferral", "ops", "upgrade", Duration.ofSeconds(10))).await().indefinitely());
    }

    @Test
    void postClaimDekkerBarrierCatchesHoldPlacedDuringPreClaimToClaimToctouWindow() {
        // Reproduce the exact pre-claim -> claimLease TOCTOU window:
        // 1. Pre-claim check runs while circuit is CLOSED (allowed to proceed).
        // 2. While worker pauses inside ControlPlaneAdmissionPolicy before claimLease, hold is placed
        //    and cache fence elapses (observeMaintenanceHold sees drained == true).
        // 3. Worker proceeds into claimLease -> runClaimed's post-claim Dekker barrier catches HELD
        //    and parks in WAIT_RETRY with ZERO worker invocations and attempt == 0!
        AtomicInteger workerCalls = new AtomicInteger();
        PipelineTransitionWorker worker = command -> {
            workerCalls.incrementAndGet();
            return Uni.createFrom().item(TransitionResultEnvelope.completedInProcess(List.of("leaked")));
        };
        org.pipelineframework.orchestrator.ControlPlaneAdmissionPolicy racingPolicy =
            new org.pipelineframework.orchestrator.ControlPlaneAdmissionPolicy() {
                private final LocalControlPlaneAdmissionPolicy delegate = new LocalControlPlaneAdmissionPolicy(config);
                private boolean holdPlaced;

                @Override
                public org.pipelineframework.orchestrator.ControlPlaneAdmissionDecision admit(
                    org.pipelineframework.orchestrator.ControlPlaneAdmissionRequest request
                ) {
                    return delegate.admit(request);
                }

                @Override
                public Uni<org.pipelineframework.orchestrator.ControlPlaneTransitionAdmission> admitTransitionAsync(
                    org.pipelineframework.orchestrator.ControlPlaneAdmissionRequest request
                ) {
                    if (!holdPlaced) {
                        holdPlaced = true;
                        controlPlane.placeMaintenanceHold(new MaintenanceHoldCommand(
                            Optional.empty(), Optional.of("tenant-a"), Optional.of("orders"),
                            "hold-toctou", "cutover-bot", "switchover", Duration.ofSeconds(60)))
                            .await().indefinitely();
                        clock.advance(Duration.ofMillis(1_600));
                        MaintenanceHoldObservation observed = controlPlane.observeMaintenanceHold(
                            new MaintenanceHoldQuery(Optional.empty(), Optional.of("tenant-a"), Optional.of("orders")))
                            .await().indefinitely();
                        assertTrue(observed.drained(), "Hold observation saw 0 RUNNING leases right before claimLease");
                    }
                    return delegate.admitTransitionAsync(request);
                }
            };
        coordinator.controlPlaneAdmissionPolicy = racingPolicy;
        coordinator.initializeQueueMode();

        RunAsyncAcceptedDto accepted = coordinator.executePipelineAsync(
            "toctou-payload", "tenant-a", "toctou-key", false, "orders", "v1", "1.0.0").await().indefinitely();
        coordinator.processExecutionWorkItem(new ExecutionWorkItem("tenant-a", accepted.executionId()), worker)
            .await().indefinitely();

        assertEquals(0, workerCalls.get(), "Post-claim Dekker barrier must prevent any leaked write after drained==true");
        ExecutionRecord<Object, Object> record = stateStore.getExecution("tenant-a", accepted.executionId())
            .await().indefinitely().orElseThrow();
        assertEquals(ExecutionStatus.WAIT_RETRY, record.status());
        assertEquals(0, record.attempt());
        assertEquals("circuit_maintenance_hold", record.errorCode());
        verify(dlq, never()).publish(any());
        verify(usageRecorder, never()).recordStep(any());
    }

    @Test
    void holdRenewalEnforcesCumulativeTtlCeilingAndMultiTenantSweepAvoidsStarvation() {
        // 1. Cumulative renewal ceiling: max-maintenance-hold-ttl is 5m; place 4m, advance 3m, renew 4m (7m total) -> rejected.
        controlPlane.placeMaintenanceHold(new MaintenanceHoldCommand(
            Optional.empty(), Optional.of("tenant-a"), Optional.of("orders"),
            "hold-renew", "ops", "upgrade", Duration.ofMinutes(4))).await().indefinitely();
        clock.advance(Duration.ofMinutes(3));
        assertThrows(IllegalArgumentException.class, () -> controlPlane.placeMaintenanceHold(
            new MaintenanceHoldCommand(
                Optional.empty(), Optional.of("tenant-a"), Optional.of("orders"),
                "hold-renew", "ops", "upgrade-ext", Duration.ofMinutes(4))).await().indefinitely());

        // 2. Multi-tenant sweep isolation: 12 held WAIT_RETRY items for tenant-a:orders at strictly older due times
        //    must NOT starve 3 due eligible items for tenant-b:billing even when sweepLimit == 5!
        when(config.sweepLimit()).thenReturn(5);
        long baseNow = System.currentTimeMillis();
        for (int i = 0; i < 12; i++) {
            RunAsyncAcceptedDto held = coordinator.executePipelineAsync(
                "held-" + i, "tenant-a", "held-k-" + i, false, "orders", "v1", "1.0.0").await().indefinitely();
            stateStore.deferCircuit(
                "tenant-a", held.executionId(), 0L, baseNow - 20_000L + i, "hold-" + i,
                "execution:tenant-a:orders", "circuit_maintenance_hold", "held", 0L, 1, baseNow - 20_000L)
                .await().indefinitely();
        }
        List<String> tenantBIds = new ArrayList<>();
        for (int i = 0; i < 3; i++) {
            RunAsyncAcceptedDto ok = coordinator.executePipelineAsync(
                "ok-" + i, "tenant-b", "ok-k-" + i, false, "billing", "v1", "1.0.0").await().indefinitely();
            stateStore.scheduleRetry(
                "tenant-b", ok.executionId(), 0L, 1, baseNow - 1_000L + i, "retry-" + i, "transient", "retry", baseNow - 2_000L)
                .await().indefinitely();
            tenantBIds.add(ok.executionId());
        }
        // Prove held WAIT_RETRY records occupy the entire first due page before sweeping.
        List<ExecutionRecord<Object, Object>> firstPage = stateStore.findDueExecutions(baseNow, 5).await().indefinitely();
        assertEquals(5, firstPage.size());
        assertTrue(firstPage.stream().allMatch(r -> "tenant-a".equals(r.tenantId())),
            "Held tenant-a records must precede eligible tenant-b records in due-time order");

        dispatcher.enqueuedNow.clear();
        CoordinatorSweepResult sweep = coordinator.sweepOnce(baseNow).await().indefinitely();
        assertEquals(3, sweep.dispatchedExecutionCount(),
            "Unheld tenant-b executions must not be starved behind 12 held tenant-a WAIT_RETRY records");
        List<String> dispatchedIds = dispatcher.enqueuedNow.stream().map(ExecutionWorkItem::executionId).toList();
        assertTrue(dispatchedIds.containsAll(tenantBIds));
    }

    @Test
    void sweepFallsBackCleanlyWhenCustomStoreDoesNotSupportExclusionQuery() {
        controlPlane.placeMaintenanceHold(new MaintenanceHoldCommand(
            Optional.empty(), Optional.of("tenant-a"), Optional.of("orders"),
            "hold-fallback", "ops", "upgrade", Duration.ofSeconds(60))).await().indefinitely();

        PipelineTransitionWorker worker = command ->
            Uni.createFrom().item(TransitionResultEnvelope.completedInProcess(List.of("ok")));

        when(config.sweepLimit()).thenReturn(2);
        RunAsyncAcceptedDto held = coordinator.executePipelineAsync(
            "held-item", "tenant-a", "fb-held", false, "orders", "v1", "1.0.0").await().indefinitely();
        coordinator.processExecutionWorkItem(new ExecutionWorkItem("tenant-a", held.executionId()), worker)
            .await().indefinitely();
        long heldDue = stateStore.getExecution("tenant-a", held.executionId())
            .await().indefinitely().orElseThrow().nextDueEpochMs();

        RunAsyncAcceptedDto ok = coordinator.executePipelineAsync(
            "ok-item", "tenant-b", "fb-ok", false, "billing", "v1", "1.0.0").await().indefinitely();

        org.pipelineframework.orchestrator.ExecutionStateStore legacyStore =
            mock(org.pipelineframework.orchestrator.ExecutionStateStore.class);
        when(legacyStore.findDueExecutions(any(Long.class), any(Integer.class)))
            .thenAnswer(call -> stateStore.findDueExecutions(call.getArgument(0), call.getArgument(1)));
        when(legacyStore.findDueExecutionsExcludingCircuits(any(Long.class), any(Integer.class), any()))
            .thenReturn(Uni.createFrom().failure(new UnsupportedOperationException("legacy provider")));

        AwaitTimeoutFlow timeoutFlow = mock(AwaitTimeoutFlow.class);
        when(timeoutFlow.sweepTimedOut(any(Long.class), any(Integer.class))).thenReturn(Uni.createFrom().item(0));
        QueueAsyncSweepFlow sweepFlow = new QueueAsyncSweepFlow(
            config,
            legacyStore,
            dispatcher,
            timeoutFlow,
            coordinator.maintenanceHoldFlow);
        dispatcher.enqueuedNow.clear();

        CoordinatorSweepResult result = sweepFlow.sweepOnce(heldDue + 10_000L).await().indefinitely();
        assertEquals(1, result.dispatchedExecutionCount());
        assertEquals(List.of(ok.executionId()),
            dispatcher.enqueuedNow.stream().map(ExecutionWorkItem::executionId).toList());
    }

    @Test
    void activeMaintenanceHoldDoesNotExhaustExistingReactiveCircuitDeferralBudget() {
        when(config.maxCircuitDeferral()).thenReturn(Optional.of(Duration.ofMinutes(15)));
        PipelineTransitionWorker worker = command ->
            Uni.createFrom().item(TransitionResultEnvelope.completedInProcess(List.of("ok")));

        // Seed an execution that already spent 14m59s waiting on a reactive OPEN circuit.
        RunAsyncAcceptedDto accepted = coordinator.executePipelineAsync(
            "pre-deferred", "tenant-a", "pre-def-key", false, "orders", "v1", "1.0.0").await().indefinitely();
        long now = System.currentTimeMillis();
        stateStore.deferCircuit(
            "tenant-a", accepted.executionId(), 0L, now - 1_000L, "reactive-open-1",
            "execution:tenant-a:orders", "circuit_open", "reactive outage",
            now - Duration.ofMinutes(16).toMillis(), 2, now - 2_000L).await().indefinitely();

        // Place valid proactive maintenance hold and process due work item -> must stay in WAIT_RETRY, never DLQ.
        controlPlane.placeMaintenanceHold(new MaintenanceHoldCommand(
            Optional.empty(), Optional.of("tenant-a"), Optional.of("orders"),
            "hold-separate-budget", "ops", "cutover", Duration.ofMinutes(4))).await().indefinitely();

        coordinator.processExecutionWorkItem(new ExecutionWorkItem("tenant-a", accepted.executionId()), worker)
            .await().indefinitely();

        ExecutionRecord<Object, Object> afterHold = stateStore.getExecution("tenant-a", accepted.executionId())
            .await().indefinitely().orElseThrow();
        assertEquals(ExecutionStatus.WAIT_RETRY, afterHold.status());
        assertEquals("circuit_maintenance_hold", afterHold.errorCode());
        assertTrue(afterHold.nextDueEpochMs() > now, "Deferred retry must be scheduled in the future");
        verify(dlq, never()).publish(any());
    }

    @Test
    void postClaimBarrierDoesNotConsumeTransitionBudgetUnderMaxStepsPerExecutionOne() throws Exception {
        when(usageRecorder.effectiveMaxStepsPerExecutionAsync("tenant-a"))
            .thenReturn(Uni.createFrom().item(java.util.OptionalInt.of(1)));
        AtomicInteger workerCalls = new AtomicInteger();
        PipelineTransitionWorker worker = command -> {
            workerCalls.incrementAndGet();
            return Uni.createFrom().item(TransitionResultEnvelope.completedInProcess(List.of("done")));
        };
        org.pipelineframework.orchestrator.ControlPlaneAdmissionPolicy racingPolicy =
            new org.pipelineframework.orchestrator.ControlPlaneAdmissionPolicy() {
                private final LocalControlPlaneAdmissionPolicy delegate = new LocalControlPlaneAdmissionPolicy(config);
                private boolean holdPlaced;

                @Override
                public org.pipelineframework.orchestrator.ControlPlaneAdmissionDecision admit(
                    org.pipelineframework.orchestrator.ControlPlaneAdmissionRequest request
                ) {
                    return delegate.admit(request);
                }

                @Override
                public Uni<org.pipelineframework.orchestrator.ControlPlaneTransitionAdmission> admitTransitionAsync(
                    org.pipelineframework.orchestrator.ControlPlaneAdmissionRequest request
                ) {
                    if (!holdPlaced) {
                        holdPlaced = true;
                        controlPlane.placeMaintenanceHold(new MaintenanceHoldCommand(
                            Optional.empty(), Optional.of("tenant-a"), Optional.of("orders"),
                            "hold-budget-1", "ops", "cutover", Duration.ofSeconds(60))).await().indefinitely();
                    }
                    return delegate.admitTransitionAsync(request);
                }
            };
        coordinator.controlPlaneAdmissionPolicy = racingPolicy;
        coordinator.initializeQueueMode();

        RunAsyncAcceptedDto accepted = coordinator.executePipelineAsync(
            "budget-payload", "tenant-a", "budget-key", false, "orders", "v1", "1.0.0").await().indefinitely();
        coordinator.processExecutionWorkItem(new ExecutionWorkItem("tenant-a", accepted.executionId()), worker)
            .await().indefinitely();

        ExecutionRecord<Object, Object> parked = stateStore.getExecution("tenant-a", accepted.executionId())
            .await().indefinitely().orElseThrow();
        assertEquals(ExecutionStatus.WAIT_RETRY, parked.status());
        assertEquals(0, parked.executedTransitions(),
            "Post-claim maintenance hold deferral must reverse the unused transition charge");
        assertEquals(0, workerCalls.get());

        // Release hold and run again -> succeeds cleanly within maxStepsPerExecution=1!
        controlPlane.releaseMaintenanceHold(new MaintenanceHoldReleaseCommand(
            Optional.empty(), Optional.of("tenant-a"), Optional.of("orders"), Optional.of("hold-budget-1")))
            .await().indefinitely();
        long waitMs = parked.nextDueEpochMs() - System.currentTimeMillis() + 50L;
        if (waitMs > 0L) {
            Thread.sleep(waitMs);
        }
        coordinator.processExecutionWorkItem(new ExecutionWorkItem("tenant-a", accepted.executionId()), worker)
            .await().indefinitely();
        ExecutionRecord<Object, Object> completed = stateStore.getExecution("tenant-a", accepted.executionId())
            .await().indefinitely().orElseThrow();
        assertEquals(ExecutionStatus.SUCCEEDED, completed.status());
        assertEquals(1, workerCalls.get());
        assertEquals(1, completed.executedTransitions());
    }

    @Test
    void drainObservationCannotReportDrainedTrueWhenHoldIsReleasedDuringInFlightQuery() {
        controlPlane.placeMaintenanceHold(new MaintenanceHoldCommand(
            Optional.empty(), Optional.of("tenant-a"), Optional.of("orders"),
            "hold-race-release", "ops", "cutover", Duration.ofSeconds(60))).await().indefinitely();
        clock.advance(Duration.ofSeconds(2)); // past propagation fence

        org.pipelineframework.orchestrator.ExecutionStateStore releasingStore =
            mock(org.pipelineframework.orchestrator.ExecutionStateStore.class);
        when(releasingStore.observeInFlightExecutions(any(), any(), any(Long.class))).thenAnswer(call -> {
            // Concurrent release happens right before/during the in-flight query returning 0 active leases.
            circuitStore.releaseMaintenanceHold(
                org.pipelineframework.runtime.core.resilience.CircuitIdentity.forExecutionScope("tenant-a", "orders"),
                Optional.of("hold-race-release"),
                clock.instant()).toCompletableFuture().join();
            return Uni.createFrom().item(org.pipelineframework.orchestrator.InFlightExecutionObservation.empty());
        });

        QueueAsyncMaintenanceHoldFlow flow = new QueueAsyncMaintenanceHoldFlow(
            config,
            Optional.of(resilienceConfig),
            Optional.of(circuitStore),
            Optional.of(new ScopeRoutingCircuitBreaker(new InMemoryCircuitBreaker(clock), sharedBreaker)),
            Optional.of(new PipelineInvocationRuntime()),
            releasingStore,
            clock);

        MaintenanceHoldObservation observation = flow.observeMaintenanceHold(
            new MaintenanceHoldQuery(Optional.empty(), Optional.of("tenant-a"), Optional.of("orders")))
            .await().indefinitely();
        assertEquals(SharedCircuitStatus.CLOSED, observation.status());
        assertFalse(observation.drained(),
            "Concurrent release during in-flight query must never produce status=HELD, drained=true");
    }

    @Test
    void sweepReachesEligibleExecutionsBehindMoreThanThreeHeldCircuitBatches() {
        when(config.sweepLimit()).thenReturn(5);
        long baseNow = System.currentTimeMillis();

        // 4 distinct held circuits (exceeding the old 3-round ceiling), each with 5 strictly older due WAIT_RETRY records.
        for (int c = 0; c < 4; c++) {
            String tenant = "held-tenant-" + c;
            controlPlane.placeMaintenanceHold(new MaintenanceHoldCommand(
                Optional.empty(), Optional.of(tenant), Optional.of("orders"),
                "hold-" + c, "ops", "cutover", Duration.ofSeconds(60))).await().indefinitely();
            for (int i = 0; i < 5; i++) {
                RunAsyncAcceptedDto accepted = coordinator.executePipelineAsync(
                    "held-" + c + "-" + i, tenant, "k-" + c + "-" + i, false, "orders", "v1", "1.0.0")
                    .await().indefinitely();
                long heldDue = baseNow - 50_000L + (c * 1_000L) + i;
                stateStore.deferCircuit(
                    tenant, accepted.executionId(), 0L, heldDue, "hold-" + c + "-" + i,
                    "execution:" + tenant + ":orders", "circuit_maintenance_hold", "held", 0L, 1, heldDue - 1_000L)
                    .await().indefinitely();
            }
        }

        // Followed by 2 eligible unheld executions with strictly newer due times.
        List<String> eligibleIds = new ArrayList<>();
        for (int i = 0; i < 2; i++) {
            RunAsyncAcceptedDto ok = coordinator.executePipelineAsync(
                "eligible-" + i, "healthy-tenant", "elig-" + i, false, "billing", "v1", "1.0.0")
                .await().indefinitely();
            stateStore.scheduleRetry(
                "healthy-tenant", ok.executionId(), 0L, 1, baseNow - 1_000L + i, "elig-" + i,
                "transient", "retry", baseNow - 2_000L).await().indefinitely();
            eligibleIds.add(ok.executionId());
        }

        // Prove all 20 held records precede the 2 eligible records in due-time order.
        List<ExecutionRecord<Object, Object>> firstTwenty = stateStore.findDueExecutions(baseNow, 20).await().indefinitely();
        assertEquals(20, firstTwenty.size());
        assertTrue(firstTwenty.stream().noneMatch(r -> "healthy-tenant".equals(r.tenantId())),
            "All 4 held-circuit batches must precede eligible executions in due-time order");

        dispatcher.enqueuedNow.clear();
        CoordinatorSweepResult sweep = coordinator.sweepOnce(baseNow).await().indefinitely();
        assertEquals(2, sweep.dispatchedExecutionCount());
        assertTrue(dispatcher.enqueuedNow.stream().map(ExecutionWorkItem::executionId).toList().containsAll(eligibleIds));
    }

    @Test
    void maintenanceHoldDoesNotStartOrdinaryCircuitDeferralLifetimeAnchor() throws Exception {
        when(config.maxCircuitDeferral()).thenReturn(Optional.of(Duration.ofSeconds(10)));
        PipelineTransitionWorker worker = command ->
            Uni.createFrom().item(TransitionResultEnvelope.completedInProcess(List.of("ok")));

        // Place short maintenance hold and park fresh execution -> firstCircuitDeferredAtEpochMs must remain 0.
        controlPlane.placeMaintenanceHold(new MaintenanceHoldCommand(
            Optional.empty(), Optional.of("tenant-a"), Optional.of("orders"),
            "hold-no-anchor", "ops", "cutover", Duration.ofSeconds(5))).await().indefinitely();
        RunAsyncAcceptedDto accepted = coordinator.executePipelineAsync(
            "payload", "tenant-a", "no-anchor-key", false, "orders", "v1", "1.0.0").await().indefinitely();
        coordinator.processExecutionWorkItem(new ExecutionWorkItem("tenant-a", accepted.executionId()), worker)
            .await().indefinitely();
        ExecutionRecord<Object, Object> parked = stateStore.getExecution("tenant-a", accepted.executionId())
            .await().indefinitely().orElseThrow();
        assertEquals(ExecutionStatus.WAIT_RETRY, parked.status());
        assertEquals(0L, parked.firstCircuitDeferredAtEpochMs(),
            "Proactive maintenance hold must not set the ordinary reactive circuit deferral lifetime anchor");

        // Release hold and raise an ordinary reactive CircuitOpenException later -> must defer, not DLQ.
        controlPlane.releaseMaintenanceHold(new MaintenanceHoldReleaseCommand(
            Optional.empty(), Optional.of("tenant-a"), Optional.of("orders"), Optional.of("hold-no-anchor")))
            .await().indefinitely();
        long waitMs = parked.nextDueEpochMs() - System.currentTimeMillis() + 50L;
        if (waitMs > 0L) {
            Thread.sleep(waitMs);
        }
        PipelineTransitionWorker reactiveOpenWorker = command -> Uni.createFrom().failure(
            new org.pipelineframework.runtime.core.resilience.CircuitOpenException(
                new org.pipelineframework.runtime.core.resilience.CircuitOpen(
                    new org.pipelineframework.runtime.core.resilience.CircuitIdentity("orders-db"),
                    CircuitScope.SHARED_DEPENDENCY,
                    Instant.now().plusSeconds(2),
                    org.pipelineframework.runtime.core.resilience.CircuitOpenReason.REACTIVE_OPEN)));
        coordinator.processExecutionWorkItem(new ExecutionWorkItem("tenant-a", accepted.executionId()), reactiveOpenWorker)
            .await().indefinitely();

        ExecutionRecord<Object, Object> afterReactive = stateStore.getExecution("tenant-a", accepted.executionId())
            .await().indefinitely().orElseThrow();
        assertEquals(ExecutionStatus.WAIT_RETRY, afterReactive.status());
        assertEquals("circuit_open", afterReactive.errorCode());
        assertTrue(afterReactive.firstCircuitDeferredAtEpochMs() > 0L);
        verify(dlq, never()).publish(any());
    }

    @Test
    void drainObservationRejectsPreFenceCountCrossingFenceAndSameHoldIdRePlacement() {
        controlPlane.placeMaintenanceHold(new MaintenanceHoldCommand(
            Optional.empty(), Optional.of("tenant-a"), Optional.of("orders"),
            "hold-fence", "ops", "cutover", Duration.ofSeconds(60))).await().indefinitely();

        // 1. Count starts at T+900ms (before 1.5s fence), returns 0, then clock advances to T+1700ms before post-check.
        //    Because count started BEFORE fence, drained MUST be false!
        clock.advance(Duration.ofMillis(900));
        org.pipelineframework.orchestrator.ExecutionStateStore crossingStore =
            mock(org.pipelineframework.orchestrator.ExecutionStateStore.class);
        when(crossingStore.observeInFlightExecutions(any(), any(), any(Long.class))).thenAnswer(call -> {
            clock.advance(Duration.ofMillis(800)); // now T+1700ms > 1.5s fence
            return Uni.createFrom().item(org.pipelineframework.orchestrator.InFlightExecutionObservation.empty());
        });
        QueueAsyncMaintenanceHoldFlow crossingFlow = new QueueAsyncMaintenanceHoldFlow(
            config,
            Optional.of(resilienceConfig),
            Optional.of(circuitStore),
            Optional.of(new ScopeRoutingCircuitBreaker(new InMemoryCircuitBreaker(clock), sharedBreaker)),
            Optional.of(new PipelineInvocationRuntime()),
            crossingStore,
            clock);
        MaintenanceHoldObservation preFenceObs = crossingFlow.observeMaintenanceHold(
            new MaintenanceHoldQuery(Optional.empty(), Optional.of("tenant-a"), Optional.of("orders")))
            .await().indefinitely();
        assertFalse(preFenceObs.cacheFenceSatisfied(),
            "Count starting before cache fence must not satisfy fence even if post-check completes after fence");
        assertFalse(preFenceObs.drained());

        // 2. Release and re-place the SAME holdId during the in-flight query -> drained MUST be false!
        clock.advance(Duration.ofSeconds(2)); // well past original fence
        org.pipelineframework.orchestrator.ExecutionStateStore replacingStore =
            mock(org.pipelineframework.orchestrator.ExecutionStateStore.class);
        when(replacingStore.observeInFlightExecutions(any(), any(), any(Long.class))).thenAnswer(call -> {
            var target = org.pipelineframework.runtime.core.resilience.CircuitIdentity.forExecutionScope("tenant-a", "orders");
            circuitStore.releaseMaintenanceHold(target, Optional.of("hold-fence"), clock.instant()).toCompletableFuture().join();
            circuitStore.placeMaintenanceHold(
                target,
                new org.pipelineframework.runtime.core.resilience.SharedCircuitHoldRequest(
                    "hold-fence", "ops", "replaced", Duration.ofSeconds(60)),
                clock.instant()).toCompletableFuture().join();
            return Uni.createFrom().item(org.pipelineframework.orchestrator.InFlightExecutionObservation.empty());
        });
        QueueAsyncMaintenanceHoldFlow replacingFlow = new QueueAsyncMaintenanceHoldFlow(
            config,
            Optional.of(resilienceConfig),
            Optional.of(circuitStore),
            Optional.of(new ScopeRoutingCircuitBreaker(new InMemoryCircuitBreaker(clock), sharedBreaker)),
            Optional.of(new PipelineInvocationRuntime()),
            replacingStore,
            clock);
        MaintenanceHoldObservation replacedObs = replacingFlow.observeMaintenanceHold(
            new MaintenanceHoldQuery(Optional.empty(), Optional.of("tenant-a"), Optional.of("orders")))
            .await().indefinitely();
        assertEquals(SharedCircuitStatus.HELD, replacedObs.status());
        assertFalse(replacedObs.drained(), "Releasing and re-placing the same holdId during count must never report drained=true");
    }

    @Test
    void expiredLeaseRunningExecutionPreservesPriorTransitionChargeDuringHold() throws Exception {
        PipelineTransitionWorker worker = command ->
            Uni.createFrom().item(TransitionResultEnvelope.completedInProcess(List.of("ok")));

        RunAsyncAcceptedDto accepted = coordinator.executePipelineAsync(
            "crashed", "tenant-a", "expired-running-key", false, "orders", "v1", "1.0.0").await().indefinitely();
        // Simulate a worker that claimed (executedTransitions=1) and crashed so its lease expired.
        long claimNow = System.currentTimeMillis() + 1L;
        assertTrue(stateStore.claimLease("tenant-a", accepted.executionId(), "dead-worker", claimNow, 1L)
            .await().indefinitely().isPresent());
        Thread.sleep(10L);
        assertEquals(1, stateStore.getExecution("tenant-a", accepted.executionId())
            .await().indefinitely().orElseThrow().executedTransitions());

        controlPlane.placeMaintenanceHold(new MaintenanceHoldCommand(
            Optional.empty(), Optional.of("tenant-a"), Optional.of("orders"),
            "hold-exp-run", "ops", "cutover", Duration.ofSeconds(60))).await().indefinitely();

        coordinator.processExecutionWorkItem(new ExecutionWorkItem("tenant-a", accepted.executionId()), worker)
            .await().indefinitely();

        ExecutionRecord<Object, Object> parked = stateStore.getExecution("tenant-a", accepted.executionId())
            .await().indefinitely().orElseThrow();
        assertEquals(ExecutionStatus.WAIT_RETRY, parked.status());
        assertEquals(1, parked.executedTransitions(),
            "Parking an expired-lease RUNNING execution must preserve the crashed worker's prior transition charge");
    }

    @Test
    void unconfiguredMaxCircuitDeferralDoesNotDlqHealthyWorkOnTransientStoreOutage() {
        when(config.maxCircuitDeferral()).thenReturn(Optional.empty());
        org.pipelineframework.runtime.core.resilience.SharedCircuitStateStore failingStore =
            mock(org.pipelineframework.runtime.core.resilience.SharedCircuitStateStore.class);
        lenient().when(failingStore.readState(any(), any()))
            .thenReturn(java.util.concurrent.CompletableFuture.failedFuture(new IllegalStateException("dynamo throttled")));
        SharedCircuitBreaker failingBreaker = new SharedCircuitBreaker(
            failingStore, clock, Duration.ofSeconds(1), Duration.ofSeconds(1), Duration.ofSeconds(2),
            CircuitBreakerListener.NOOP);
        coordinator.maintenanceHoldFlow = new QueueAsyncMaintenanceHoldFlow(
            config,
            Optional.of(resilienceConfig),
            Optional.of(failingStore),
            Optional.of(new ScopeRoutingCircuitBreaker(new InMemoryCircuitBreaker(clock), failingBreaker)),
            Optional.of(new PipelineInvocationRuntime()),
            stateStore,
            clock);
        coordinator.initializeQueueMode();

        AtomicInteger workerCalls = new AtomicInteger();
        PipelineTransitionWorker worker = command -> {
            workerCalls.incrementAndGet();
            return Uni.createFrom().item(TransitionResultEnvelope.completedInProcess(List.of("ok")));
        };
        RunAsyncAcceptedDto accepted = coordinator.executePipelineAsync(
            "payload", "tenant-a", "outage-key", false, "orders", "v1", "1.0.0").await().indefinitely();
        dispatcher.delayedEnqueues.clear();

        coordinator.processExecutionWorkItem(new ExecutionWorkItem("tenant-a", accepted.executionId()), worker)
            .await().indefinitely();

        assertEquals(0, workerCalls.get());
        ExecutionRecord<Object, Object> record = stateStore.getExecution("tenant-a", accepted.executionId())
            .await().indefinitely().orElseThrow();
        assertEquals(ExecutionStatus.QUEUED, record.status(), "Transient store outage without maxCircuitDeferral must defer via queue, never DLQ");
        assertEquals(0, record.attempt());
        assertEquals(1, dispatcher.delayedEnqueues.size());
        verify(dlq, never()).publish(any());
    }

    private static ExecutionResultShapeResolver mockShapeResolver() {
        ExecutionResultShapeResolver resolver = mock(ExecutionResultShapeResolver.class);
        lenient().when(resolver.resolve()).thenReturn(ExecutionResultShape.SINGLE);
        return resolver;
    }

    private static PipelineReleaseRegistry mockReleaseRegistry() {
        PipelineReleaseRegistry registry = mock(PipelineReleaseRegistry.class);
        lenient().when(registry.get(any(), any(), any())).thenAnswer(invocation -> {
            String tenant = invocation.getArgument(0);
            String pipeline = invocation.getArgument(1);
            String release = invocation.getArgument(2);
            PipelineContractDescriptor contract = mock(PipelineContractDescriptor.class);
            lenient().when(contract.pipelineId()).thenReturn(pipeline);
            lenient().when(contract.contractVersion()).thenReturn("v1");
            lenient().when(contract.steps()).thenReturn(List.of());
            PipelineReleaseRecord record = mock(PipelineReleaseRecord.class);
            lenient().when(record.tenantId()).thenReturn(tenant);
            lenient().when(record.pipelineId()).thenReturn(pipeline);
            lenient().when(record.contractVersion()).thenReturn("v1");
            lenient().when(record.releaseVersion()).thenReturn(release);
            lenient().when(record.contract()).thenReturn(contract);
            return Uni.createFrom().item(Optional.of(record));
        });
        return registry;
    }

    private static PipelineOrchestratorConfig mockConfig(Optional<Duration> maxCircuitDeferral, int maxInFlight) {
        PipelineOrchestratorConfig cfg = mock(PipelineOrchestratorConfig.class);
        PipelineOrchestratorConfig.WorkerConfig worker = mock(PipelineOrchestratorConfig.WorkerConfig.class);
        PipelineOrchestratorConfig.ControlPlaneConfig controlPlane = mock(PipelineOrchestratorConfig.ControlPlaneConfig.class);
        PipelineOrchestratorConfig.TenancyConfig tenancy = mock(PipelineOrchestratorConfig.TenancyConfig.class);
        PipelineOrchestratorConfig.QuotaConfig quotas = mock(PipelineOrchestratorConfig.QuotaConfig.class);

        lenient().when(cfg.mode()).thenReturn(OrchestratorMode.QUEUE_ASYNC);
        lenient().when(cfg.defaultTenant()).thenReturn("default");
        lenient().when(cfg.pipelineId()).thenReturn("orders");
        lenient().when(cfg.releaseVersion()).thenReturn("1.0.0");
        lenient().when(cfg.executionTtlDays()).thenReturn(7);
        lenient().when(cfg.leaseMs()).thenReturn(30_000L);
        lenient().when(cfg.maxRetries()).thenReturn(3);
        lenient().when(cfg.retryDelay()).thenReturn(Duration.ofSeconds(30));
        lenient().when(cfg.retryMultiplier()).thenReturn(2.0d);
        lenient().when(cfg.sweepLimit()).thenReturn(100);
        lenient().when(cfg.strictStartup()).thenReturn(false);
        lenient().when(cfg.idempotencyPolicy()).thenReturn(OrchestratorIdempotencyPolicy.CLIENT_KEY_REQUIRED);
        lenient().when(cfg.maxCircuitDeferral()).thenReturn(maxCircuitDeferral);
        lenient().when(cfg.stateProvider()).thenReturn("");
        lenient().when(cfg.dispatcherProvider()).thenReturn("");
        lenient().when(cfg.dlqProvider()).thenReturn("");
        lenient().when(cfg.worker()).thenReturn(worker);
        lenient().when(cfg.controlPlane()).thenReturn(controlPlane);
        lenient().when(cfg.tenancy()).thenReturn(tenancy);
        lenient().when(cfg.quotas()).thenReturn(quotas);

        lenient().when(worker.maxInFlight()).thenReturn(maxInFlight);
        lenient().when(worker.executionMode()).thenReturn(TransitionWorkerExecutionMode.SAME_THREAD);
        lenient().when(worker.saturatedDelay()).thenReturn(Duration.ofMillis(200));
        lenient().when(worker.targetingMode()).thenReturn("legacy");
        lenient().when(controlPlane.enabled()).thenReturn(false);
        lenient().when(controlPlane.requireRemoteWorker()).thenReturn(false);
        lenient().when(tenancy.requireExplicitTenant()).thenReturn(false);
        lenient().when(tenancy.allowedTenants()).thenReturn(List.of());
        lenient().when(quotas.maxInFlightTransitionsPerTenant()).thenReturn(0);
        return cfg;
    }

    private static PipelineResilienceConfig resilienceConfig(
        Duration staleness,
        Duration maintenanceRetryDelay,
        Duration maxHoldTtl,
        Duration clockSkewMargin
    ) {
        PipelineResilienceConfig.SharedConfig shared = new PipelineResilienceConfig.SharedConfig() {
            @Override public Optional<String> dynamoTable() { return Optional.empty(); }
            @Override public Duration maxStateStaleness() { return staleness; }
            @Override public Duration backendRetryDelay() { return Duration.ofSeconds(1); }
            @Override public Duration maintenanceRetryDelay() { return maintenanceRetryDelay; }
            @Override public Duration maxMaintenanceHoldTtl() { return maxHoldTtl; }
            @Override public Duration drainClockSkewMargin() { return clockSkewMargin; }
            @Override public Optional<String> region() { return Optional.empty(); }
            @Override public Optional<String> endpointOverride() { return Optional.empty(); }
        };
        return new PipelineResilienceConfig() {
            @Override public CircuitScope defaultCircuitScope() { return CircuitScope.SHARED_DEPENDENCY; }
            @Override public SharedConfig shared() { return shared; }
        };
    }

    private static final class RecordingWorkDispatcher implements WorkDispatcher {
        private final List<ExecutionWorkItem> enqueuedNow = new CopyOnWriteArrayList<>();
        private final List<Duration> delayedEnqueues = new CopyOnWriteArrayList<>();

        @Override public String providerName() { return "recording"; }
        @Override public Optional<String> startupValidationError() { return Optional.empty(); }

        @Override
        public Uni<Void> enqueueNow(ExecutionWorkItem item) {
            enqueuedNow.add(item);
            return Uni.createFrom().voidItem();
        }

        @Override
        public Uni<Void> enqueueDelayed(ExecutionWorkItem item, Duration delay) {
            delayedEnqueues.add(delay);
            return Uni.createFrom().voidItem();
        }
    }

    private static final class MutableClock extends Clock {
        private Instant instant;

        private MutableClock(Instant instant) {
            this.instant = instant;
        }

        @Override public ZoneId getZone() { return ZoneId.of("UTC"); }
        @Override public Clock withZone(ZoneId zone) { return this; }
        @Override public Instant instant() { return instant; }
        private void advance(Duration duration) { instant = instant.plus(duration); }
    }
}
