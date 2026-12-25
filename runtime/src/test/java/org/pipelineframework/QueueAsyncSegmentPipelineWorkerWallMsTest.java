package org.pipelineframework;

import java.time.Clock;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

import io.smallrye.config.SmallRyeConfigBuilder;
import io.smallrye.mutiny.Uni;
import org.junit.jupiter.api.Test;
import org.pipelineframework.awaitable.AwaitCoordinator;
import org.pipelineframework.invocation.PipelineInvocationRuntime;
import org.pipelineframework.orchestrator.ControlPlaneAdmissionDecision;
import org.pipelineframework.orchestrator.ControlPlaneAdmissionPolicy;
import org.pipelineframework.orchestrator.ControlPlaneAdmissionRequest;
import org.pipelineframework.orchestrator.ControlPlaneTransitionAdmission;
import org.pipelineframework.orchestrator.ControlPlaneTransitionPermit;
import org.pipelineframework.orchestrator.CoordinatorStepUsageRecorder;
import org.pipelineframework.orchestrator.ExecutionCreateCommand;
import org.pipelineframework.orchestrator.ExecutionResultShape;
import org.pipelineframework.orchestrator.ExecutionWorkItem;
import org.pipelineframework.orchestrator.InMemoryExecutionStateStore;
import org.pipelineframework.orchestrator.InMemoryTenantUsageStore;
import org.pipelineframework.orchestrator.JsonTransitionPayloadCodec;
import org.pipelineframework.orchestrator.PipelineOrchestratorConfig;
import org.pipelineframework.orchestrator.RegisteredRestWorkerTargets;
import org.pipelineframework.orchestrator.StepUsageRecord;
import org.pipelineframework.orchestrator.StepUsageSink;
import org.pipelineframework.orchestrator.StepUsageStatus;
import org.pipelineframework.orchestrator.TenantBudgetPolicy;
import org.pipelineframework.orchestrator.TenantBudgetPolicyProvider;
import org.pipelineframework.orchestrator.TransitionCommandEnvelope;
import org.pipelineframework.orchestrator.TransitionResultEnvelope;
import org.pipelineframework.orchestrator.TransitionWorkerExecutor;
import org.pipelineframework.orchestrator.WorkDispatcher;
import org.pipelineframework.orchestrator.controlplane.InMemoryControlPlaneJournal;
import org.pipelineframework.orchestrator.controlplane.SegmentBoundaryLedger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * Proves {@code workerWallMs} in {@link QueueAsyncSegmentPipeline} measures actual worker
 * transition invocation wall time rather than coordinator target discovery/probing overhead.
 */
class QueueAsyncSegmentPipelineWorkerWallMsTest {

    @Test
    void workerWallMsExcludesCoordinatorTargetDiscoveryAndProbingLatency() {
        var recorded = new ArrayList<StepUsageRecord>();
        var executions = new InMemoryExecutionStateStore();
        var config = new SmallRyeConfigBuilder().withMapping(PipelineOrchestratorConfig.class).withValidateUnknown(false)
            .withDefaultValue("pipeline.orchestrator.mode", "QUEUE_ASYNC")
            .withDefaultValue("pipeline.orchestrator.strict-startup", "false")
            .build().getConfigMapping(PipelineOrchestratorConfig.class);

        TenantBudgetPolicyProvider policyProvider = (tenantId, scopeId) ->
            Uni.createFrom().item(TenantBudgetPolicy.unbounded(tenantId));
        StepUsageSink sink = record -> {
            recorded.add(record);
            return Uni.createFrom().voidItem();
        };
        var usageRecorder = new CoordinatorStepUsageRecorder(
            config, policyProvider, new InMemoryTenantUsageStore(), sink, Clock.systemUTC());
        var codec = new JsonTransitionPayloadCodec();
        var ledger = new SegmentBoundaryLedger(new InMemoryControlPlaneJournal());
        var dispatcher = noopDispatcher();
        SegmentCommitEffects commitEffects = mock(SegmentCommitEffects.class);
        when(commitEffects.commit(any(), any())).thenReturn(Uni.createFrom().voidItem());

        var pipeline = new QueueAsyncSegmentPipeline(
            config, executions, dispatcher, new AwaitCoordinator(),
            new TransitionWorkerExecutor(config, new PipelineInvocationRuntime()),
            allowAllPolicy(), () -> codec, () -> ledger,
            () -> Duration.ofSeconds(1), rec -> OptionalInt.empty(), commitEffects,
            "worker-1", usageRecorder);

        var created = executions.createOrGetExecution(new ExecutionCreateCommand(
            "tenant-1", "key-wall-1", "pipe", "v1", "1.0.0", "\"in\"", ExecutionResultShape.SINGLE,
            Optional.of("java.lang.String"), 0, Optional.empty(), System.currentTimeMillis(),
            System.currentTimeMillis() / 1000 + 3600, Optional.empty())).await().indefinitely().record();

        // Simulate 200ms of coordinator target discovery/probing BEFORE worker dispatch,
        // and only ~15ms of actual worker execution.
        RegisteredRestWorkerTargets slowDiscoveryWorker = new RegisteredRestWorkerTargets() {
            @Override
            public Uni<TransitionResultEnvelope> executeTransition(
                TransitionCommandEnvelope command,
                Runnable onWorkerDispatchStart) {
                return Uni.createFrom().item(() -> {
                    sleepQuietly(200);
                    if (onWorkerDispatchStart != null) {
                        onWorkerDispatchStart.run();
                    }
                    sleepQuietly(15);
                    return TransitionResultEnvelope.completed(codec, List.of("done"));
                });
            }
        };

        pipeline.process(new ExecutionWorkItem("tenant-1", created.executionId()),
            slowDiscoveryWorker, null).await().indefinitely();

        assertEquals(1, recorded.size());
        StepUsageRecord usage = recorded.getFirst();
        assertEquals(StepUsageStatus.COMPLETED, usage.status());
        assertTrue(usage.workerWallMs() >= 10L && usage.workerWallMs() < 150L,
            "Expected workerWallMs to reflect ~15ms worker execution and exclude 200ms discovery stall, got "
                + usage.workerWallMs() + "ms");
    }

    @Test
    void workerWallMsIsZeroWhenTargetDiscoveryFailsBeforeWorkerDispatch() {
        var recorded = new ArrayList<StepUsageRecord>();
        var executions = new InMemoryExecutionStateStore();
        var config = new SmallRyeConfigBuilder().withMapping(PipelineOrchestratorConfig.class).withValidateUnknown(false)
            .withDefaultValue("pipeline.orchestrator.mode", "QUEUE_ASYNC")
            .withDefaultValue("pipeline.orchestrator.strict-startup", "false")
            .withDefaultValue("pipeline.orchestrator.max-retries", "0")
            .build().getConfigMapping(PipelineOrchestratorConfig.class);

        TenantBudgetPolicyProvider policyProvider = (tenantId, scopeId) ->
            Uni.createFrom().item(TenantBudgetPolicy.unbounded(tenantId));
        StepUsageSink sink = record -> {
            recorded.add(record);
            return Uni.createFrom().voidItem();
        };
        var usageRecorder = new CoordinatorStepUsageRecorder(
            config, policyProvider, new InMemoryTenantUsageStore(), sink, Clock.systemUTC());
        var codec = new JsonTransitionPayloadCodec();
        var ledger = new SegmentBoundaryLedger(new InMemoryControlPlaneJournal());
        var dispatcher = noopDispatcher();
        SegmentCommitEffects commitEffects = mock(SegmentCommitEffects.class);
        when(commitEffects.fail(any(), any())).thenReturn(Uni.createFrom().voidItem());

        var pipeline = new QueueAsyncSegmentPipeline(
            config, executions, dispatcher, new AwaitCoordinator(),
            new TransitionWorkerExecutor(config, new PipelineInvocationRuntime()),
            allowAllPolicy(), () -> codec, () -> ledger,
            () -> Duration.ofSeconds(1), rec -> OptionalInt.empty(), commitEffects,
            "worker-1", usageRecorder);

        var created = executions.createOrGetExecution(new ExecutionCreateCommand(
            "tenant-1", "key-wall-fail", "pipe", "v1", "1.0.0", "\"in\"", ExecutionResultShape.SINGLE,
            Optional.of("java.lang.String"), 0, Optional.empty(), System.currentTimeMillis(),
            System.currentTimeMillis() / 1000 + 3600, Optional.empty())).await().indefinitely().record();

        RegisteredRestWorkerTargets failingDiscoveryWorker = new RegisteredRestWorkerTargets() {
            @Override
            public Uni<TransitionResultEnvelope> executeTransition(
                TransitionCommandEnvelope command,
                Runnable onWorkerDispatchStart) {
                return Uni.createFrom().deferred(() -> {
                    sleepQuietly(120);
                    return Uni.createFrom().failure(new IllegalStateException("No verified registered REST worker available"));
                });
            }
        };

        pipeline.process(new ExecutionWorkItem("tenant-1", created.executionId()),
            failingDiscoveryWorker, null).await().indefinitely();

        assertEquals(1, recorded.size());
        assertEquals(0L, recorded.getFirst().workerWallMs(),
            "Pre-dispatch discovery failure must record 0ms workerWallMs");
    }

    @Test
    void workerWallMsHandlesNegativeAndZeroMonotonicNanoTimeTimestamps() {
        var recorded = new ArrayList<StepUsageRecord>();
        var executions = new InMemoryExecutionStateStore();
        var config = new SmallRyeConfigBuilder().withMapping(PipelineOrchestratorConfig.class).withValidateUnknown(false)
            .withDefaultValue("pipeline.orchestrator.mode", "QUEUE_ASYNC")
            .withDefaultValue("pipeline.orchestrator.strict-startup", "false")
            .build().getConfigMapping(PipelineOrchestratorConfig.class);

        TenantBudgetPolicyProvider policyProvider = (tenantId, scopeId) ->
            Uni.createFrom().item(TenantBudgetPolicy.unbounded(tenantId));
        StepUsageSink sink = record -> {
            recorded.add(record);
            return Uni.createFrom().voidItem();
        };
        var usageRecorder = new CoordinatorStepUsageRecorder(
            config, policyProvider, new InMemoryTenantUsageStore(), sink, Clock.systemUTC());
        var codec = new JsonTransitionPayloadCodec();
        var ledger = new SegmentBoundaryLedger(new InMemoryControlPlaneJournal());
        var dispatcher = noopDispatcher();
        SegmentCommitEffects commitEffects = mock(SegmentCommitEffects.class);
        when(commitEffects.commit(any(), any())).thenReturn(Uni.createFrom().voidItem());

        // Start at -20_000_000L ns, end at +5_000_000L ns -> exactly 25 ms across zero.
        long[] ticks = {-20_000_000L, 5_000_000L};
        AtomicInteger tickIndex = new AtomicInteger(0);
        var pipeline = new QueueAsyncSegmentPipeline(
            config, executions, dispatcher, new AwaitCoordinator(),
            new TransitionWorkerExecutor(config, new PipelineInvocationRuntime()),
            allowAllPolicy(), () -> codec, () -> ledger,
            () -> Duration.ofSeconds(1), rec -> OptionalInt.empty(), commitEffects,
            "worker-1", usageRecorder);
        pipeline.nanoClock = () -> ticks[Math.min(tickIndex.getAndIncrement(), ticks.length - 1)];

        var created = executions.createOrGetExecution(new ExecutionCreateCommand(
            "tenant-1", "key-wall-neg", "pipe", "v1", "1.0.0", "\"in\"", ExecutionResultShape.SINGLE,
            Optional.of("java.lang.String"), 0, Optional.empty(), System.currentTimeMillis(),
            System.currentTimeMillis() / 1000 + 3600, Optional.empty())).await().indefinitely().record();

        RegisteredRestWorkerTargets worker = new RegisteredRestWorkerTargets() {
            @Override
            public Uni<TransitionResultEnvelope> executeTransition(
                TransitionCommandEnvelope command,
                Runnable onWorkerDispatchStart) {
                return Uni.createFrom().item(() -> {
                    if (onWorkerDispatchStart != null) {
                        onWorkerDispatchStart.run();
                    }
                    return TransitionResultEnvelope.completed(codec, List.of("done"));
                });
            }
        };

        pipeline.process(new ExecutionWorkItem("tenant-1", created.executionId()),
            worker, null).await().indefinitely();

        assertEquals(1, recorded.size());
        assertEquals(25L, recorded.getFirst().workerWallMs(),
            "Negative monotonic nanoTime start (-20ms -> +5ms) must record 25ms, not 0ms");

        // Direct guard checks for all negative / zero / unset combinations.
        AtomicLong fallbackClock = new AtomicLong(-5_000_000L);
        assertEquals(25L, SegmentPerimeterGuard.measuredWorkerWallMs(-20_000_000L, 5_000_000L, fallbackClock::get));
        assertEquals(25L, SegmentPerimeterGuard.measuredWorkerWallMs(-30_000_000L, -5_000_000L, fallbackClock::get));
        assertEquals(10L, SegmentPerimeterGuard.measuredWorkerWallMs(0L, 10_000_000L, fallbackClock::get));
        assertEquals(25L, SegmentPerimeterGuard.measuredWorkerWallMs(-30_000_000L, null, fallbackClock::get));
        assertEquals(0L, SegmentPerimeterGuard.measuredWorkerWallMs(null, 5_000_000L, fallbackClock::get));
    }

    private static WorkDispatcher noopDispatcher() {
        return new WorkDispatcher() {
            @Override public String providerName() { return "noop"; }
            @Override public Optional<String> startupValidationError() { return Optional.empty(); }
            @Override public Uni<Void> enqueueNow(ExecutionWorkItem item) { return Uni.createFrom().voidItem(); }
            @Override public Uni<Void> enqueueDelayed(ExecutionWorkItem item, Duration delay) { return Uni.createFrom().voidItem(); }
        };
    }

    private static ControlPlaneAdmissionPolicy allowAllPolicy() {
        return new ControlPlaneAdmissionPolicy() {
            @Override public ControlPlaneAdmissionDecision admit(ControlPlaneAdmissionRequest request) {
                return ControlPlaneAdmissionDecision.allow();
            }
            @Override public ControlPlaneTransitionAdmission admitTransition(ControlPlaneAdmissionRequest request) {
                return ControlPlaneTransitionAdmission.admitted(ControlPlaneTransitionPermit.noop());
            }
        };
    }

    private static void sleepQuietly(long millis) {
        try {
            Thread.sleep(millis);
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
        }
    }
}
