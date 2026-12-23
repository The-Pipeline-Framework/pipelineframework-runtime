package org.pipelineframework;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.time.Duration;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicReference;

import io.smallrye.config.SmallRyeConfig;
import io.smallrye.config.SmallRyeConfigBuilder;
import io.smallrye.mutiny.Uni;
import org.junit.jupiter.api.Test;
import org.pipelineframework.awaitable.AwaitExecutionContext;
import org.pipelineframework.awaitable.AwaitExecutionContextHolder;
import org.pipelineframework.awaitable.AwaitTransitionScope;
import org.pipelineframework.awaitable.RemoteAwaitWorkerLifecycle;
import org.pipelineframework.config.PipelineStepConfig;
import org.pipelineframework.config.StepConfig;
import org.pipelineframework.orchestrator.ExecutionResultShape;
import org.pipelineframework.orchestrator.JsonTransitionPayloadCodec;
import org.pipelineframework.orchestrator.PipelineControlPlane;
import org.pipelineframework.orchestrator.PipelineOrchestratorConfig;
import org.pipelineframework.orchestrator.PipelineReleaseIdentityResolver;
import org.pipelineframework.orchestrator.TransitionCommandEnvelope;
import org.pipelineframework.orchestrator.TransitionResultEnvelope;
import org.pipelineframework.orchestrator.TransitionWorkerOutcome;
import org.pipelineframework.orchestrator.WorkerAuthorityConfig;
import org.pipelineframework.step.ConfigFactory;
import org.pipelineframework.step.StepOneToOne;

/**
 * Verifies that {@link PipelineExecutionService} populates {@link AwaitTransitionScope} from
 * generalized {@code pipeline.orchestrator.worker.authority.*} as well as legacy
 * {@code pipeline.orchestrator.worker.await-authority.*}, does not force canonical decoding on
 * non-canonical multi-step continuations for general-authority-only workers, and fails closed on conflicts.
 */
class PipelineExecutionServiceWorkerAuthorityTest {

    @Test
    void generalizedWorkerAuthorityPopulatesAwaitTransitionScopeAndAllowsNonCanonicalMultiStepContinuations() {
        SmallRyeConfig raw = new SmallRyeConfigBuilder()
            .withMapping(PipelineOrchestratorConfig.class)
            .withMapping(WorkerAuthorityConfig.class)
            .withValidateUnknown(false)
            .withDefaultValue("pipeline.orchestrator.mode", "SYNC")
            .withDefaultValue("pipeline.orchestrator.worker.authority.base-url", "https://coord.lambda-url.us-east-2.on.aws")
            .withDefaultValue("pipeline.orchestrator.worker.authority.worker-id", "wrk-1")
            .withDefaultValue("pipeline.orchestrator.worker.authority.entry-id", "entry-1")
            .build();
        var config = raw.getConfigMapping(PipelineOrchestratorConfig.class);
        var workerAuthorityConfig = raw.getConfigMapping(WorkerAuthorityConfig.class);

        var observedScope = new AtomicReference<Optional<AwaitTransitionScope>>(Optional.empty());
        StepOneToOne<String, String> step0 = new StepOneToOne<>() {
            private StepConfig stepConfig = new StepConfig();
            @Override public void initialiseWithConfig(StepConfig cfg) { this.stepConfig = cfg; }
            @Override public StepConfig effectiveConfig() { return stepConfig; }
            @Override public Uni<String> applyOneToOne(String input) { return Uni.createFrom().item(input); }
        };
        StepOneToOne<String, String> step1 = new StepOneToOne<>() {
            private StepConfig stepConfig = new StepConfig();
            @Override public void initialiseWithConfig(StepConfig cfg) { this.stepConfig = cfg; }
            @Override public StepConfig effectiveConfig() { return stepConfig; }
            @Override public Uni<String> applyOneToOne(String input) {
                AwaitExecutionContext ctx = AwaitExecutionContextHolder.get();
                observedScope.set(ctx == null ? Optional.empty() : ctx.transitionScope());
                return Uni.createFrom().item("ok:" + input);
            }
        };

        var runner = mock(PipelineRunner.class);
        when(runner.runFromStepUntilWithContext(any(), any(), anyInt(), anyInt())).thenAnswer(inv -> {
            int start = inv.getArgument(2);
            @SuppressWarnings("unchecked")
            StepOneToOne<String, String> step = (StepOneToOne<String, String>) ((List<?>) inv.getArgument(1)).get(start);
            return new PipelineRunner.ExecutionResult(step.applyOneToOne(java.util.Objects.toString(inv.getArgument(0))), null);
        });

        var stepConfig = mock(PipelineStepConfig.class);
        var healthConfig = mock(PipelineStepConfig.HealthConfig.class);
        when(stepConfig.health()).thenReturn(healthConfig);
        when(healthConfig.startupTimeout()).thenReturn(Duration.ofMinutes(1));

        List<Object> pipelineSteps = List.of(step0, step1);
        var resolver = mock(PipelineStepResolver.class);
        when(resolver.loadPipelineSteps()).thenReturn(pipelineSteps);
        var orderer = mock(PipelineStepOrderer.class);
        when(orderer.orderSteps(pipelineSteps)).thenReturn(pipelineSteps);

        var identity = mock(PipelineReleaseIdentityResolver.class);
        when(identity.pipelineId(config)).thenReturn("pipe-a");
        when(identity.contractVersion()).thenReturn("contract-1");
        when(identity.releaseVersion(config)).thenReturn("release-1");
        when(identity.compiledContract()).thenReturn(Optional.empty());

        var remoteAwait = mock(RemoteAwaitWorkerLifecycle.class);
        when(remoteAwait.enabled()).thenReturn(true);

        var service = new PipelineExecutionService();
        service.controlPlane = mock(PipelineControlPlane.class);
        service.healthCheckService = mock(HealthCheckService.class);
        when(service.healthCheckService.checkHealthOfDependentServices(any())).thenReturn(true);
        service.pipelineRunner = runner;
        service.pipelineStepConfig = stepConfig;
        service.pipelineStepResolver = resolver;
        service.stepOrderer = orderer;
        service.configFactory = mock(ConfigFactory.class);
        when(service.configFactory.buildConfig(any(), any())).thenReturn(new StepConfig());
        service.releaseIdentityResolver = identity;
        service.orchestratorConfig = config;
        service.workerAuthorityConfig = workerAuthorityConfig;
        service.remoteAwaitLifecycle = remoteAwait;
        var codec = new JsonTransitionPayloadCodec();
        service.transitionPayloadCodec = codec;
        service.executionHooks = new ExecutionHooks();
        service.executionInputPolicy = new ExecutionInputPolicy();
        service.runStartupHealthChecks();

        // Non-zero cursor (stepIndex=1) with plain JSON payload must succeed without demanding a canonical continuation envelope.
        var encodedInput = codec.encode("payload");
        var envelope = new TransitionCommandEnvelope(
            "tenant-a", "exec-1", "pipe-a", "contract-1", "release-1",
            1, 2, 1, ExecutionResultShape.SINGLE, 3L, "exec-1:1:3", "trace-1",
            encodedInput.payloadTypeId(), encodedInput.payloadEncoding(), encodedInput.payload());

        TransitionResultEnvelope result = service.executeTransition(envelope).await().atMost(Duration.ofSeconds(5));
        assertEquals(TransitionWorkerOutcome.COMPLETED, result.outcome(),
            () -> "Unexpected failure: " + result.failure());

        AwaitTransitionScope expected = new AwaitTransitionScope(
            "tenant-a", "exec-1", "pipe-a", "contract-1", "release-1", 3L, "exec-1:1:3");
        assertEquals(Optional.of(expected), observedScope.get());
    }

    @Test
    void conflictingWorkerAuthorityAndAwaitAuthorityFailsClosed() {
        SmallRyeConfig conflicting = new SmallRyeConfigBuilder()
            .withMapping(PipelineOrchestratorConfig.class)
            .withMapping(WorkerAuthorityConfig.class)
            .withValidateUnknown(false)
            .withDefaultValue("pipeline.orchestrator.worker.authority.base-url", "https://coord-a.lambda-url.us-east-2.on.aws")
            .withDefaultValue("pipeline.orchestrator.worker.await-authority.base-url", "https://coord-b.lambda-url.us-east-2.on.aws")
            .build();
        assertFalse(PipelineExecutionService.hasWorkerAuthorityBaseUrl(
            conflicting.getConfigMapping(WorkerAuthorityConfig.class),
            conflicting.getConfigMapping(PipelineOrchestratorConfig.class)));
    }
}
