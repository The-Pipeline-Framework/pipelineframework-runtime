package org.pipelineframework.orchestrator;

import java.net.InetSocketAddress;
import java.net.http.HttpClient;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Stream;

import com.sun.net.httpserver.HttpServer;
import io.smallrye.config.SmallRyeConfigBuilder;
import io.smallrye.mutiny.Uni;
import jakarta.enterprise.inject.Instance;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.pipelineframework.config.pipeline.PipelineJson;
import org.pipelineframework.invocation.PipelineInvocationRuntime;
import org.pipelineframework.orchestrator.release.InMemoryPipelineReleaseRegistry;
import org.pipelineframework.orchestrator.release.PipelineContractDescriptor;
import org.pipelineframework.orchestrator.release.PipelineReleaseArtifactDescriptor;
import org.pipelineframework.orchestrator.release.PipelineReleaseDeployment;
import org.pipelineframework.orchestrator.release.PipelineReleaseDescriptor;
import org.pipelineframework.orchestrator.release.PipelineReleaseDispatchBinding;
import org.pipelineframework.orchestrator.release.PipelineReleaseEntryBinding;
import org.pipelineframework.orchestrator.release.PipelineReleaseRecord;
import org.pipelineframework.orchestrator.release.PipelineReleaseRegistry;
import org.pipelineframework.orchestrator.release.PipelineReleaseStatus;
import org.pipelineframework.orchestrator.worker.InMemoryPipelineWorkerRegistry;
import org.pipelineframework.orchestrator.worker.PipelineWorkerAvailabilityRequest;
import org.pipelineframework.orchestrator.worker.PipelineWorkerCapability;
import org.pipelineframework.orchestrator.worker.PipelineWorkerRegistration;
import org.pipelineframework.orchestrator.worker.PipelineWorkerRegistry;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.when;

/**
 * Verifies call-count reductions and security/pinning invariants on the serialized
 * {@link RegisteredRestWorkerTargets} hot path ({@code pinAdmission} and {@code executeTransition}).
 */
class RegisteredRestWorkerTargetsHotPathTest {
    private static final String TENANT = "tenant-hot";
    private static final String PIPELINE = "orders";
    private static final String CONTRACT = "v1";
    private static final String RELEASE = "1.0.0";
    private static final String ENTRY_ID = "worker";
    private static final String WORKER_ID = "orders-worker-1";
    private static final String ARTIFACT_ID = "worker-zip";
    private static final String ARTIFACT_DIGEST = "sha256:worker1";
    private static final String DEPLOY_OP = "dep-op-1";
    private static final String SECRET = "test-shared-secret-at-least-32-chars";

    private HttpServer server;
    private String endpoint;
    private RestPipelineTransitionWorker rest;
    private RegisteredRestWorkerTargets targets;
    private PipelineReleaseRegistry releaseSpy;
    private PipelineWorkerRegistry workerSpy;
    private InMemoryPipelineWorkerRegistry rawWorkers;
    private InMemoryExecutionStateStore executions;
    private final AtomicInteger capabilitiesCalls = new AtomicInteger();
    private final AtomicInteger executeCalls = new AtomicInteger();
    private final AtomicInteger verifierCalls = new AtomicInteger();
    private final AtomicInteger releaseGetCalls = new AtomicInteger();
    private final AtomicInteger entryBindingGetCalls = new AtomicInteger();
    private final AtomicInteger workerListCalls = new AtomicInteger();
    private final AtomicInteger snapshotCalls = new AtomicInteger();
    private final AtomicInteger refreshSnapshotCalls = new AtomicInteger();
    private final AtomicInteger executeStatus = new AtomicInteger(200);
    private final AtomicLong clock = new AtomicLong(1_000_000L);
    private final AtomicReference<Map<String, PipelineOrchestratorConfig.RegisteredRestTargetConfig>> activeSnapshot =
        new AtomicReference<>(Map.of());
    private PipelineOrchestratorConfig.RegisteredRestTargetConfig primaryTarget;

    @BeforeEach
    void setup() throws Exception {
        server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/", exchange -> {
            byte[] body = exchange.getRequestBody().readAllBytes();
            String path = exchange.getRequestURI().getPath();
            byte[] response;
            int status = 200;
            if (path.endsWith("capabilities")) {
                capabilitiesCalls.incrementAndGet();
                response = PipelineJson.mapper().writeValueAsBytes(new PipelineWorkerCapability(
                    "1", "rest", PIPELINE, CONTRACT, RELEASE, ARTIFACT_ID, ARTIFACT_DIGEST,
                    List.of(TransitionPayloadEncoding.JSON),
                    List.of("rest", "canonical-transition-values-v1")));
            } else {
                executeCalls.incrementAndGet();
                status = executeStatus.get();
                response = status == 200
                    ? PipelineJson.mapper().writeValueAsBytes(
                        TransitionResultEnvelope.completed(new JsonTransitionPayloadCodec(), List.of("ok")).toWireResult())
                    : new byte[0];
            }
            exchange.sendResponseHeaders(status, response.length);
            if (response.length > 0) {
                exchange.getResponseBody().write(response);
            }
            exchange.close();
        });
        server.start();
        endpoint = "http://127.0.0.1:" + server.getAddress().getPort();

        var rawReleases = new InMemoryPipelineReleaseRegistry();
        var contract = new PipelineContractDescriptor(1, PIPELINE, CONTRACT, "hash", "COMPUTE", "REST", "app",
            false, "monolith",
            List.of(new PipelineBundleStepDescriptor(0, "StepOne", "service", "ONE_TO_ONE",
                "com.example.In", "com.example.Out", "Runtime", "Client", null)),
            PipelineBundleCapabilities.defaults(),
            Map.of("com.example.In", Map.<String, Object>of("kind", "record"),
                "com.example.Out", Map.<String, Object>of("kind", "record")),
            "com.example.In");
        var artifact = new PipelineReleaseArtifactDescriptor(ARTIFACT_ID, "lambda-zip", "s3://bucket/w.zip",
            ARTIFACT_DIGEST, List.of("StepOne"), List.of("local", "rest", "grpc", "sqs"));
        var deployment = new PipelineReleaseDeployment("aws-durable-java21-rest-worker-v1",
            List.of(new PipelineReleaseDeployment.Entry(ENTRY_ID, ARTIFACT_ID, "app", ".",
                "io.quarkus.amazon.lambda.http.LambdaHttpHandler", "AWS_DURABLE_REST_WORKER", List.of())),
            List.of(), null);
        var descriptor = new PipelineReleaseDescriptor(2, PIPELINE, CONTRACT, RELEASE, ARTIFACT_ID,
            List.of(artifact), deployment);
        rawReleases.register(new PipelineReleaseRecord(TENANT, PIPELINE, CONTRACT, RELEASE,
            PipelineReleaseStatus.ACTIVE, descriptor, ARTIFACT_ID, ARTIFACT_DIGEST, artifact.uri(),
            0, "", contract, 1, 1, 1)).await().indefinitely();
        rawReleases.registerEntryBinding(new PipelineReleaseEntryBinding(
            TENANT, PIPELINE, CONTRACT, RELEASE, ENTRY_ID, ARTIFACT_ID, ARTIFACT_DIGEST,
            "aws-durable-java21-rest-worker-v1",
            "arn:aws:lambda:us-east-2:123456789012:function:orders-worker:1",
            "sha256:code", DEPLOY_OP,
            Optional.of(new PipelineReleaseDispatchBinding("rest", endpoint, "fixture:secret", WORKER_ID)),
            Optional.of("cfg-digest"))).await().indefinitely();

        releaseSpy = spy(rawReleases);
        when(releaseSpy.get(anyString(), anyString(), anyString())).thenAnswer(inv -> {
            releaseGetCalls.incrementAndGet();
            return inv.callRealMethod();
        });
        when(releaseSpy.getEntryBinding(anyString(), anyString(), anyString(), anyString(), anyString()))
            .thenAnswer(inv -> {
                entryBindingGetCalls.incrementAndGet();
                return inv.callRealMethod();
            });

        rawWorkers = new InMemoryPipelineWorkerRegistry();
        rawWorkers.register(new PipelineWorkerRegistration(TENANT, PIPELINE, CONTRACT, RELEASE,
            WORKER_ID, "rest", endpoint, ARTIFACT_ID, ARTIFACT_DIGEST), System.currentTimeMillis()).await().indefinitely();
        workerSpy = spy(rawWorkers);
        when(workerSpy.list(anyString(), anyString(), anyLong(), any())).thenAnswer(inv -> {
            workerListCalls.incrementAndGet();
            return inv.callRealMethod();
        });

        executions = new InMemoryExecutionStateStore();

        var config = new SmallRyeConfigBuilder().withMapping(PipelineOrchestratorConfig.class).withValidateUnknown(false)
            .withDefaultValue("pipeline.orchestrator.mode", "QUEUE_ASYNC")
            .withDefaultValue("pipeline.orchestrator.strict-startup", "false")
            .withDefaultValue("pipeline.orchestrator.state-provider", "memory")
            .withDefaultValue("pipeline.orchestrator.worker.targeting-mode", "registered-rest")
            .withDefaultValue("pipeline.orchestrator.worker.allow-loopback-http", "true")
            .withDefaultValue("pipeline.orchestrator.control-plane.enabled", "true")
            .withDefaultValue("pipeline.orchestrator.control-plane.require-remote-worker", "true")
            .withDefaultValue("pipeline.orchestrator.control-plane.payload-materialization", "SERIALIZED")
            .build().getConfigMapping(PipelineOrchestratorConfig.class);

        primaryTarget = new StaticTarget(Optional.of(ENTRY_ID), TENANT, PIPELINE, CONTRACT, RELEASE,
            WORKER_ID, "rest", endpoint, "fixture:secret", ARTIFACT_ID, ARTIFACT_DIGEST);
        activeSnapshot.set(Map.of("primary", primaryTarget));

        rest = new RestPipelineTransitionWorker(HttpClient.newHttpClient(), new PipelineInvocationRuntime());
        rest.orchestratorConfig = config;
        rest.secretResolver = ref -> SECRET;

        targets = new RegisteredRestWorkerTargets();
        targets.config = config;
        targets.releases = releaseSpy;
        targets.workers = workerSpy;
        targets.rest = rest;
        targets.clock = clock::get;
        targets.executionStores = singleInstance(executions);
        targets.bindingVerifier = singleInstance((RestWorkerBindingVerifier) binding -> {
            verifierCalls.incrementAndGet();
            return Uni.createFrom().voidItem();
        });
        targets.targetSources = singleInstance(new RegisteredRestWorkerTargetSource() {
            @Override public boolean enabled() { return true; }
            @Override public Uni<Map<String, PipelineOrchestratorConfig.RegisteredRestTargetConfig>> snapshot() {
                snapshotCalls.incrementAndGet();
                return Uni.createFrom().item(activeSnapshot.get());
            }
            @Override public Uni<Map<String, PipelineOrchestratorConfig.RegisteredRestTargetConfig>> refreshSnapshot() {
                refreshSnapshotCalls.incrementAndGet();
                return Uni.createFrom().item(activeSnapshot.get());
            }
            @Override public Uni<Void> prepareCredential(String reference) { return Uni.createFrom().voidItem(); }
        });
    }

    @AfterEach
    void tearDown() {
        if (rest != null) rest.close();
        if (server != null) server.stop(0);
    }

    @Test
    void warmPinAdmissionAndWorkStepsSkipRedundantCapabilitiesVerifierAndReleaseReads() {
        long nowMs = System.currentTimeMillis();
        long ttlS = nowMs / 1000L + 3600L;
        var create = new ExecutionCreateCommand(TENANT, "key-1", PIPELINE, CONTRACT, RELEASE,
            "{}", ExecutionResultShape.SINGLE, Optional.of("com.example.In"), 0, Optional.empty(), nowMs, ttlS, Optional.empty());

        // 1. Cold pinAdmission verifies once (no duplicate release/binding/verifier reads!).
        ExecutionCreateCommand pinned1 = targets.pinAdmission(create).await().indefinitely();
        assertEquals(Optional.of(new ExecutionDispatchPin(ENTRY_ID, DEPLOY_OP)), pinned1.dispatchPin());
        assertEquals(1, releaseGetCalls.get(), "Cold pinAdmission should read ReleaseTable once (not 3x)");
        assertEquals(1, entryBindingGetCalls.get(), "Cold pinAdmission should read entry binding once (not 2x)");
        assertEquals(1, verifierCalls.get(), "Cold pinAdmission should run binding verifier once (not 2x)");
        assertEquals(1, capabilitiesCalls.get(), "Cold pinAdmission should probe /capabilities once");

        var created = executions.createOrGetExecution(pinned1).await().indefinitely().record();

        // Reset counters for warm hot-path measurement.
        resetCounters();

        // 2. Warm pinAdmission #2 reuses verified immutable release & target.
        ExecutionCreateCommand pinned2 = targets.pinAdmission(create).await().indefinitely();
        assertEquals(Optional.of(new ExecutionDispatchPin(ENTRY_ID, DEPLOY_OP)), pinned2.dispatchPin());
        assertEquals(0, releaseGetCalls.get(), "Warm pinAdmission should perform 0 ReleaseTable reads");
        assertEquals(0, entryBindingGetCalls.get(), "Warm pinAdmission should perform 0 entry binding reads");
        assertEquals(0, verifierCalls.get(), "Warm pinAdmission should perform 0 Lambda binding verifications");
        assertEquals(0, capabilitiesCalls.get(), "Warm pinAdmission should perform 0 HTTP /capabilities probes");
        assertEquals(1, workerListCalls.get(), "Warm pinAdmission should perform 1 WorkerTable query");

        // 3. Three consecutive warm work steps perform 0 /capabilities, 0 verifier, 0 release reads!
        resetCounters();
        for (int step = 0; step < 3; step++) {
            var cmd = new TransitionCommandEnvelope(TENANT, created.executionId(), PIPELINE, CONTRACT, RELEASE,
                step, -1, 0, ExecutionResultShape.SINGLE, 1, created.executionId() + ":" + step + ":0",
                "trace", "com.example.In", TransitionPayloadEncoding.JSON, "{}");
            var result = targets.executeTransition(cmd).await().indefinitely();
            assertEquals(TransitionWorkerOutcome.COMPLETED, result.outcome());
        }
        assertEquals(3, executeCalls.get());
        assertEquals(0, releaseGetCalls.get(), "Warm work steps should perform 0 ReleaseTable reads");
        assertEquals(0, entryBindingGetCalls.get(), "Warm work steps should perform 0 entry binding reads");
        assertEquals(0, verifierCalls.get(), "Warm work steps should perform 0 Lambda binding verifications");
        assertEquals(0, capabilitiesCalls.get(), "Warm work steps should perform 0 HTTP /capabilities probes");
        assertEquals(3, workerListCalls.get(), "Warm work steps should perform exactly 1 WorkerTable query per step");

        // 4. Explicit health checks still perform live /capabilities probes.
        resetCounters();
        assertTrue(targets.checkPinned(
            new PipelineWorkerAvailabilityRequest(TENANT, PIPELINE, CONTRACT, RELEASE, ARTIFACT_ID, ARTIFACT_DIGEST),
            new ExecutionDispatchPin(ENTRY_ID, DEPLOY_OP)).await().indefinitely());
        assertEquals(1, capabilitiesCalls.get(), "Explicit checkPinned must still perform a live probe");
    }

    @Test
    void enforcesPinMismatchDrainingCacheEvictionAndExpiryInvariants() {
        long nowMs = System.currentTimeMillis();
        long ttlS = nowMs / 1000L + 3600L;
        var create = new ExecutionCreateCommand(TENANT, "key-inv", PIPELINE, CONTRACT, RELEASE,
            "{}", ExecutionResultShape.SINGLE, Optional.of("com.example.In"), 0, Optional.empty(), nowMs, ttlS, Optional.empty());
        var pinned = targets.pinAdmission(create).await().indefinitely();
        var created = executions.createOrGetExecution(pinned).await().indefinitely().record();

        // A. Different deploymentOperationId pin fails closed and never dispatches.
        var badPinExec = executions.createOrGetExecution(new ExecutionCreateCommand(
            TENANT, "key-bad-pin", PIPELINE, CONTRACT, RELEASE, "{}", ExecutionResultShape.SINGLE,
            Optional.of("com.example.In"), 0, Optional.empty(), nowMs, ttlS,
            Optional.of(new ExecutionDispatchPin(ENTRY_ID, "different-deploy-op")))).await().indefinitely().record();
        var badPinCmd = new TransitionCommandEnvelope(TENANT, badPinExec.executionId(), PIPELINE, CONTRACT, RELEASE,
            0, -1, 0, ExecutionResultShape.SINGLE, 1, badPinExec.executionId() + ":0:0",
            "trace", "com.example.In", TransitionPayloadEncoding.JSON, "{}");
        assertThrows(RuntimeException.class, () -> targets.executeTransition(badPinCmd).await().indefinitely());
        assertEquals(0, executeCalls.get());

        // B. Transport failure evicts verified cache so next call re-probes /capabilities.
        resetCounters();
        executeStatus.set(500);
        var cmd = new TransitionCommandEnvelope(TENANT, created.executionId(), PIPELINE, CONTRACT, RELEASE,
            0, -1, 0, ExecutionResultShape.SINGLE, 1, created.executionId() + ":0:0",
            "trace", "com.example.In", TransitionPayloadEncoding.JSON, "{}");
        assertThrows(RuntimeException.class, () -> targets.executeTransition(cmd).await().indefinitely());
        assertEquals(0, capabilitiesCalls.get());
        executeStatus.set(200);
        targets.executeTransition(cmd).await().indefinitely();
        assertEquals(1, capabilitiesCalls.get(), "Transport failure must evict verified target cache");

        // C. TTL expiry triggers fresh re-verification.
        resetCounters();
        clock.addAndGet(RegisteredRestWorkerTargets.VERIFIED_TARGET_TTL_NANOS + 1L);
        targets.executeTransition(cmd).await().indefinitely();
        assertEquals(1, capabilitiesCalls.get(), "Expired cache entry must re-probe /capabilities");
        assertEquals(1, verifierCalls.get(), "Expired cache entry must re-verify binding");

        // D. Draining worker is rejected immediately on the next warm step without dispatching.
        resetCounters();
        rawWorkers.markDraining(TENANT, PIPELINE, WORKER_ID, System.currentTimeMillis(), Duration.ofMinutes(2))
            .await().indefinitely();
        assertThrows(RuntimeException.class, () -> targets.executeTransition(cmd).await().indefinitely());
        assertEquals(0, executeCalls.get(), "Draining worker must never receive execution");
    }

    @Test
    void snapshotMissTriggersRefreshSnapshotToDiscoverNewDeploymentImmediately() {
        activeSnapshot.set(Map.of());
        AtomicInteger call = new AtomicInteger();
        targets.targetSources = singleInstance(new RegisteredRestWorkerTargetSource() {
            @Override public boolean enabled() { return true; }
            @Override public Uni<Map<String, PipelineOrchestratorConfig.RegisteredRestTargetConfig>> snapshot() {
                snapshotCalls.incrementAndGet();
                return Uni.createFrom().item(activeSnapshot.get());
            }
            @Override public Uni<Map<String, PipelineOrchestratorConfig.RegisteredRestTargetConfig>> refreshSnapshot() {
                refreshSnapshotCalls.incrementAndGet();
                if (call.incrementAndGet() == 1) {
                    activeSnapshot.set(Map.of("primary", primaryTarget));
                }
                return Uni.createFrom().item(activeSnapshot.get());
            }
            @Override public Uni<Void> prepareCredential(String reference) { return Uni.createFrom().voidItem(); }
        });

        var create = new ExecutionCreateCommand(TENANT, "key-miss", PIPELINE, CONTRACT, RELEASE,
            "{}", ExecutionResultShape.SINGLE, Optional.of("com.example.In"), 0, Optional.empty(), 100L, 1000L, Optional.empty());
        var pinned = targets.pinAdmission(create).await().indefinitely();
        assertEquals(Optional.of(new ExecutionDispatchPin(ENTRY_ID, DEPLOY_OP)), pinned.dispatchPin());
        assertEquals(1, refreshSnapshotCalls.get(), "Snapshot miss should trigger refreshSnapshot once");
    }

    private void resetCounters() {
        capabilitiesCalls.set(0);
        executeCalls.set(0);
        verifierCalls.set(0);
        releaseGetCalls.set(0);
        entryBindingGetCalls.set(0);
        workerListCalls.set(0);
        snapshotCalls.set(0);
        refreshSnapshotCalls.set(0);
    }

    @SuppressWarnings("unchecked")
    private static <T> Instance<T> singleInstance(T value) {
        Instance<T> instance = mock(Instance.class);
        when(instance.isUnsatisfied()).thenReturn(false);
        when(instance.get()).thenReturn(value);
        when(instance.stream()).thenAnswer(inv -> Stream.of(value));
        return instance;
    }

    private record StaticTarget(
        Optional<String> entryId,
        String tenantId,
        String pipelineId,
        String contractVersion,
        String releaseVersion,
        String workerId,
        String protocol,
        String endpoint,
        String sharedSecretRef,
        String artifactId,
        String artifactDigest
    ) implements PipelineOrchestratorConfig.RegisteredRestTargetConfig {
        @Override public Optional<Integer> memoryMb() { return Optional.of(1024); }
        @Override public Optional<String> lambdaFunctionArn() { return Optional.empty(); }
    }
}
