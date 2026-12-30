package org.pipelineframework.orchestrator;

import java.net.InetSocketAddress;
import java.net.http.HttpClient;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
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
import org.pipelineframework.awaitable.AwaitTransitionScope;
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
    private final AtomicInteger verifierInvalidateCalls = new AtomicInteger();
    private final AtomicInteger releaseGetCalls = new AtomicInteger();
    private final AtomicInteger entryBindingGetCalls = new AtomicInteger();
    private final AtomicInteger workerListCalls = new AtomicInteger();
    private final AtomicInteger snapshotCalls = new AtomicInteger();
    private final AtomicInteger refreshSnapshotCalls = new AtomicInteger();
    private final AtomicInteger capabilitiesStatus = new AtomicInteger(200);
    private final AtomicInteger executeStatus = new AtomicInteger(200);
    private final AtomicLong clock = new AtomicLong(1_000_000L);
    private final AtomicLong bindingVerificationTtlNanos = new AtomicLong(Duration.ofMinutes(15).toNanos());
    private final AtomicBoolean failNextVerification = new AtomicBoolean(false);
    private final ConcurrentHashMap<PipelineReleaseEntryBinding, Long> verifierCache = new ConcurrentHashMap<>();
    private final AtomicReference<Map<String, PipelineOrchestratorConfig.RegisteredRestTargetConfig>> activeSnapshot =
        new AtomicReference<>(Map.of());
    private InMemoryPipelineReleaseRegistry rawReleases;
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
                status = capabilitiesStatus.get();
                response = status == 200
                    ? PipelineJson.mapper().writeValueAsBytes(new PipelineWorkerCapability(
                        "1", "rest", PIPELINE, CONTRACT, RELEASE, ARTIFACT_ID, ARTIFACT_DIGEST,
                        List.of(TransitionPayloadEncoding.JSON),
                        List.of("rest", "canonical-transition-values-v1")))
                    : new byte[0];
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

        rawReleases = new InMemoryPipelineReleaseRegistry();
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
            List.of(
                new PipelineReleaseDeployment.Entry(ENTRY_ID, ARTIFACT_ID, "app", ".",
                    "io.quarkus.amazon.lambda.http.LambdaHttpHandler", "AWS_DURABLE_REST_WORKER", List.of()),
                new PipelineReleaseDeployment.Entry("worker-secondary", ARTIFACT_ID, "app", ".",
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
        targets.bindingVerifier = singleInstance(new RestWorkerBindingVerifier() {
            @Override
            public Uni<Void> verify(PipelineReleaseEntryBinding binding) {
                Long last = verifierCache.get(binding);
                if (last != null && clock.get() - last < bindingVerificationTtlNanos.get()) {
                    return Uni.createFrom().voidItem();
                }
                verifierCalls.incrementAndGet();
                if (failNextVerification.get()) {
                    return Uni.createFrom().failure(new IllegalStateException("Binding drifted"));
                }
                verifierCache.put(binding, clock.get());
                return Uni.createFrom().voidItem();
            }

            @Override
            public void invalidate(PipelineReleaseEntryBinding binding) {
                verifierInvalidateCalls.incrementAndGet();
                verifierCache.remove(binding);
            }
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

        // B. Transport failure evicts verified cache and invalidates binding verifier so next call re-verifies.
        resetCounters();
        executeStatus.set(500);
        var cmd = new TransitionCommandEnvelope(TENANT, created.executionId(), PIPELINE, CONTRACT, RELEASE,
            0, -1, 0, ExecutionResultShape.SINGLE, 1, created.executionId() + ":0:0",
            "trace", "com.example.In", TransitionPayloadEncoding.JSON, "{}");
        assertThrows(RuntimeException.class, () -> targets.executeTransition(cmd).await().indefinitely());
        assertEquals(0, capabilitiesCalls.get());
        assertEquals(1, verifierInvalidateCalls.get(), "Transport failure must invalidate binding verifier");
        executeStatus.set(200);
        targets.executeTransition(cmd).await().indefinitely();
        assertEquals(1, capabilitiesCalls.get(), "Transport failure must evict verified target cache");
        assertEquals(1, verifierCalls.get(), "Invalidated binding verifier must re-verify even within binding-verification-ttl");

        // C. TTL expiry triggers fresh re-verification (and re-checks binding once verifier TTL also elapses).
        resetCounters();
        clock.addAndGet(Duration.ofMinutes(16).toNanos());
        targets.executeTransition(cmd).await().indefinitely();
        assertEquals(1, capabilitiesCalls.get(), "Expired cache entry must re-probe /capabilities");
        assertEquals(1, verifierCalls.get(), "Expired verifier TTL must re-verify binding");

        // D. Draining worker is rejected immediately on the next warm step without dispatching.
        resetCounters();
        rawWorkers.markDraining(TENANT, PIPELINE, WORKER_ID, System.currentTimeMillis(), Duration.ofMinutes(2))
            .await().indefinitely();
        assertThrows(RuntimeException.class, () -> targets.executeTransition(cmd).await().indefinitely());
        assertEquals(0, executeCalls.get(), "Draining worker must never receive execution");
    }

    @Test
    void warmHitHonoursShorterBindingVerificationTtlAndFailsOverOnDrift() throws Exception {
        HttpServer secondaryServer = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        AtomicInteger secondaryExecuteCalls = new AtomicInteger();
        secondaryServer.createContext("/", exchange -> {
            exchange.getRequestBody().readAllBytes();
            String path = exchange.getRequestURI().getPath();
            byte[] response;
            if (path.endsWith("capabilities")) {
                response = PipelineJson.mapper().writeValueAsBytes(new PipelineWorkerCapability(
                    "1", "rest", PIPELINE, CONTRACT, RELEASE, ARTIFACT_ID, ARTIFACT_DIGEST,
                    List.of(TransitionPayloadEncoding.JSON),
                    List.of("rest", "canonical-transition-values-v1")));
            } else {
                secondaryExecuteCalls.incrementAndGet();
                response = PipelineJson.mapper().writeValueAsBytes(
                    TransitionResultEnvelope.completed(new JsonTransitionPayloadCodec(), List.of("secondary-ok")).toWireResult());
            }
            exchange.sendResponseHeaders(200, response.length);
            exchange.getResponseBody().write(response);
            exchange.close();
        });
        secondaryServer.start();
        try {
            String secondaryEndpoint = "http://127.0.0.1:" + secondaryServer.getAddress().getPort();
            String secondaryEntry = "worker-secondary";
            String secondaryWorker = "orders-worker-2";
            rawReleases.registerEntryBinding(new PipelineReleaseEntryBinding(
                TENANT, PIPELINE, CONTRACT, RELEASE, secondaryEntry, ARTIFACT_ID, ARTIFACT_DIGEST,
                "aws-durable-java21-rest-worker-v1",
                "arn:aws:lambda:us-east-2:123456789012:function:orders-worker-2:1",
                "sha256:code2", DEPLOY_OP,
                Optional.of(new PipelineReleaseDispatchBinding("rest", secondaryEndpoint, "fixture:secret", secondaryWorker)),
                Optional.of("cfg-digest-2"))).await().indefinitely();
            rawWorkers.register(new PipelineWorkerRegistration(TENANT, PIPELINE, CONTRACT, RELEASE,
                secondaryWorker, "rest", secondaryEndpoint, ARTIFACT_ID, ARTIFACT_DIGEST), System.currentTimeMillis()).await().indefinitely();
            var secondaryTarget = new StaticTarget(Optional.of(secondaryEntry), TENANT, PIPELINE, CONTRACT, RELEASE,
                secondaryWorker, "rest", secondaryEndpoint, "fixture:secret", ARTIFACT_ID, ARTIFACT_DIGEST);
            activeSnapshot.set(Map.of("a-primary", primaryTarget, "b-secondary", secondaryTarget));

            // Configure binding-verification-ttl (60s) shorter than VERIFIED_TARGET_TTL_NANOS (5m).
            bindingVerificationTtlNanos.set(Duration.ofSeconds(60).toNanos());

            long nowMs = System.currentTimeMillis();
            long ttlS = nowMs / 1000L + 3600L;
            var create = new ExecutionCreateCommand(TENANT, "key-short-ttl", PIPELINE, CONTRACT, RELEASE,
                "{}", ExecutionResultShape.SINGLE, Optional.of("com.example.In"), 0, Optional.empty(), nowMs, ttlS, Optional.empty());

            // Cold pinAdmission verifies primary target once.
            ExecutionCreateCommand pinned1 = targets.pinAdmission(create).await().indefinitely();
            assertEquals(Optional.of(new ExecutionDispatchPin(ENTRY_ID, DEPLOY_OP)), pinned1.dispatchPin());
            assertEquals(1, verifierCalls.get());

            // Within 60s binding-verification-ttl: warm hit does 0 live verifier calls and 0 /capabilities probes.
            resetCounters();
            clock.addAndGet(Duration.ofSeconds(30).toNanos());
            ExecutionCreateCommand pinned2 = targets.pinAdmission(create).await().indefinitely();
            assertEquals(Optional.of(new ExecutionDispatchPin(ENTRY_ID, DEPLOY_OP)), pinned2.dispatchPin());
            assertEquals(0, verifierCalls.get());
            assertEquals(0, capabilitiesCalls.get());

            // Past 60s binding-verification-ttl (still well inside 5m verifiedTargets TTL): warm hit re-verifies!
            resetCounters();
            clock.addAndGet(Duration.ofSeconds(31).toNanos());
            ExecutionCreateCommand pinned3 = targets.pinAdmission(create).await().indefinitely();
            assertEquals(Optional.of(new ExecutionDispatchPin(ENTRY_ID, DEPLOY_OP)), pinned3.dispatchPin());
            assertEquals(1, verifierCalls.get(), "Warm hit must honour binding-verification-ttl < 5m");
            assertEquals(0, capabilitiesCalls.get(), "Valid re-verification reuses warm capability without /capabilities probe");

            // Past another 60s, primary drifts -> warm re-verification fails -> evicts primary and fails over to secondary!
            resetCounters();
            clock.addAndGet(Duration.ofSeconds(61).toNanos());
            targets.bindingVerifier = singleInstance(new RestWorkerBindingVerifier() {
                @Override
                public Uni<Void> verify(PipelineReleaseEntryBinding binding) {
                    verifierCalls.incrementAndGet();
                    if (ENTRY_ID.equals(binding.entryId())) {
                        return Uni.createFrom().failure(new IllegalStateException("Primary alias drifted"));
                    }
                    return Uni.createFrom().voidItem();
                }

                @Override
                public void invalidate(PipelineReleaseEntryBinding binding) {
                    verifierInvalidateCalls.incrementAndGet();
                    verifierCache.remove(binding);
                }
            });
            ExecutionCreateCommand pinnedFailover = targets.pinAdmission(create).await().indefinitely();
            assertEquals(Optional.of(new ExecutionDispatchPin(secondaryEntry, DEPLOY_OP)), pinnedFailover.dispatchPin(),
                "Warm hit verification failure must evict primary and fail over to secondary candidate");
            assertEquals(1, verifierInvalidateCalls.get(), "Failed warm verification must invalidate verifier cache");

            var createdFailover = executions.createOrGetExecution(pinnedFailover).await().indefinitely().record();
            var cmd = new TransitionCommandEnvelope(TENANT, createdFailover.executionId(), PIPELINE, CONTRACT, RELEASE,
                0, -1, 0, ExecutionResultShape.SINGLE, 1, createdFailover.executionId() + ":0:0",
                "trace", "com.example.In", TransitionPayloadEncoding.JSON, "{}");
            var result = targets.executeTransition(cmd).await().indefinitely();
            assertEquals(TransitionWorkerOutcome.COMPLETED, result.outcome());
            assertEquals(1, secondaryExecuteCalls.get());
        } finally {
            secondaryServer.stop(0);
        }
    }

    @Test
    void liveProbeFailureEvictsPositiveTargetCacheAndInvalidatesVerifier() {
        long nowMs = System.currentTimeMillis();
        long ttlS = nowMs / 1000L + 3600L;
        var create = new ExecutionCreateCommand(TENANT, "key-live-probe", PIPELINE, CONTRACT, RELEASE,
            "{}", ExecutionResultShape.SINGLE, Optional.of("com.example.In"), 0, Optional.empty(), nowMs, ttlS, Optional.empty());
        var pinned = targets.pinAdmission(create).await().indefinitely();
        var created = executions.createOrGetExecution(pinned).await().indefinitely().record();

        // Now live probe fails (/capabilities returns 500) via checkPinned(allowVerifiedCache=false).
        resetCounters();
        capabilitiesStatus.set(500);
        boolean available = targets.checkPinned(
            new PipelineWorkerAvailabilityRequest(TENANT, PIPELINE, CONTRACT, RELEASE, ARTIFACT_ID, ARTIFACT_DIGEST),
            new ExecutionDispatchPin(ENTRY_ID, DEPLOY_OP)).await().indefinitely();
        assertEquals(false, available);
        assertEquals(1, capabilitiesCalls.get());
        assertEquals(1, verifierInvalidateCalls.get(), "Live probe failure must invalidate binding verifier");

        // Subsequent executeTransition must NOT reuse the stale positive cache (must re-probe and fail while unhealthy).
        resetCounters();
        var cmd = new TransitionCommandEnvelope(TENANT, created.executionId(), PIPELINE, CONTRACT, RELEASE,
            0, -1, 0, ExecutionResultShape.SINGLE, 1, created.executionId() + ":0:0",
            "trace", "com.example.In", TransitionPayloadEncoding.JSON, "{}");
        assertThrows(RuntimeException.class, () -> targets.executeTransition(cmd).await().indefinitely());
        assertEquals(0, executeCalls.get(), "Stale positive cache must not dispatch after live probe failure");
        assertEquals(1, capabilitiesCalls.get(), "Evicted cache must force fresh /capabilities probe");
        assertEquals(1, verifierCalls.get(), "Invalidated verifier must re-verify binding on next probe");

        // Once healthy again, next call succeeds after live verification.
        resetCounters();
        capabilitiesStatus.set(200);
        assertEquals(TransitionWorkerOutcome.COMPLETED,
            targets.executeTransition(cmd).await().indefinitely().outcome());
        assertEquals(1, executeCalls.get());
        assertEquals(1, capabilitiesCalls.get());
        assertEquals(1, verifierCalls.get());
    }

    @Test
    void snapshotMissTriggersRefreshOnVerifyRegistrationLifecycleAndCommandEffectAuthority() {
        long nowMs = System.currentTimeMillis();
        long ttlS = nowMs / 1000L + 3600L;
        var created = executions.createOrGetExecution(new ExecutionCreateCommand(
            TENANT, "key-miss-auth", PIPELINE, CONTRACT, RELEASE, "{}", ExecutionResultShape.SINGLE,
            Optional.of("com.example.In"), 0, Optional.empty(), nowMs, ttlS,
            Optional.of(new ExecutionDispatchPin(ENTRY_ID, DEPLOY_OP)))).await().indefinitely().record();

        // 1. verifyRegistration refreshes on snapshot miss and succeeds.
        activeSnapshot.set(Map.of());
        AtomicBoolean populateOnRefresh = new AtomicBoolean(true);
        targets.targetSources = singleInstance(new RegisteredRestWorkerTargetSource() {
            @Override public boolean enabled() { return true; }
            @Override public Uni<Map<String, PipelineOrchestratorConfig.RegisteredRestTargetConfig>> snapshot() {
                snapshotCalls.incrementAndGet();
                return Uni.createFrom().item(activeSnapshot.get());
            }
            @Override public Uni<Map<String, PipelineOrchestratorConfig.RegisteredRestTargetConfig>> refreshSnapshot() {
                refreshSnapshotCalls.incrementAndGet();
                if (populateOnRefresh.get()) {
                    activeSnapshot.set(Map.of("primary", primaryTarget));
                }
                return Uni.createFrom().item(activeSnapshot.get());
            }
            @Override public Uni<Void> prepareCredential(String reference) { return Uni.createFrom().voidItem(); }
        });

        var registration = new PipelineWorkerRegistration(TENANT, PIPELINE, CONTRACT, RELEASE,
            WORKER_ID, "rest", endpoint, ARTIFACT_ID, ARTIFACT_DIGEST);
        targets.verifyRegistration(registration).await().indefinitely();
        assertEquals(1, refreshSnapshotCalls.get(), "verifyRegistration miss must trigger refreshSnapshot");

        // Short-circuit when refreshed == snapshot still rejects cleanly.
        resetCounters();
        activeSnapshot.set(Map.of());
        populateOnRefresh.set(false);
        assertThrows(IllegalArgumentException.class,
            () -> targets.verifyRegistration(registration).await().indefinitely());
        assertEquals(1, refreshSnapshotCalls.get());

        // 2. lifecycleCredentialRef refreshes on snapshot miss and succeeds.
        resetCounters();
        activeSnapshot.set(Map.of());
        populateOnRefresh.set(true);
        var scope = new AwaitTransitionScope(TENANT, created.executionId(), PIPELINE, CONTRACT, RELEASE, 0, "tx-1");
        String credRef = targets.lifecycleCredentialRef(scope, WORKER_ID, ENTRY_ID).await().indefinitely();
        assertEquals("fixture:secret", credRef);
        assertEquals(1, refreshSnapshotCalls.get(), "lifecycleCredentialRef miss must trigger refreshSnapshot");

        // Short-circuit when refreshed == snapshot rejects cleanly.
        resetCounters();
        activeSnapshot.set(Map.of());
        populateOnRefresh.set(false);
        assertThrows(IllegalStateException.class,
            () -> targets.lifecycleCredentialRef(scope, WORKER_ID, ENTRY_ID).await().indefinitely());
        assertEquals(1, refreshSnapshotCalls.get());

        // 3. commandEffectAuthority refreshes on snapshot miss and succeeds.
        resetCounters();
        activeSnapshot.set(Map.of());
        populateOnRefresh.set(true);
        var authority = targets.commandEffectAuthority(WORKER_ID, ENTRY_ID, Optional.of(TENANT), true)
            .await().indefinitely();
        assertEquals(TENANT, authority.tenantId());
        assertEquals("fixture:secret", authority.credentialRef());
        assertEquals(1, refreshSnapshotCalls.get(), "commandEffectAuthority miss must trigger refreshSnapshot");

        // Short-circuit when refreshed == snapshot rejects cleanly.
        resetCounters();
        activeSnapshot.set(Map.of());
        populateOnRefresh.set(false);
        assertThrows(IllegalStateException.class,
            () -> targets.commandEffectAuthority(WORKER_ID, ENTRY_ID, Optional.of(TENANT), true).await().indefinitely());
        assertEquals(1, refreshSnapshotCalls.get());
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
        verifierInvalidateCalls.set(0);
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
        @Override public String workerProtocol() {
            return org.pipelineframework.orchestrator.release.PipelineReleaseDeployment.WORKER_PROTOCOL_REST_V1;
        }
        @Override public Optional<String> connectorEndpoint() { return Optional.empty(); }
        @Override public Optional<String> connectorSharedSecretRef() { return Optional.empty(); }
        @Override public Optional<Integer> memoryMb() { return Optional.of(1024); }
        @Override public Optional<String> lambdaFunctionArn() { return Optional.empty(); }
    }
}
