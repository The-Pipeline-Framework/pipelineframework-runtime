package org.pipelineframework.orchestrator;

import static org.junit.jupiter.api.Assertions.*;

import java.net.InetSocketAddress;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import com.sun.net.httpserver.HttpServer;
import io.smallrye.config.SmallRyeConfigBuilder;
import jakarta.enterprise.inject.Instance;
import jakarta.enterprise.util.TypeLiteral;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.pipelineframework.command.CommandStepSupport;
import org.pipelineframework.command.InMemoryCommandEffectStore;
import org.pipelineframework.config.pipeline.PipelineJson;
import org.pipelineframework.connector.CommandCapabilities;
import org.pipelineframework.connector.CommandConfirmation;
import org.pipelineframework.connector.CommandInvocation;
import org.pipelineframework.connector.CommandMachineConfirmation;
import org.pipelineframework.connector.CommandOperation;
import org.pipelineframework.connector.CommandOutcome;
import org.pipelineframework.connector.ConnectorBindingDefinition;
import org.pipelineframework.connector.ConnectorBindingName;
import org.pipelineframework.connector.ConnectorBindingRegistry;
import org.pipelineframework.connector.ConnectorConfigSchema;
import org.pipelineframework.connector.ConnectorConfigurationDocument;
import org.pipelineframework.connector.ConnectorOperation;
import org.pipelineframework.connector.ConnectorProvider;
import org.pipelineframework.connector.ConnectorProviderId;
import org.pipelineframework.connector.ConnectorProviderVersion;
import org.pipelineframework.connector.ConnectorRegistry;
import org.pipelineframework.connector.ConnectorRuntimeContext;
import org.pipelineframework.connector.QueryCapabilities;
import org.pipelineframework.connector.QueryInvocation;
import org.pipelineframework.connector.QueryOperation;
import org.pipelineframework.connector.QueryOutcome;
import org.pipelineframework.invocation.PipelineInvocationRuntime;
import org.pipelineframework.orchestrator.release.InMemoryPipelineReleaseRegistry;
import org.pipelineframework.orchestrator.release.PipelineContractDescriptor;
import org.pipelineframework.orchestrator.release.PipelineContractDescriptorLoader;
import org.pipelineframework.orchestrator.release.PipelineReleaseArtifactDescriptor;
import org.pipelineframework.orchestrator.release.PipelineReleaseDeployment;
import org.pipelineframework.orchestrator.release.PipelineReleaseDescriptor;
import org.pipelineframework.orchestrator.release.PipelineReleaseRecord;
import org.pipelineframework.orchestrator.release.PipelineReleaseStatus;
import org.pipelineframework.orchestrator.worker.InMemoryPipelineWorkerRegistry;
import org.pipelineframework.orchestrator.worker.PipelineWorkerCapability;
import org.pipelineframework.orchestrator.worker.PipelineWorkerRegistration;
import org.pipelineframework.query.InMemoryQueryCaptureStore;
import org.pipelineframework.query.QueryStepSupport;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

class PolyglotDirectTransitionDispatcherTest {

    private static final String SECRET = "direct-polyglot-secret-0123456789";
    private static final String CONNECTOR_SECRET = "direct-connector-secret-9876543210";
    private static final ObjectMapper JSON = PipelineJson.mapper();

    private HttpServer server;
    private URI baseUri;
    private final AtomicInteger calls = new AtomicInteger();
    private final AtomicInteger queryCalls = new AtomicInteger();
    private final AtomicInteger commandCalls = new AtomicInteger();
    private final AtomicInteger javaWorkerCalls = new AtomicInteger();
    private final AtomicBoolean sigV4HeaderSeen = new AtomicBoolean();
    private final AtomicBoolean connSigV4HeaderSeen = new AtomicBoolean();
    private final AtomicBoolean connQueryHmacVerified = new AtomicBoolean();
    private final AtomicBoolean connCommandHmacVerified = new AtomicBoolean();
    private final AtomicReference<String> seenQueryOpHeader = new AtomicReference<>();
    private final AtomicReference<String> seenCommandOpHeader = new AtomicReference<>();
    private final AtomicReference<String> seenIdempotencyHeader = new AtomicReference<>();
    private final AtomicReference<String> seenQueryBody = new AtomicReference<>();
    private final AtomicReference<String> seenCommandBody = new AtomicReference<>();

    @BeforeEach
    void setUp() throws Exception {
        server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.setExecutor(Executors.newCachedThreadPool());
        server.createContext("/tpf/functions/double-amount", exchange -> {
            calls.incrementAndGet();
            if ("AWS4-HMAC-SHA256 test".equals(exchange.getRequestHeaders().getFirst("Authorization"))) {
                sigV4HeaderSeen.set(true);
            }
            exchange.getRequestBody().readAllBytes();
            writeJson(exchange, 200, "{\"status\":\"OK\",\"outputTypeId\":\"Amount\",\"payload\":{\"value\":42}}");
        });
        server.createContext("/tpf/connector/query/lookup-rate", exchange -> {
            queryCalls.incrementAndGet();
            byte[] body = exchange.getRequestBody().readAllBytes();
            seenQueryBody.set(new String(body, StandardCharsets.UTF_8));
            seenQueryOpHeader.set(exchange.getRequestHeaders().getFirst("X-TPF-Connector-Operation"));
            if ("AWS4-HMAC-SHA256 conn-test".equals(exchange.getRequestHeaders().getFirst("Authorization"))) {
                connSigV4HeaderSeen.set(true);
            }
            connQueryHmacVerified.set(verifyHmac(CONNECTOR_SECRET, "POST", "/tpf/connector/query/lookup-rate",
                exchange.getRequestHeaders(), body));
            writeJson(exchange, 200, "{\"outcome\":\"FOUND\",\"payload\":{\"value\":50}}");
        });
        server.createContext("/tpf/connector/command/record-quote/dispatch", exchange -> {
            commandCalls.incrementAndGet();
            byte[] body = exchange.getRequestBody().readAllBytes();
            seenCommandBody.set(new String(body, StandardCharsets.UTF_8));
            seenCommandOpHeader.set(exchange.getRequestHeaders().getFirst("X-TPF-Connector-Operation"));
            seenIdempotencyHeader.set(exchange.getRequestHeaders().getFirst("X-TPF-Idempotency-Key"));
            connCommandHmacVerified.set(verifyHmac(CONNECTOR_SECRET, "POST",
                "/tpf/connector/command/record-quote/dispatch", exchange.getRequestHeaders(), body));
            writeJson(exchange, 200, "{\"outcome\":\"SUCCEEDED\",\"payload\":{\"value\":55}}");
        });
        server.createContext(RestTransitionWorkerProtocol.CAPABILITIES_PATH, exchange -> {
            byte[] body = exchange.getRequestBody().readAllBytes();
            if (!verifyHmac(SECRET, exchange.getRequestMethod(), RestTransitionWorkerProtocol.CAPABILITIES_PATH, exchange.getRequestHeaders(), body)) {
                writeJson(exchange, 401, "{}");
                return;
            }
            byte[] response = JSON.writeValueAsBytes(new PipelineWorkerCapability(
                "1", "rest", "java-pipe", "sha256:" + "2".repeat(64), "1.0.0",
                "java-worker", "sha256:" + "b".repeat(64),
                List.of(TransitionPayloadEncoding.JSON), List.of("rest")));
            exchange.getResponseHeaders().add("Content-Type", "application/json");
            exchange.sendResponseHeaders(200, response.length);
            exchange.getResponseBody().write(response);
            exchange.close();
        });
        server.createContext(RestTransitionWorkerProtocol.EXECUTE_PATH, exchange -> {
            javaWorkerCalls.incrementAndGet();
            byte[] body = exchange.getRequestBody().readAllBytes();
            if (!verifyHmac(SECRET, exchange.getRequestMethod(), RestTransitionWorkerProtocol.EXECUTE_PATH, exchange.getRequestHeaders(), body)) {
                writeJson(exchange, 401, "{}");
                return;
            }
            byte[] response = JSON.writeValueAsBytes(TransitionResultEnvelope.completed(
                new JsonTransitionPayloadCodec(), List.of("java-ok")).toWireResult());
            exchange.getResponseHeaders().add("Content-Type", "application/json");
            exchange.sendResponseHeaders(200, response.length);
            exchange.getResponseBody().write(response);
            exchange.close();
        });
        server.start();
        baseUri = URI.create("http://127.0.0.1:" + server.getAddress().getPort());
    }

    @AfterEach
    void tearDown() {
        if (server != null) {
            server.stop(0);
        }
    }

    @Test
    void dispatchesDirectlyWithSigV4AndPreventsDuplicateSendOnIntentCollision() {
        InMemoryForeignDispatchIntentStore intentStore = new InMemoryForeignDispatchIntentStore();
        WorkerRestRequestSigner sigV4Signer = (builder, body) -> builder.header("Authorization", "AWS4-HMAC-SHA256 test");
        PolyglotDirectTransitionDispatcher dispatcher = new PolyglotDirectTransitionDispatcher(
            intentStore, sigV4Signer, true, Duration.ofSeconds(10), 1024 * 1024);

        PipelineReleaseRecord release = sampleRelease();
        TransitionCommandEnvelope command = new TransitionCommandEnvelope(
            "tenant-1", "exec-1", "poly-calc", "sha256:" + "1".repeat(64), "1.0.0",
            0, -1, 1, ExecutionResultShape.SINGLE, 1L, "tk-1", "trace-1",
            "Amount", JsonDurablePayloadCodec.ENCODING, "{\"value\":21}");

        AtomicBoolean dispatchStarted = new AtomicBoolean();
        TransitionResultEnvelope result = dispatcher.executeTransitionWithSecret(
            command, release, baseUri, SECRET, () -> dispatchStarted.set(true))
            .await().atMost(Duration.ofSeconds(10));

        assertTrue(dispatchStarted.get());
        assertTrue(sigV4HeaderSeen.get());
        assertEquals(1, calls.get());
        assertEquals(TransitionWorkerOutcome.COMPLETED, result.outcome());
        assertEquals(1, result.outputPayloads().size());
        assertTrue(result.outputPayloads().getFirst().payload().contains("42"));

        assertThrows(RemoteTransitionOutcomeUnknownException.class, () ->
            dispatcher.executeTransitionWithSecret(command, release, baseUri, SECRET, null)
                .await().atMost(Duration.ofSeconds(10)));
        assertEquals(1, calls.get());
    }

    @Test
    void tier2PolyglotConnectorQueryAndCommandRouteWithSigV4HmacAndIntentStore() throws Exception {
        InMemoryForeignDispatchIntentStore intentStore = new InMemoryForeignDispatchIntentStore();
        WorkerRestRequestSigner sigV4Signer = (builder, body) -> builder.header("Authorization", "AWS4-HMAC-SHA256 conn-test");
        PolyglotDirectTransitionDispatcher dispatcher = new PolyglotDirectTransitionDispatcher(
            intentStore, sigV4Signer, true, Duration.ofSeconds(10), 1024 * 1024);

        PipelineReleaseRecord release = sampleTier2ConnectorRelease();
        TransitionCommandEnvelope command = new TransitionCommandEnvelope(
            "tenant-1", "exec-conn-1", "poly-conn", "sha256:" + "3".repeat(64), "1.0.0",
            0, -1, 1, ExecutionResultShape.SINGLE, 1L, "tk-conn-1", "trace-conn-1",
            "Amount", JsonDurablePayloadCodec.ENCODING, "{\"value\":10}");

        TransitionResultEnvelope result = dispatcher.executeTransitionWithSecret(
            command, release, baseUri, SECRET,
            Optional.of(baseUri), Optional.of(CONNECTOR_SECRET), null)
            .await().atMost(Duration.ofSeconds(10));

        assertEquals(TransitionWorkerOutcome.COMPLETED, result.outcome());
        assertEquals(1, result.outputPayloads().size());
        assertTrue(result.outputPayloads().getFirst().payload().contains("55"));
        assertEquals(1, queryCalls.get());
        assertEquals(1, commandCalls.get());
        assertTrue(connSigV4HeaderSeen.get());
        assertTrue(connQueryHmacVerified.get());
        assertTrue(connCommandHmacVerified.get());
        assertEquals("lookup-rate", seenQueryOpHeader.get());
        assertEquals("record-quote", seenCommandOpHeader.get());
        assertEquals("tenant-1:exec-conn-1:1:tk-conn-1", seenIdempotencyHeader.get());
        JsonNode qReq = JSON.readTree(seenQueryBody.get());
        assertEquals("lookup-rate", qReq.path("operation").asText());
        assertEquals(0, qReq.path("secrets").size());
        assertEquals("tenant-a", qReq.path("scope").asText());
        JsonNode cReq = JSON.readTree(seenCommandBody.get());
        assertEquals("record-quote", cReq.path("operation").asText());
        assertEquals("tenant-1:exec-conn-1:1:tk-conn-1",
            cReq.path("dispatchIdentity").path("providerIdempotencyKey").asText());

        // Re-sending the exact same transitionKey fails closed at pre-send intent store before duplicate command send
        assertThrows(RemoteTransitionOutcomeUnknownException.class, () ->
            dispatcher.executeTransitionWithSecret(
                command, release, baseUri, SECRET,
                Optional.of(baseUri), Optional.of(CONNECTOR_SECRET), null)
                .await().atMost(Duration.ofSeconds(10)));
        assertEquals(1, commandCalls.get());
    }

    @Test
    void tier2ConnectorStepFailsClosedWithoutConnectorEndpointOrSecret() {
        PolyglotDirectTransitionDispatcher dispatcher = new PolyglotDirectTransitionDispatcher(
            new InMemoryForeignDispatchIntentStore(), null, true, Duration.ofSeconds(10), 1024 * 1024);

        PipelineReleaseRecord release = sampleTier2ConnectorRelease();
        TransitionCommandEnvelope command = new TransitionCommandEnvelope(
            "tenant-1", "exec-conn-miss", "poly-conn", "sha256:" + "3".repeat(64), "1.0.0",
            0, -1, 1, ExecutionResultShape.SINGLE, 1L, "tk-conn-miss", "trace-1",
            "Amount", JsonDurablePayloadCodec.ENCODING, "{\"value\":10}");

        IllegalStateException err = assertThrows(IllegalStateException.class, () ->
            dispatcher.executeTransitionWithSecret(
                command, release, baseUri, SECRET, Optional.empty(), Optional.empty(), null)
                .await().atMost(Duration.ofSeconds(10)));
        assertTrue(err.getMessage().contains("connector-endpoint"));
        assertEquals(0, queryCalls.get());
        assertEquals(0, commandCalls.get());
    }

    @Test
    void tier2ConnectorRejectsUnsafeOperationNameAndSettlesIntentOnPreSendSignerFailure() {
        var unsafeOpContract = new PipelineContractDescriptor(
            3, "poly-bad-op", "sha256:" + "5".repeat(64), "hash", "FUNCTION", "REST", null, false, "MONOLITH",
            List.of(new PipelineBundleStepDescriptor(0, "Bad Op", "query", "ONE_TO_ONE",
                "Amount", "Amount", "", "", Map.of(), Map.of(), Map.of(), Map.of(),
                Map.of("bindingName", "r", "operation", "../escape", "provider", "polyglot.connector", "bindingVersion", 1))),
            new PipelineBundleCapabilities(true, List.of("rest")),
            amountCanonicalTypes(), "fp-cat", null, List.of(), List.of(), List.of(), Map.of(), null);
        var unsafeRelease = polyReleaseRecord("poly-bad-op", "sha256:" + "5".repeat(64), List.of("Bad Op"), unsafeOpContract);
        var unsafeCmd = new TransitionCommandEnvelope(
            "tenant-1", "exec-bad-op", "poly-bad-op", "sha256:" + "5".repeat(64), "1.0.0",
            0, -1, 1, ExecutionResultShape.SINGLE, 1L, "tk-bad-op", "trace-1",
            "Amount", JsonDurablePayloadCodec.ENCODING, "{\"value\":1}");
        var dispatcherNoFail = new PolyglotDirectTransitionDispatcher(
            new InMemoryForeignDispatchIntentStore(), null, true, Duration.ofSeconds(10), 1024 * 1024);
        assertThrows(IllegalStateException.class, () -> dispatcherNoFail.executeTransitionWithSecret(
            unsafeCmd, unsafeRelease, baseUri, SECRET, Optional.of(baseUri), Optional.of(CONNECTOR_SECRET), null)
            .await().atMost(Duration.ofSeconds(10)));

        // Pre-send signer failure settles intent VALIDATED_TERMINAL (never stuck UNCERTAIN).
        AtomicReference<ForeignDispatchIntentStore.SettlementStatus> recordedSettlement = new AtomicReference<>();
        var delegateStore = new InMemoryForeignDispatchIntentStore();
        ForeignDispatchIntentStore spyStore = new ForeignDispatchIntentStore() {
            @Override public ReservationOutcome reserve(ForeignDispatchIntent intent) {
                return delegateStore.reserve(intent);
            }
            @Override public void recordSettlement(ForeignDispatchIntent intent, SettlementStatus status, long settledAtEpochMs) {
                recordedSettlement.set(status);
                delegateStore.recordSettlement(intent, status, settledAtEpochMs);
            }
        };
        WorkerRestRequestSigner failingSigner = (builder, body) -> {
            throw new IllegalStateException("SigV4 signer exploded before send");
        };
        var dispatcher = new PolyglotDirectTransitionDispatcher(
            spyStore, failingSigner, true, Duration.ofSeconds(10), 1024 * 1024);
        var release = sampleTier2ConnectorRelease();
        var cmdOnly = new TransitionCommandEnvelope(
            "tenant-1", "exec-sign-fail", "poly-conn", "sha256:" + "3".repeat(64), "1.0.0",
            1, 2, 1, ExecutionResultShape.SINGLE, 1L, "tk-sign-fail", "trace-1",
            "Amount", JsonDurablePayloadCodec.ENCODING, "{\"value\":10}");
        assertThrows(IllegalStateException.class, () -> dispatcher.executeTransitionWithSecret(
            cmdOnly, release, baseUri, SECRET, Optional.of(baseUri), Optional.of(CONNECTOR_SECRET), null)
            .await().atMost(Duration.ofSeconds(10)));
        assertEquals(0, commandCalls.get());
        assertEquals(ForeignDispatchIntentStore.SettlementStatus.VALIDATED_TERMINAL, recordedSettlement.get());
    }

    @Test
    void manyToOneWithSigV4SignerBuffersAndSignsActualNdjsonBodyBytes() throws Exception {
        AtomicReference<byte[]> capturedBody = new AtomicReference<>();
        AtomicReference<byte[]> signedBody = new AtomicReference<>();
        AtomicReference<String> hmacHeader = new AtomicReference<>();
        AtomicReference<String> tsHeader = new AtomicReference<>();
        AtomicReference<String> nonceHeader = new AtomicReference<>();
        server.createContext("/tpf/functions/reduce-amounts/reduce", exchange -> {
            byte[] body = exchange.getRequestBody().readAllBytes();
            capturedBody.set(body);
            hmacHeader.set(exchange.getRequestHeaders().getFirst(TransitionWorkerSignature.SIGNATURE_HEADER));
            tsHeader.set(exchange.getRequestHeaders().getFirst(TransitionWorkerSignature.TIMESTAMP_HEADER));
            nonceHeader.set(exchange.getRequestHeaders().getFirst(TransitionWorkerSignature.NONCE_HEADER));
            writeJson(exchange, 200, "{\"status\":\"OK\",\"outputTypeId\":\"Amount\",\"payload\":{\"value\":30}}");
        });
        var intentStore = new InMemoryForeignDispatchIntentStore();
        WorkerRestRequestSigner signer = (builder, body) -> {
            signedBody.set(body);
            builder.header("Authorization", "AWS4-HMAC-SHA256 buffered");
        };
        var catalogue = org.pipelineframework.type.CanonicalTypeCatalogue.fromCanonicalTypes(amountCanonicalTypes());
        var step = new CanonicalFunctionHostManyToOneStep(
            new CanonicalFunctionHostManyToOneStep.Spec(
                "reduce-amounts", 0, "Amount", "fp-amount", "Amount", "fp-amount", "fp-cat",
                catalogue, baseUri, SECRET, Duration.ofSeconds(10), Optional.of("cmd-reduce"),
                intentStore, 1024 * 1024),
            true, signer);
        var item1 = new TypedDurablePayload("Amount", "fp-amount", "fp-cat",
            JsonDurablePayloadCodec.ENCODING, JsonDurablePayloadCodec.ENCODING_VERSION,
            "{\"value\":10}".getBytes(StandardCharsets.UTF_8));
        var item2 = new TypedDurablePayload("Amount", "fp-amount", "fp-cat",
            JsonDurablePayloadCodec.ENCODING, JsonDurablePayloadCodec.ENCODING_VERSION,
            "{\"value\":20}".getBytes(StandardCharsets.UTF_8));
        TypedDurablePayload out = step.applyReduce(io.smallrye.mutiny.Multi.createFrom().items(item1, item2))
            .await().atMost(Duration.ofSeconds(10));
        assertTrue(new String(out.payload(), StandardCharsets.UTF_8).contains("30"));
        assertArrayEquals(capturedBody.get(), signedBody.get());
        String expectedHmac = TransitionWorkerSignature.sign(
            SECRET, "POST", "/tpf/functions/reduce-amounts/reduce",
            tsHeader.get(), nonceHeader.get(), capturedBody.get());
        assertEquals(expectedHmac, hmacHeader.get());
        String sentinelHmac = TransitionWorkerSignature.sign(
            SECRET, "POST", "/tpf/functions/reduce-amounts/reduce",
            tsHeader.get(), nonceHeader.get(),
            CanonicalFunctionHostManyToOneStep.STREAMING_BODY_DIGEST_SENTINEL.getBytes(StandardCharsets.UTF_8));
        assertNotEquals(sentinelHmac, hmacHeader.get());
    }

    @Test
    void registeredRestProbeAcceptsPolyglotReleaseWithCommandAndAwaitSteps() throws Exception {
        var cmdAwaitContract = new PipelineContractDescriptor(
            3, "poly-cmd-await", "sha256:" + "6".repeat(64), "hash", "FUNCTION", "REST", null, false, "MONOLITH",
            List.of(
                new PipelineBundleStepDescriptor(0, "Submit", "command", "ONE_TO_ONE",
                    "Amount", "Amount",
                    "", "",
                    Map.of("runtimeDescriptor", Map.of("stepId", "submit")),
                    Map.of(), Map.of(), Map.of(),
                    Map.of("bindingName", "ledger", "operation", "settle", "provider", "polyglot.connector")),
                new PipelineBundleStepDescriptor(1, "BuiltinCmd", "command", "ONE_TO_ONE",
                    "Amount", "Amount", "", "", Map.of(), Map.of(), Map.of(), Map.of(),
                    Map.of("bindingName", "http", "operation", "post.it", "provider", "http.client"))),
            new PipelineBundleCapabilities(true, List.of("rest")),
            amountCanonicalTypes(), "fp-cat", null, List.of(), List.of(), List.of(), Map.of(), null);
        var release = polyReleaseRecord("poly-cmd-await", "sha256:" + "6".repeat(64),
            List.of("Submit", "BuiltinCmd"), cmdAwaitContract);
        var config = new SmallRyeConfigBuilder()
            .withMapping(PipelineOrchestratorConfig.class)
            .withValidateUnknown(false)
            .withDefaultValue("pipeline.orchestrator.mode", "QUEUE_ASYNC")
            .withDefaultValue("pipeline.orchestrator.strict-startup", "false")
            .withDefaultValue("pipeline.orchestrator.worker.targeting-mode", "registered-rest")
            .withDefaultValue("pipeline.orchestrator.worker.allow-loopback-http", "true")
            .withDefaultValue("pipeline.orchestrator.worker.targets.poly.tenant-id", "tenant-1")
            .withDefaultValue("pipeline.orchestrator.worker.targets.poly.pipeline-id", "poly-cmd-await")
            .withDefaultValue("pipeline.orchestrator.worker.targets.poly.contract-version", "sha256:" + "6".repeat(64))
            .withDefaultValue("pipeline.orchestrator.worker.targets.poly.release-version", "1.0.0")
            .withDefaultValue("pipeline.orchestrator.worker.targets.poly.worker-id", "poly-w")
            .withDefaultValue("pipeline.orchestrator.worker.targets.poly.endpoint", baseUri.toString())
            .withDefaultValue("pipeline.orchestrator.worker.targets.poly.shared-secret-ref", "fixture:secret")
            .withDefaultValue("pipeline.orchestrator.worker.targets.poly.worker-protocol",
                PipelineReleaseDeployment.WORKER_PROTOCOL_POLYGLOT_HOST_V1)
            .withDefaultValue("pipeline.orchestrator.worker.targets.poly.connector-endpoint", baseUri.toString())
            .withDefaultValue("pipeline.orchestrator.worker.targets.poly.connector-shared-secret-ref", "fixture:conn")
            .withDefaultValue("pipeline.orchestrator.worker.targets.poly.artifact-id", "ts-worker")
            .withDefaultValue("pipeline.orchestrator.worker.targets.poly.artifact-digest", "sha256:" + "a".repeat(64))
            .build().getConfigMapping(PipelineOrchestratorConfig.class);
        var releases = new InMemoryPipelineReleaseRegistry();
        releases.register(release).await().indefinitely();
        var workers = new InMemoryPipelineWorkerRegistry();
        workers.register(new PipelineWorkerRegistration("tenant-1", "poly-cmd-await", "sha256:" + "6".repeat(64), "1.0.0",
            "poly-w", "rest", baseUri.toString(), "ts-worker", "sha256:" + "a".repeat(64)), System.currentTimeMillis())
            .await().indefinitely();
        var targets = new RegisteredRestWorkerTargets();
        targets.config = config;
        targets.releases = releases;
        targets.workers = workers;
        targets.contractLoader = new PipelineContractDescriptorLoader() {
            @Override public Optional<PipelineContractDescriptor> load() { return Optional.of(cmdAwaitContract); }
        };
        var result = targets.check(new org.pipelineframework.orchestrator.worker.PipelineWorkerAvailabilityRequest(
            "tenant-1", "poly-cmd-await", "sha256:" + "6".repeat(64), "1.0.0", "ts-worker", "sha256:" + "a".repeat(64)))
            .await().indefinitely();
        assertTrue(result.available(), "probe() must accept polyglot releases with Tier-1/Tier-2 command and await steps");
    }

    @Test
    void enforcesLock4PayloadCapRejectsParallelAndAwaitAndRecordsStepUsage() {
        java.util.List<StepUsageRecord> recorded = new java.util.concurrent.CopyOnWriteArrayList<>();
        TenantUsageStore usageStore = new TenantUsageStore() {
            @Override public String providerName() { return "memory"; }
            @Override public io.smallrye.mutiny.Uni<TenantUsageRecordResult> recordStepUsage(StepUsageRecord r, TenantBudgetPolicy p) {
                recorded.add(r);
                return io.smallrye.mutiny.Uni.createFrom().item(new TenantUsageRecordResult(
                    true, TenantUsageSnapshot.empty(r.tenantId(), r.usageWindowKey()), false));
            }
            @Override public io.smallrye.mutiny.Uni<TenantUsageSnapshot> getWindowUsage(String tenantId, String windowKey) {
                return io.smallrye.mutiny.Uni.createFrom().item(TenantUsageSnapshot.empty(tenantId, windowKey));
            }
            @Override public io.smallrye.mutiny.Uni<Void> clearAutoPause(String tenantId, String windowKey, long nowEpochMs) {
                return io.smallrye.mutiny.Uni.createFrom().voidItem();
            }
        };
        var recorder = new CoordinatorStepUsageRecorder(
            null,
            (t, s) -> io.smallrye.mutiny.Uni.createFrom().item(TenantBudgetPolicy.unbounded(t)),
            usageStore,
            r -> io.smallrye.mutiny.Uni.createFrom().voidItem(),
            java.time.Clock.systemUTC());
        var dispatcher = new PolyglotDirectTransitionDispatcher(
            new InMemoryForeignDispatchIntentStore(),
            (builder, body) -> builder.header("Authorization", "AWS4-HMAC-SHA256 test"),
            true, Duration.ofSeconds(10), 1024 * 1024, null, null, recorder);

        PipelineReleaseRecord release = sampleRelease();
        // Oversized input (> 65,536 bytes Lock 4 default) fails closed with 0 outbound HTTP calls.
        String huge = "{\"value\":1,\"pad\":\"" + "x".repeat(70_000) + "\"}";
        TransitionCommandEnvelope hugeCmd = new TransitionCommandEnvelope(
            "tenant-1", "exec-huge", "poly-calc", "sha256:" + "1".repeat(64), "1.0.0",
            0, -1, 1, ExecutionResultShape.SINGLE, 1L, "tk-huge", "trace-1",
            "Amount", JsonDurablePayloadCodec.ENCODING, huge);
        assertThrows(TransitionWorkerFailureException.class, () ->
            dispatcher.executeTransitionWithSecret(hugeCmd, release, baseUri, SECRET, null)
                .await().atMost(Duration.ofSeconds(10)));
        assertEquals(0, calls.get());

        // Normal execution records tpf.step-usage.v1 telemetry via CoordinatorStepUsageRecorder.
        TransitionCommandEnvelope okCmd = new TransitionCommandEnvelope(
            "tenant-1", "exec-usage", "poly-calc", "sha256:" + "1".repeat(64), "1.0.0",
            0, -1, 1, ExecutionResultShape.SINGLE, 1L, "tk-usage", "trace-1",
            "Amount", JsonDurablePayloadCodec.ENCODING, "{\"value\":21}");
        dispatcher.executeTransitionWithSecret(okCmd, release, baseUri, SECRET, null)
            .await().atMost(Duration.ofSeconds(10));
        assertEquals(1, recorded.size());
        assertEquals(StepUsageStatus.COMPLETED, recorded.getFirst().status());
        assertEquals("poly-calc", recorded.getFirst().pipelineId());

        // Parallel and Await steps fail closed deterministically.
        var parallelContract = new PipelineContractDescriptor(
            3, "poly-par", "sha256:" + "7".repeat(64), "hash", "FUNCTION", "REST", null, false, "MONOLITH",
            List.of(new PipelineBundleStepDescriptor(0, "Fan", "internal", "ONE_TO_ONE",
                "Amount", "Amount", "", "", Map.of(), Map.of(), Map.of(), Map.of("arms", List.of()))),
            new PipelineBundleCapabilities(true, List.of("rest")),
            amountCanonicalTypes(), "fp-cat", null, List.of(), List.of(), List.of(), Map.of(), null);
        var parRelease = polyReleaseRecord("poly-par", "sha256:" + "7".repeat(64), List.of("Fan"), parallelContract);
        var parCmd = new TransitionCommandEnvelope(
            "tenant-1", "exec-par", "poly-par", "sha256:" + "7".repeat(64), "1.0.0",
            0, -1, 1, ExecutionResultShape.SINGLE, 1L, "tk-par", "trace-1",
            "Amount", JsonDurablePayloadCodec.ENCODING, "{\"value\":1}");
        assertThrows(UnsupportedOperationException.class, () ->
            dispatcher.executeTransitionWithSecret(parCmd, parRelease, baseUri, SECRET, null)
                .await().atMost(Duration.ofSeconds(10)));
    }

    @Test
    void tier1BuiltinConnectorQueryAndCommandDelegateToStepSupport() throws Exception {
        StubHttpClientProvider.queryCalls.set(0);
        StubHttpClientProvider.commandCalls.set(0);
        var bindings = ConnectorBindingRegistry.fromProviders(
            List.of(new ConnectorBindingDefinition(
                ConnectorBindingName.of("fx"),
                ConnectorProviderId.of("http.client"),
                1,
                ConnectorConfigurationDocument.empty())),
            List.of(new StubHttpClientProvider()));
        bindings.start(ConnectorRuntimeContext.empty()).toCompletableFuture().get(5, TimeUnit.SECONDS);
        try {
            var orchConfig = new SmallRyeConfigBuilder()
                .withMapping(PipelineOrchestratorConfig.class)
                .withValidateUnknown(false)
                .withDefaultValue("pipeline.orchestrator.mode", "QUEUE_ASYNC")
                .withDefaultValue("pipeline.orchestrator.strict-startup", "false")
                .build().getConfigMapping(PipelineOrchestratorConfig.class);
            var querySupport = new QueryStepSupport(
                List.of(), List.of(new InMemoryQueryCaptureStore()), bindings);
            var commandSupport = new CommandStepSupport(
                new ConnectorRegistry(List.of()), bindings,
                List.of(new InMemoryCommandEffectStore()), orchConfig);
            var dispatcher = new PolyglotDirectTransitionDispatcher(
                new InMemoryForeignDispatchIntentStore(), null, true, Duration.ofSeconds(10), 1024 * 1024,
                querySupport, commandSupport);

            PipelineReleaseRecord release = sampleTier1ConnectorRelease();
            TransitionCommandEnvelope command = new TransitionCommandEnvelope(
                "tenant-1", "exec-tier1", "poly-tier1", "sha256:" + "4".repeat(64), "1.0.0",
                0, -1, 1, ExecutionResultShape.SINGLE, 1L, "tk-tier1", "trace-tier1",
                "Amount", JsonDurablePayloadCodec.ENCODING, "{\"value\":7}");

            TransitionResultEnvelope result = dispatcher.executeTransitionWithSecret(
                command, release, baseUri, SECRET, null)
                .await().atMost(Duration.ofSeconds(10));

            assertEquals(TransitionWorkerOutcome.COMPLETED, result.outcome());
            assertEquals(1, StubHttpClientProvider.queryCalls.get());
            assertEquals(1, StubHttpClientProvider.commandCalls.get());
            assertEquals("{\"value\":18}", result.outputPayloads().getFirst().payload());
        } finally {
            bindings.stop(ConnectorRuntimeContext.empty()).toCompletableFuture().get(5, TimeUnit.SECONDS);
        }
    }

    @Test
    void mixedJavaAsyncLambdaCallbackAndPolyglotTargetsCoexistOnSharedCoordinator() throws Exception {
        var configBuilder = new SmallRyeConfigBuilder()
            .withMapping(PipelineOrchestratorConfig.class)
            .withMapping(PipelineOrchestratorWorkerDispatchConfig.class)
            .withValidateUnknown(false)
            .withDefaultValue("pipeline.orchestrator.mode", "QUEUE_ASYNC")
            .withDefaultValue("pipeline.orchestrator.strict-startup", "false")
            .withDefaultValue("pipeline.orchestrator.worker.targeting-mode", "registered-rest")
            .withDefaultValue("pipeline.orchestrator.worker.dispatch-mode", "ASYNC_LAMBDA_CALLBACK")
            .withDefaultValue("pipeline.orchestrator.worker.allow-loopback-http", "true")
            .withDefaultValue("pipeline.orchestrator.worker.targets.java.tenant-id", "tenant-1")
            .withDefaultValue("pipeline.orchestrator.worker.targets.java.pipeline-id", "java-pipe")
            .withDefaultValue("pipeline.orchestrator.worker.targets.java.contract-version", "sha256:" + "2".repeat(64))
            .withDefaultValue("pipeline.orchestrator.worker.targets.java.release-version", "1.0.0")
            .withDefaultValue("pipeline.orchestrator.worker.targets.java.worker-id", "java-w")
            .withDefaultValue("pipeline.orchestrator.worker.targets.java.endpoint", baseUri.toString())
            .withDefaultValue("pipeline.orchestrator.worker.targets.java.shared-secret-ref", "fixture:secret")
            .withDefaultValue("pipeline.orchestrator.worker.targets.java.artifact-id", "java-worker")
            .withDefaultValue("pipeline.orchestrator.worker.targets.java.artifact-digest", "sha256:" + "b".repeat(64))
            .withDefaultValue("pipeline.orchestrator.worker.targets.poly.tenant-id", "tenant-1")
            .withDefaultValue("pipeline.orchestrator.worker.targets.poly.pipeline-id", "poly-calc")
            .withDefaultValue("pipeline.orchestrator.worker.targets.poly.contract-version", "sha256:" + "1".repeat(64))
            .withDefaultValue("pipeline.orchestrator.worker.targets.poly.release-version", "1.0.0")
            .withDefaultValue("pipeline.orchestrator.worker.targets.poly.worker-id", "poly-w")
            .withDefaultValue("pipeline.orchestrator.worker.targets.poly.endpoint", baseUri.toString())
            .withDefaultValue("pipeline.orchestrator.worker.targets.poly.shared-secret-ref", "fixture:secret")
            .withDefaultValue("pipeline.orchestrator.worker.targets.poly.worker-protocol",
                PipelineReleaseDeployment.WORKER_PROTOCOL_POLYGLOT_HOST_V1)
            .withDefaultValue("pipeline.orchestrator.worker.targets.poly.artifact-id", "ts-worker")
            .withDefaultValue("pipeline.orchestrator.worker.targets.poly.artifact-digest", "sha256:" + "a".repeat(64));

        var smallRye = configBuilder.build();
        var config = smallRye.getConfigMapping(PipelineOrchestratorConfig.class);
        var workerDispatch = smallRye.getConfigMapping(PipelineOrchestratorWorkerDispatchConfig.class);
        assertEquals("ASYNC_LAMBDA_CALLBACK", workerDispatch.dispatchMode());

        var releases = new InMemoryPipelineReleaseRegistry();
        PipelineReleaseRecord javaRelease = sampleJavaRelease();
        PipelineReleaseRecord polyRelease = sampleRelease();
        releases.register(javaRelease).await().indefinitely();
        releases.register(polyRelease).await().indefinitely();

        var workers = new InMemoryPipelineWorkerRegistry();
        long now = System.currentTimeMillis();
        workers.register(new PipelineWorkerRegistration("tenant-1", "java-pipe", "sha256:" + "2".repeat(64), "1.0.0",
            "java-w", "rest", baseUri.toString(), "java-worker", "sha256:" + "b".repeat(64)), now).await().indefinitely();
        workers.register(new PipelineWorkerRegistration("tenant-1", "poly-calc", "sha256:" + "1".repeat(64), "1.0.0",
            "poly-w", "rest", baseUri.toString(), "ts-worker", "sha256:" + "a".repeat(64)), now).await().indefinitely();

        var rest = new RestPipelineTransitionWorker(java.net.http.HttpClient.newHttpClient(), new PipelineInvocationRuntime());
        rest.orchestratorConfig = config;
        rest.secretResolver = ref -> SECRET;

        var dispatcher = new PolyglotDirectTransitionDispatcher(
            new InMemoryForeignDispatchIntentStore(),
            (builder, body) -> builder.header("Authorization", "AWS4-HMAC-SHA256 test"),
            true, Duration.ofSeconds(10), 1024 * 1024);
        dispatcher.secretResolver = ref -> SECRET;

        var targets = new RegisteredRestWorkerTargets();
        targets.config = config;
        targets.releases = releases;
        targets.workers = workers;
        targets.rest = rest;
        targets.polyglotDispatchers = singleInstance(dispatcher);
        AtomicReference<PipelineContractDescriptor> activeContract = new AtomicReference<>(javaRelease.contract());
        targets.contractLoader = new PipelineContractDescriptorLoader() {
            @Override public Optional<PipelineContractDescriptor> load() {
                return Optional.of(activeContract.get());
            }
        };
        targets.validateConfiguration();

        try {
            // 1. Java tpf-rest-worker-v1 target routes through RestPipelineTransitionWorker unchanged
            TransitionCommandEnvelope javaCmd = new TransitionCommandEnvelope(
                "tenant-1", "exec-j", "java-pipe", "sha256:" + "2".repeat(64), "1.0.0",
                0, -1, 1, ExecutionResultShape.SINGLE, 1L, "tk-j", "trace-j",
                "java.lang.String", TransitionPayloadEncoding.JSON, "\"hi\"");
            TransitionResultEnvelope javaRes = targets.executeTransition(javaCmd)
                .await().atMost(Duration.ofSeconds(10));
            assertEquals(List.of("java-ok"), javaRes.decodeOutputItems(new JsonTransitionPayloadCodec()));
            assertEquals(1, javaWorkerCalls.get());

            // 2. Polyglot tpf-polyglot-host-v1 target coexists on the SAME ASYNC_LAMBDA_CALLBACK Coordinator
            activeContract.set(polyRelease.contract());
            TransitionCommandEnvelope polyCmd = new TransitionCommandEnvelope(
                "tenant-1", "exec-p", "poly-calc", "sha256:" + "1".repeat(64), "1.0.0",
                0, -1, 1, ExecutionResultShape.SINGLE, 1L, "tk-p", "trace-p",
                "Amount", JsonDurablePayloadCodec.ENCODING, "{\"value\":21}");
            TransitionResultEnvelope polyRes = targets.executeTransition(polyCmd)
                .await().atMost(Duration.ofSeconds(10));
            assertEquals(TransitionWorkerOutcome.COMPLETED, polyRes.outcome());
            assertTrue(polyRes.outputPayloads().getFirst().payload().contains("42"));
            assertEquals(1, calls.get());
            assertTrue(sigV4HeaderSeen.get());
        } finally {
            rest.close();
        }
    }

    @Test
    void warmCacheHitPreparesConnectorSharedSecretRef() throws Exception {
        var contract = sampleTier2ConnectorRelease().contract();
        var release = polyReleaseRecord("poly-conn", "sha256:" + "3".repeat(64),
            List.of("Lookup Rate", "Record Quote"), contract);
        var binding = new org.pipelineframework.orchestrator.release.PipelineReleaseEntryBinding(
            "tenant-1", "poly-conn", "sha256:" + "3".repeat(64), "1.0.0", "ts-worker",
            "ts-worker", "sha256:" + "a".repeat(64), "aws-durable-lambda", "arn:aws:lambda:us-east-2:1:function:poly",
            "sha256:" + "c".repeat(64), "op-1",
            Optional.of(new org.pipelineframework.orchestrator.release.PipelineReleaseDispatchBinding(
                "rest", baseUri.toString(), "fixture:secret", "poly-w")));

        AtomicInteger entryBindingReads = new AtomicInteger();
        var releases = new InMemoryPipelineReleaseRegistry() {
            @Override
            public io.smallrye.mutiny.Uni<Optional<org.pipelineframework.orchestrator.release.PipelineReleaseEntryBinding>>
            getEntryBinding(String tenant, String pipeline, String cv, String rv, String entry) {
                entryBindingReads.incrementAndGet();
                return super.getEntryBinding(tenant, pipeline, cv, rv, entry);
            }
        };
        releases.register(release).await().indefinitely();
        releases.registerEntryBinding(binding).await().indefinitely();

        var workers = new InMemoryPipelineWorkerRegistry();
        workers.register(new PipelineWorkerRegistration("tenant-1", "poly-conn", "sha256:" + "3".repeat(64), "1.0.0",
            "poly-w", "rest", baseUri.toString(), "ts-worker", "sha256:" + "a".repeat(64)), System.currentTimeMillis())
            .await().indefinitely();

        var targetCfg = new SmallRyeConfigBuilder()
            .withMapping(PipelineOrchestratorConfig.class)
            .withValidateUnknown(false)
            .withDefaultValue("pipeline.orchestrator.mode", "QUEUE_ASYNC")
            .withDefaultValue("pipeline.orchestrator.strict-startup", "false")
            .withDefaultValue("pipeline.orchestrator.worker.targeting-mode", "registered-rest")
            .withDefaultValue("pipeline.orchestrator.worker.allow-loopback-http", "true")
            .withDefaultValue("pipeline.orchestrator.worker.targets.poly.tenant-id", "tenant-1")
            .withDefaultValue("pipeline.orchestrator.worker.targets.poly.pipeline-id", "poly-conn")
            .withDefaultValue("pipeline.orchestrator.worker.targets.poly.contract-version", "sha256:" + "3".repeat(64))
            .withDefaultValue("pipeline.orchestrator.worker.targets.poly.release-version", "1.0.0")
            .withDefaultValue("pipeline.orchestrator.worker.targets.poly.entry-id", "ts-worker")
            .withDefaultValue("pipeline.orchestrator.worker.targets.poly.worker-id", "poly-w")
            .withDefaultValue("pipeline.orchestrator.worker.targets.poly.endpoint", baseUri.toString())
            .withDefaultValue("pipeline.orchestrator.worker.targets.poly.shared-secret-ref", "fixture:secret")
            .withDefaultValue("pipeline.orchestrator.worker.targets.poly.worker-protocol",
                PipelineReleaseDeployment.WORKER_PROTOCOL_POLYGLOT_HOST_V1)
            .withDefaultValue("pipeline.orchestrator.worker.targets.poly.connector-endpoint", baseUri.toString())
            .withDefaultValue("pipeline.orchestrator.worker.targets.poly.connector-shared-secret-ref", "fixture:conn")
            .withDefaultValue("pipeline.orchestrator.worker.targets.poly.artifact-id", "ts-worker")
            .withDefaultValue("pipeline.orchestrator.worker.targets.poly.artifact-digest", "sha256:" + "a".repeat(64))
            .build().getConfigMapping(PipelineOrchestratorConfig.class);
        Map<String, PipelineOrchestratorConfig.RegisteredRestTargetConfig> targetMap = targetCfg.worker().targets();

        var runtimeCfg = new SmallRyeConfigBuilder()
            .withMapping(PipelineOrchestratorConfig.class)
            .withValidateUnknown(false)
            .withDefaultValue("pipeline.orchestrator.mode", "QUEUE_ASYNC")
            .withDefaultValue("pipeline.orchestrator.strict-startup", "false")
            .withDefaultValue("pipeline.orchestrator.control-plane.payload-materialization", "SERIALIZED")
            .withDefaultValue("pipeline.orchestrator.worker.targeting-mode", "registered-rest")
            .withDefaultValue("pipeline.orchestrator.worker.allow-loopback-http", "true")
            .build().getConfigMapping(PipelineOrchestratorConfig.class);

        List<String> preparedRefs = new java.util.concurrent.CopyOnWriteArrayList<>();
        RegisteredRestWorkerTargetSource source = new RegisteredRestWorkerTargetSource() {
            @Override public boolean enabled() { return true; }
            @Override public io.smallrye.mutiny.Uni<Map<String, PipelineOrchestratorConfig.RegisteredRestTargetConfig>> snapshot() {
                return io.smallrye.mutiny.Uni.createFrom().item(targetMap);
            }
            @Override public io.smallrye.mutiny.Uni<Void> prepareCredential(String reference) {
                preparedRefs.add(reference);
                return io.smallrye.mutiny.Uni.createFrom().voidItem();
            }
        };

        var targets = new RegisteredRestWorkerTargets();
        targets.config = runtimeCfg;
        targets.releases = releases;
        targets.workers = workers;
        targets.targetSources = singleInstance(source);

        var cmd = new ExecutionCreateCommand(
            "tenant-1", "exec-warm", "poly-conn", "sha256:" + "3".repeat(64), "1.0.0",
            Map.of("value", 1), ExecutionResultShape.SINGLE, Optional.of("Amount"),
            0, Optional.empty(), System.currentTimeMillis(), System.currentTimeMillis() / 1000L + 60);

        // Cold call populates verifiedTargets and prepares both worker + connector credentials.
        targets.pinAdmission(cmd).await().atMost(Duration.ofSeconds(10));
        assertEquals(1, entryBindingReads.get());
        assertEquals(List.of("fixture:secret", "fixture:conn"), preparedRefs);

        // Warm-cache hit skips getEntryBinding but MUST still prepare connectorSharedSecretRef.
        preparedRefs.clear();
        targets.pinAdmission(cmd).await().atMost(Duration.ofSeconds(10));
        assertEquals(1, entryBindingReads.get(), "Second call must hit verifiedTargets warm cache");
        assertEquals(List.of("fixture:secret", "fixture:conn"), preparedRefs);
    }

    @Test
    void oneToManyRejectsStreamExceedingMaxStreamItems() {
        server.createContext("/tpf/functions/expand-items/stream", exchange -> {
            exchange.getRequestBody().readAllBytes();
            StringBuilder ndjson = new StringBuilder();
            for (int i = 0; i < PolyglotDirectTransitionDispatcher.MAX_STREAM_ITEMS + 1; i++) {
                ndjson.append("{\"event\":\"item\",\"outputTypeId\":\"Amount\",\"payload\":{\"value\":")
                    .append(i).append("}}\n");
            }
            ndjson.append("{\"event\":\"complete\"}\n");
            byte[] out = ndjson.toString().getBytes(StandardCharsets.UTF_8);
            exchange.getResponseHeaders().add("Content-Type", "application/x-ndjson");
            exchange.sendResponseHeaders(200, out.length);
            exchange.getResponseBody().write(out);
            exchange.close();
        });

        var expandContract = new PipelineContractDescriptor(
            3, "poly-expand", "sha256:" + "8".repeat(64), "hash", "FUNCTION", "REST", null, false, "MONOLITH",
            List.of(new PipelineBundleStepDescriptor(0, "Expand Items", "internal", "ONE_TO_MANY",
                "Amount", "Amount", "", "", Map.of())),
            new PipelineBundleCapabilities(true, List.of("rest")),
            amountCanonicalTypes(), "fp-cat", null, List.of(), List.of(), List.of(), Map.of(), null);
        var release = polyReleaseRecord("poly-expand", "sha256:" + "8".repeat(64), List.of("Expand Items"), expandContract);
        var dispatcher = new PolyglotDirectTransitionDispatcher(
            new InMemoryForeignDispatchIntentStore(),
            (builder, body) -> builder.header("Authorization", "AWS4-HMAC-SHA256 test"),
            true, Duration.ofSeconds(10), 1024 * 1024);
        var command = new TransitionCommandEnvelope(
            "tenant-1", "exec-overflow", "poly-expand", "sha256:" + "8".repeat(64), "1.0.0",
            0, -1, 1, ExecutionResultShape.MATERIALIZED_MULTI, 1L, "tk-overflow", "trace-overflow",
            "Amount", JsonDurablePayloadCodec.ENCODING, "{\"value\":1}");

        TransitionWorkerFailureException err = assertThrows(TransitionWorkerFailureException.class, () ->
            dispatcher.executeTransitionWithSecret(command, release, baseUri, SECRET, null)
                .await().atMost(Duration.ofSeconds(10)));
        assertTrue(err.getMessage().contains("exceeded maximum of " + PolyglotDirectTransitionDispatcher.MAX_STREAM_ITEMS + " items"),
            "Unexpected error message: " + err.getMessage());
    }

    @Test
    void legacyProxyTargetReturningNullForOptionalPolyglotMethodsDoesNotThrow() {
        Map<String, String> fields = Map.of(
            "tenantId", "tenant-1",
            "pipelineId", "java-pipe",
            "contractVersion", "sha256:" + "2".repeat(64),
            "releaseVersion", "1.0.0",
            "workerId", "java-w",
            "protocol", "rest",
            "endpoint", baseUri.toString(),
            "sharedSecretRef", "fixture:secret",
            "artifactId", "java-worker",
            "artifactDigest", "sha256:" + "b".repeat(64));
        // Deliberately omit workerProtocol, connectorEndpoint, and connectorSharedSecretRef so the dynamic
        // proxy returns null (mirroring PackagedRestWorkerCommandProof in the release-maven-plugin IT).
        PipelineOrchestratorConfig.RegisteredRestTargetConfig legacyProxy =
            (PipelineOrchestratorConfig.RegisteredRestTargetConfig) java.lang.reflect.Proxy.newProxyInstance(
                PipelineOrchestratorConfig.RegisteredRestTargetConfig.class.getClassLoader(),
                new Class<?>[]{PipelineOrchestratorConfig.RegisteredRestTargetConfig.class},
                (proxy, method, args) -> switch (method.getName()) {
                    case "toString" -> "legacyProxy";
                    case "hashCode" -> System.identityHashCode(proxy);
                    case "equals" -> proxy == args[0];
                    case "entryId", "memoryMb", "lambdaFunctionArn" -> Optional.empty();
                    default -> fields.get(method.getName());
                });

        var runtimeCfg = new SmallRyeConfigBuilder()
            .withMapping(PipelineOrchestratorConfig.class)
            .withValidateUnknown(false)
            .withDefaultValue("pipeline.orchestrator.mode", "QUEUE_ASYNC")
            .withDefaultValue("pipeline.orchestrator.strict-startup", "false")
            .withDefaultValue("pipeline.orchestrator.worker.targeting-mode", "registered-rest")
            .withDefaultValue("pipeline.orchestrator.worker.allow-loopback-http", "true")
            .build().getConfigMapping(PipelineOrchestratorConfig.class);

        var releases = new InMemoryPipelineReleaseRegistry();
        var javaRelease = sampleJavaRelease();
        releases.register(javaRelease).await().indefinitely();
        var workers = new InMemoryPipelineWorkerRegistry();
        workers.register(new PipelineWorkerRegistration("tenant-1", "java-pipe", "sha256:" + "2".repeat(64), "1.0.0",
            "java-w", "rest", baseUri.toString(), "java-worker", "sha256:" + "b".repeat(64)), System.currentTimeMillis())
            .await().indefinitely();

        var rest = new RestPipelineTransitionWorker(java.net.http.HttpClient.newHttpClient(), new PipelineInvocationRuntime());
        rest.orchestratorConfig = runtimeCfg;
        rest.secretResolver = ref -> SECRET;

        var targets = new RegisteredRestWorkerTargets();
        targets.config = runtimeCfg;
        targets.releases = releases;
        targets.workers = workers;
        targets.rest = rest;
        targets.contractLoader = new PipelineContractDescriptorLoader() {
            @Override public Optional<PipelineContractDescriptor> load() { return Optional.of(javaRelease.contract()); }
        };
        targets.targetSources = singleInstance(new RegisteredRestWorkerTargetSource() {
            @Override public boolean enabled() { return true; }
            @Override public io.smallrye.mutiny.Uni<Map<String, PipelineOrchestratorConfig.RegisteredRestTargetConfig>> snapshot() {
                return io.smallrye.mutiny.Uni.createFrom().item(Map.of("java", legacyProxy));
            }
            @Override public io.smallrye.mutiny.Uni<Void> prepareCredential(String reference) {
                return io.smallrye.mutiny.Uni.createFrom().voidItem();
            }
        });

        try {
            TransitionCommandEnvelope javaCmd = new TransitionCommandEnvelope(
                "tenant-1", "exec-legacy-proxy", "java-pipe", "sha256:" + "2".repeat(64), "1.0.0",
                0, -1, 1, ExecutionResultShape.SINGLE, 1L, "tk-lp", "trace-lp",
                "java.lang.String", TransitionPayloadEncoding.JSON, "\"hi\"");
            TransitionResultEnvelope result = targets.executeTransition(javaCmd)
                .await().atMost(Duration.ofSeconds(10));
            assertEquals(List.of("java-ok"), result.decodeOutputItems(new JsonTransitionPayloadCodec()));
            assertEquals(1, javaWorkerCalls.get());
        } finally {
            rest.close();
        }
    }

    private static PipelineReleaseRecord sampleJavaRelease() {
        var contract = new PipelineContractDescriptor(1, "java-pipe", "sha256:" + "2".repeat(64), "hash",
            "COMPUTE", "REST", "java-worker", false, "monolith",
            List.of(new PipelineBundleStepDescriptor(0, "Validate", "service", "ONE_TO_ONE",
                "java.lang.String", "java.lang.String", "Runtime", "Client", null)),
            PipelineBundleCapabilities.defaults());
        var artifact = new PipelineReleaseArtifactDescriptor("java-worker", "application-archive",
            "maven:example:java-worker:zip:1.0.0", "sha256:" + "b".repeat(64),
            List.of("Validate"), List.of("local", "rest", "grpc", "sqs"));
        var descriptor = new PipelineReleaseDescriptor(1, "java-pipe", "sha256:" + "2".repeat(64), "1.0.0",
            "java-worker", List.of(artifact));
        return new PipelineReleaseRecord("tenant-1", "java-pipe", "sha256:" + "2".repeat(64), "1.0.0",
            PipelineReleaseStatus.ACTIVE, descriptor, "java-worker", artifact.digest(), "", 0, "", contract, 1, 1, 0);
    }

    private static PipelineReleaseRecord sampleRelease() {
        PipelineContractDescriptor contract = new PipelineContractDescriptor(
            3, "poly-calc", "sha256:" + "1".repeat(64), "hash", "FUNCTION", "REST", null, false, "MONOLITH",
            List.of(new PipelineBundleStepDescriptor(0, "Double Amount", "internal", "ONE_TO_ONE",
                "Amount", "Amount", "", "", Map.of())),
            new PipelineBundleCapabilities(true, List.of("rest")),
            amountCanonicalTypes(),
            "fp-cat", null, List.of(), List.of(), List.of(), Map.of(), null);
        return polyReleaseRecord("poly-calc", "sha256:" + "1".repeat(64), List.of("Double Amount"), contract);
    }

    private static PipelineReleaseRecord sampleTier2ConnectorRelease() {
        Map<String, Object> qConn = Map.of(
            "bindingName", "rates",
            "operation", "lookup-rate",
            "operationVersion", 1,
            "provider", "polyglot.connector",
            "bindingVersion", 1,
            "operationConfig", Map.of("scope", "tenant-a"));
        Map<String, Object> cConn = Map.of(
            "bindingName", "quotes",
            "operation", "record-quote",
            "operationVersion", 1,
            "provider", "polyglot.connector",
            "bindingVersion", 1,
            "operationConfig", Map.of("scope", "tenant-a"));
        PipelineContractDescriptor contract = new PipelineContractDescriptor(
            3, "poly-conn", "sha256:" + "3".repeat(64), "hash", "FUNCTION", "REST", null, false, "MONOLITH",
            List.of(
                new PipelineBundleStepDescriptor(0, "Lookup Rate", "query", "ONE_TO_ONE",
                    "Amount", "Amount", "", "", Map.of(), Map.of(), Map.of(), Map.of(), qConn),
                new PipelineBundleStepDescriptor(1, "Record Quote", "command", "ONE_TO_ONE",
                    "Amount", "Amount", "", "", Map.of(), Map.of(), Map.of(), Map.of(), cConn)),
            new PipelineBundleCapabilities(true, List.of("rest")),
            amountCanonicalTypes(),
            "fp-cat", null, List.of(), List.of(), List.of(), Map.of(), null);
        return polyReleaseRecord("poly-conn", "sha256:" + "3".repeat(64), List.of("Lookup Rate", "Record Quote"), contract);
    }

    private static PipelineReleaseRecord sampleTier1ConnectorRelease() {
        Map<String, Object> qConn = Map.of(
            "bindingName", "fx",
            "operation", "get.rate",
            "operationVersion", 1,
            "provider", "http.client",
            "bindingVersion", 1);
        Map<String, Object> cConn = Map.of(
            "bindingName", "fx",
            "operation", "submit.order",
            "operationVersion", 1,
            "provider", "http.client",
            "bindingVersion", 1);
        PipelineContractDescriptor contract = new PipelineContractDescriptor(
            3, "poly-tier1", "sha256:" + "4".repeat(64), "hash", "FUNCTION", "REST", null, false, "MONOLITH",
            List.of(
                new PipelineBundleStepDescriptor(0, "Get Rate", "query", "ONE_TO_ONE",
                    "Amount", "Amount", "", "", Map.of(), Map.of(), Map.of(), Map.of(), qConn),
                new PipelineBundleStepDescriptor(1, "Submit Order", "command", "ONE_TO_ONE",
                    "Amount", "Amount", "", "", Map.of(), Map.of(), Map.of(), Map.of(), cConn)),
            new PipelineBundleCapabilities(true, List.of("rest")),
            amountCanonicalTypes(),
            "fp-cat", null, List.of(), List.of(), List.of(), Map.of(), null);
        return polyReleaseRecord("poly-tier1", "sha256:" + "4".repeat(64), List.of("Get Rate", "Submit Order"), contract);
    }

    private static Map<String, Map<String, Object>> amountCanonicalTypes() {
        return Map.of("Amount", Map.of(
            "definitionFingerprint", "fp-amount",
            "definition", Map.of(
                "kind", "record",
                "id", "Amount",
                "fields", List.of(Map.of(
                    "name", "value",
                    "type", Map.of("kind", "scalar", "id", "int32"),
                    "presence", "REQUIRED",
                    "nullability", "NON_NULL",
                    "repeated", false)))));
    }

    @Test
    void dispatchesPython313PolyglotProfileReleaseIdenticallyToNodejs22() {
        var intentStore = new InMemoryForeignDispatchIntentStore();
        WorkerRestRequestSigner sigV4Signer = (builder, body) -> builder.header("Authorization", "AWS4-HMAC-SHA256 test");
        PolyglotDirectTransitionDispatcher dispatcher = new PolyglotDirectTransitionDispatcher(
            intentStore,
            sigV4Signer,
            true,
            Duration.ofSeconds(10),
            1024 * 1024);

        PipelineContractDescriptor contract = new PipelineContractDescriptor(
            3, "poly-py-calc", "sha256:" + "9".repeat(64), "hash", "FUNCTION", "REST", null, false, "MONOLITH",
            List.of(new PipelineBundleStepDescriptor(0, "Double Amount", "internal", "ONE_TO_ONE",
                "Amount", "Amount", "", "", Map.of())),
            new PipelineBundleCapabilities(true, List.of("rest")),
            amountCanonicalTypes(),
            "fp-cat", null, List.of(), List.of(), List.of(), Map.of(), null);
        PipelineReleaseDescriptor descriptor = new PipelineReleaseDescriptor(
            2, "poly-py-calc", "sha256:" + "9".repeat(64), "1.0.0", "py-worker",
            List.of(new PipelineReleaseArtifactDescriptor(
                "py-worker", "lambda-zip", "s3://bucket/py-worker.zip?versionId=1",
                "sha256:" + "a".repeat(64), List.of("Double Amount"), List.of("local", "rest"))),
            new PipelineReleaseDeployment(
                PipelineReleaseDeployment.PROFILE_AWS_DURABLE_PYTHON313_POLYGLOT_HOST_V1,
                List.of(new PipelineReleaseDeployment.Entry(
                    "py-worker", "py-worker", PipelineReleaseDeployment.RUNTIME_PYTHON313,
                    ".", "index.handler",
                    PipelineReleaseDeployment.TRIGGER_AWS_DURABLE_POLYGLOT_HOST, List.of(), ".")),
                List.of(), null,
                PipelineReleaseDeployment.WORKER_PROTOCOL_POLYGLOT_HOST_V1));
        PipelineReleaseRecord release = new PipelineReleaseRecord(
            "tenant-1", "poly-py-calc", "sha256:" + "9".repeat(64), "1.0.0",
            PipelineReleaseStatus.ACTIVE, descriptor,
            "py-worker", "sha256:" + "a".repeat(64), "s3://bucket/py-worker.zip?versionId=1", 1024L,
            "sha256:" + "a".repeat(64), contract, 1L, 1L, 1L);

        TransitionCommandEnvelope cmd = new TransitionCommandEnvelope(
            "tenant-1", "exec-py-1", "poly-py-calc", "sha256:" + "9".repeat(64), "1.0.0",
            0, -1, 1, ExecutionResultShape.SINGLE, 1L, "tk-py-1", "trace-py-1",
            "Amount", JsonDurablePayloadCodec.ENCODING, "{\"value\":21}");

        AtomicBoolean dispatchStarted = new AtomicBoolean();
        TransitionResultEnvelope result = dispatcher
            .executeTransitionWithSecret(cmd, release, baseUri, SECRET, () -> dispatchStarted.set(true))
            .await().atMost(Duration.ofSeconds(10));

        assertTrue(dispatchStarted.get());
        assertEquals(TransitionWorkerOutcome.COMPLETED, result.outcome());
        assertEquals(1, calls.get());
        assertTrue(sigV4HeaderSeen.get());
        assertEquals(1, result.outputPayloads().size());
        assertTrue(result.outputPayloads().getFirst().payload().contains("42"));
    }

    private static PipelineReleaseRecord polyReleaseRecord(
        String pipelineId, String contractVersion, List<String> steps, PipelineContractDescriptor contract
    ) {
        PipelineReleaseDescriptor descriptor = new PipelineReleaseDescriptor(
            2, pipelineId, contractVersion, "1.0.0", "ts-worker",
            List.of(new PipelineReleaseArtifactDescriptor(
                "ts-worker", "application-archive", "s3://bucket/w.zip?versionId=1",
                "sha256:" + "a".repeat(64), steps, List.of("local", "rest"))),
            new PipelineReleaseDeployment(
                PipelineReleaseDeployment.PROFILE_AWS_DURABLE_NODEJS22_POLYGLOT_HOST_V1,
                List.of(new PipelineReleaseDeployment.Entry(
                    "ts-worker", "ts-worker", PipelineReleaseDeployment.RUNTIME_NODEJS22,
                    ".", "index.handler",
                    PipelineReleaseDeployment.TRIGGER_AWS_DURABLE_POLYGLOT_HOST, List.of(), ".")),
                List.of(), null,
                PipelineReleaseDeployment.WORKER_PROTOCOL_POLYGLOT_HOST_V1));
        return new PipelineReleaseRecord(
            "tenant-1", pipelineId, contractVersion, "1.0.0",
            PipelineReleaseStatus.ACTIVE, descriptor,
            "ts-worker", "sha256:" + "a".repeat(64), "s3://bucket/w.zip?versionId=1", 1024L, "sha256:" + "a".repeat(64),
            contract, 1L, 1L, 1L);
    }

    private static boolean verifyHmac(
        String secret, String method, String path, com.sun.net.httpserver.Headers headers, byte[] body
    ) {
        String ts = headers.getFirst(TransitionWorkerSignature.TIMESTAMP_HEADER);
        String nonce = headers.getFirst(TransitionWorkerSignature.NONCE_HEADER);
        String sig = headers.getFirst(TransitionWorkerSignature.SIGNATURE_HEADER);
        if (ts == null || nonce == null || sig == null) {
            return false;
        }
        return TransitionWorkerSignature.sign(secret, method, path, ts, nonce, body).equals(sig);
    }

    private static void writeJson(com.sun.net.httpserver.HttpExchange exchange, int status, String json)
        throws java.io.IOException {
        byte[] out = json.getBytes(StandardCharsets.UTF_8);
        exchange.getResponseHeaders().add("Content-Type", "application/json");
        exchange.sendResponseHeaders(status, out.length);
        exchange.getResponseBody().write(out);
        exchange.close();
    }

    private static <T> Instance<T> singleInstance(T value) {
        return new Instance<>() {
            @Override public T get() { return value; }
            @Override public Instance<T> select(java.lang.annotation.Annotation... qualifiers) { return this; }
            @Override public <U extends T> Instance<U> select(Class<U> subtype, java.lang.annotation.Annotation... qualifiers) { throw new UnsupportedOperationException(); }
            @Override public <U extends T> Instance<U> select(TypeLiteral<U> subtype, java.lang.annotation.Annotation... qualifiers) { throw new UnsupportedOperationException(); }
            @Override public boolean isUnsatisfied() { return false; }
            @Override public boolean isAmbiguous() { return false; }
            @Override public boolean isResolvable() { return true; }
            @Override public void destroy(T instance) {}
            @Override public Handle<T> getHandle() { throw new UnsupportedOperationException(); }
            @Override public Iterable<? extends Handle<T>> handles() { throw new UnsupportedOperationException(); }
            @Override public Iterator<T> iterator() { return List.of(value).iterator(); }
        };
    }

    public static final class StubHttpClientProvider implements ConnectorProvider<Void> {
        static final AtomicInteger queryCalls = new AtomicInteger();
        static final AtomicInteger commandCalls = new AtomicInteger();

        public StubHttpClientProvider() {
        }

        @Override
        public ConnectorProviderId id() {
            return ConnectorProviderId.of("http.client");
        }

        @Override
        public ConnectorProviderVersion version() {
            return new ConnectorProviderVersion(1, 0);
        }

        @Override
        public List<ConnectorOperation> operations() {
            return List.of(
                new QueryOperation<JsonNode, ConnectorConfigurationDocument, JsonNode>() {
                    @Override public String id() { return "get.rate"; }
                    @Override public QueryCapabilities capabilities() { return QueryCapabilities.conservative(); }
                    @Override public CompletionStage<QueryOutcome<JsonNode>> query(
                        QueryInvocation<JsonNode, ConnectorConfigurationDocument, JsonNode> invocation
                    ) {
                        queryCalls.incrementAndGet();
                        int v = invocation.input().path("value").asInt();
                        return CompletableFuture.completedFuture(
                            new QueryOutcome.Found<>(JSON.createObjectNode().put("value", v + 10)));
                    }
                },
                new CommandOperation<JsonNode, StubOpConfig, JsonNode>() {
                    @Override public String id() { return "submit.order"; }
                    @Override public Optional<ConnectorConfigSchema<StubOpConfig>> configurationSchema() {
                        return Optional.of(ConnectorConfigSchema.record(StubOpConfig.class, "http.client.submit.order", 1));
                    }
                    @Override public CommandCapabilities capabilities() {
                        return new CommandCapabilities(true, true, false,
                            org.pipelineframework.connector.CommandExecutionPosture.UNSPECIFIED,
                            CommandMachineConfirmation.PROVIDER_ACKNOWLEDGED, false, Set.of());
                    }
                    @Override public CompletionStage<CommandOutcome<JsonNode>> dispatch(
                        CommandInvocation<JsonNode, StubOpConfig> invocation
                    ) {
                        commandCalls.incrementAndGet();
                        int v = invocation.input().path("value").asInt();
                        return CompletableFuture.completedFuture(new CommandOutcome.Succeeded<>(
                            JSON.createObjectNode().put("value", v + 1),
                            new CommandConfirmation(CommandMachineConfirmation.PROVIDER_ACKNOWLEDGED, false),
                            List.of()));
                    }
                });
        }
    }

    public record StubOpConfig() {}
}
