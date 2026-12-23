package org.pipelineframework.command;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

import java.io.IOException;
import java.math.BigDecimal;
import java.net.InetSocketAddress;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import com.sun.net.httpserver.HttpServer;
import io.smallrye.mutiny.Uni;
import jakarta.ws.rs.core.Response;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.pipelineframework.config.pipeline.PipelineJson;
import org.pipelineframework.connector.*;
import org.pipelineframework.execution.PipelineExecutionContext;
import org.pipelineframework.orchestrator.*;
import software.amazon.awssdk.services.dynamodb.DynamoDbClient;
import software.amazon.awssdk.services.dynamodb.model.*;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.node.JsonNodeFactory;
import tools.jackson.databind.node.ObjectNode;

/**
 * Full {@link CommandEffectStore} parity, concurrency, recovery, security, multi-tenant isolation,
 * and Lock 4 payload-bound proof for {@link RestCommandEffectStore} ↔ {@link RestCommandEffectResource}
 * ↔ {@link DynamoCoordinatorCommandEffectBackend} over signed HTTP.
 */
class RestCommandEffectStoreParityTest {
    private static final String TABLE = "tpf-r4-ohio-command-effects";
    private static final String TENANT_A = "tenant-alpha";
    private static final String TENANT_B = "tenant-beta";
    private static final String PIPELINE_A = "org.example.alpha";
    private static final String PIPELINE_B = "org.example.beta";
    private static final String CONTRACT = "sha256:contract-v1";
    private static final String RELEASE = "1.0.0";
    private static final String WORKER_A = "worker-alpha-1";
    private static final String WORKER_B = "worker-beta-1";
    private static final String ENTRY_A = "entry-alpha";
    private static final String ENTRY_B = "entry-beta";
    private static final String SECRET_REF_A = "ssm:worker-alpha-secret";
    private static final String SECRET_REF_B = "ssm:worker-beta-secret";
    private static final String SECRET_A = "worker-alpha-super-secret-value-32chars";
    private static final String SECRET_B = "worker-beta-super-secret-value-32chars";
    private static final Duration TIMEOUT = Duration.ofSeconds(10);

    private InMemoryConditionalDynamoTable dynamo;
    private RestCommandEffectResource resource;
    private RestCommandEffectClient client;
    private RestCommandEffectStore storeA;
    private RestCommandEffectStore storeB;
    private PipelineOrchestratorConfig config;
    private PipelineOrchestratorBudgetsConfig budgetsConfig;
    private ControlPlaneSecretResolver secrets;
    private HttpServer server;
    private ExecutorService serverExecutor;
    private HttpClient rawHttp;
    private URI origin;
    private final AtomicInteger maxPayloadBytes = new AtomicInteger(65_536);
    private final AtomicBoolean failDynamoNext = new AtomicBoolean(false);
    private final AtomicInteger dynamoCalls = new AtomicInteger(0);

    public record PaymentCommandInput(String orderId, BigDecimal amount, String currency) {}
    public record PaymentCommandOutput(String receiptId, BigDecimal settledAmount) {}

    @BeforeEach
    void setUp() throws Exception {
        dynamo = new InMemoryConditionalDynamoTable(dynamoCalls, failDynamoNext);
        config = mock(PipelineOrchestratorConfig.class);
        var workerCfg = mock(PipelineOrchestratorConfig.WorkerConfig.class);
        var restCfg = mock(PipelineOrchestratorConfig.RestWorkerConfig.class);
        when(config.mode()).thenReturn(OrchestratorMode.QUEUE_ASYNC);
        when(config.worker()).thenReturn(workerCfg);
        when(config.workerRest()).thenReturn(restCfg);
        when(workerCfg.targetingMode()).thenReturn("registered-rest");
        when(workerCfg.allowLoopbackHttp()).thenReturn(true);
        when(restCfg.signatureTolerance()).thenReturn(Duration.ofMinutes(1));
        when(restCfg.connectTimeout()).thenReturn(Duration.ofSeconds(2));
        when(restCfg.requestTimeout()).thenReturn(Duration.ofSeconds(5));

        budgetsConfig = mock(PipelineOrchestratorBudgetsConfig.class);
        when(budgetsConfig.maxTransitionPayloadBytes()).thenAnswer(inv -> maxPayloadBytes.get());

        secrets = mock(ControlPlaneSecretResolver.class);
        when(secrets.resolve(SECRET_REF_A)).thenReturn(SECRET_A);
        when(secrets.resolve(SECRET_REF_B)).thenReturn(SECRET_B);

        var targets = mock(RegisteredRestWorkerTargets.class);
        when(targets.commandEffectAuthority(anyString(), anyString(), anyBoolean())).thenAnswer(inv -> {
            String workerId = inv.getArgument(0);
            String entryId = inv.getArgument(1);
            if (WORKER_A.equals(workerId) && ENTRY_A.equals(entryId)) {
                return Uni.createFrom().item(new RegisteredRestWorkerTargets.AuthenticatedCommandWorker(
                    TENANT_A, PIPELINE_A, CONTRACT, RELEASE, WORKER_A, ENTRY_A, SECRET_REF_A));
            }
            if (WORKER_B.equals(workerId) && ENTRY_B.equals(entryId)) {
                return Uni.createFrom().item(new RegisteredRestWorkerTargets.AuthenticatedCommandWorker(
                    TENANT_B, PIPELINE_B, CONTRACT, RELEASE, WORKER_B, ENTRY_B, SECRET_REF_B));
            }
            return Uni.createFrom().failure(new IllegalStateException("Unbound worker"));
        });

        resource = new RestCommandEffectResource(
            config,
            budgetsConfig,
            targets,
            secrets,
            new DynamoCoordinatorCommandEffectBackend(dynamo.client(), TABLE));

        server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        ClassLoader loader = Thread.currentThread().getContextClassLoader();
        serverExecutor = Executors.newFixedThreadPool(4, task -> new Thread(() -> {
            var prior = Thread.currentThread().getContextClassLoader();
            Thread.currentThread().setContextClassLoader(loader);
            try {
                task.run();
            } finally {
                Thread.currentThread().setContextClassLoader(prior);
            }
        }, "command-effect-http"));
        server.setExecutor(serverExecutor);
        server.createContext(RestCommandEffectProtocol.ROOT, exchange -> {
            var headers = exchange.getRequestHeaders();
            byte[] body = exchange.getRequestBody().readAllBytes();
            String ts = headers.getFirst(TransitionWorkerSignature.TIMESTAMP_HEADER);
            String nonce = headers.getFirst(TransitionWorkerSignature.NONCE_HEADER);
            String sig = headers.getFirst(TransitionWorkerSignature.SIGNATURE_HEADER);
            Uni<Response> pending = switch (exchange.getRequestURI().getPath()) {
                case RestCommandEffectProtocol.FIND_PATH -> resource.find(ts, nonce, sig, body);
                case RestCommandEffectProtocol.CREATE_PENDING_PATH -> resource.createPending(ts, nonce, sig, body);
                case RestCommandEffectProtocol.CREATE_ATTEMPT_PATH -> resource.createAttempt(ts, nonce, sig, body);
                case RestCommandEffectProtocol.CLAIM_PENDING_DISPATCH_PATH -> resource.claimPendingDispatch(ts, nonce, sig, body);
                case RestCommandEffectProtocol.RECONCILE_SUCCEEDED_PATH -> resource.reconcileSucceeded(ts, nonce, sig, body);
                case RestCommandEffectProtocol.MARK_DISPATCHING_PATH -> resource.markDispatching(ts, nonce, sig, body);
                case RestCommandEffectProtocol.MARK_SUCCEEDED_PATH -> resource.markSucceeded(ts, nonce, sig, body);
                case RestCommandEffectProtocol.MARK_OUTCOME_PATH -> resource.markOutcome(ts, nonce, sig, body);
                default -> Uni.createFrom().item(Response.status(Response.Status.NOT_FOUND).build());
            };
            try (Response response = pending.await().atMost(TIMEOUT)) {
                byte[] entityBytes = response.getEntity() == null
                    ? new byte[0]
                    : PipelineJson.mapper().writeValueAsBytes(response.getEntity());
                exchange.getResponseHeaders().set("Content-Type", "application/json");
                exchange.sendResponseHeaders(response.getStatus(), entityBytes.length == 0 ? -1 : entityBytes.length);
                if (entityBytes.length > 0) {
                    exchange.getResponseBody().write(entityBytes);
                }
            } finally {
                exchange.close();
            }
        });
        server.start();
        origin = URI.create("http://127.0.0.1:" + server.getAddress().getPort());
        client = new RestCommandEffectClient(config, secrets, null);
        storeA = new RestCommandEffectStore(origin, SECRET_REF_A, WORKER_A, ENTRY_A, client);
        storeB = new RestCommandEffectStore(origin, SECRET_REF_B, WORKER_B, ENTRY_B, client);
        rawHttp = HttpClient.newBuilder().followRedirects(HttpClient.Redirect.NEVER).build();
    }

    @AfterEach
    void tearDown() {
        if (server != null) server.stop(0);
        if (serverExecutor != null) serverExecutor.shutdownNow();
        if (client != null) client.close();
        if (rawHttp != null) rawHttp.close();
    }

    @Test
    void fullCommandEffectLifecycleAndPersistedSnapshotV3Parity() {
        assertTrue(storeA.supportsRecovery());
        assertTrue(storeA.supportsRetryAttempts());
        assertTrue(storeA.supportsAttempt(CommandAttemptPurpose.RETRY));
        assertTrue(storeA.supportsAttempt(CommandAttemptPurpose.REISSUE));
        assertTrue(storeA.supportsNativeOutcomeSnapshots());
        assertEquals("coordinator", storeA.providerName());
        assertEquals("", storeA.tableName());

        // 1. Find miss returns empty.
        assertTrue(storeA.find(TENANT_A, "cmd-pay-1").await().atMost(TIMEOUT).isEmpty());

        // 2. Bound createPending + strict single-winner claimPendingDispatch + markSucceeded with snapshot.
        var input = new PaymentCommandInput("ord-1", new BigDecimal("12345678901234567890.123456789"), "USD");
        var req = request(TENANT_A, PIPELINE_A, "exec-1", "cmd-pay-1", "occ-1", "att-1", input);
        var binding = recoveryBinding(req, input);

        CommandEffectRecord created = storeA.createPending(req, binding, 1_000L).await().atMost(TIMEOUT);
        assertEquals(CommandEffectStatus.PENDING, created.status());
        assertEquals(input, created.input());
        assertEquals(Optional.of(binding), created.currentAttempt().recoveryBinding());

        // Duplicate createPending fails with CommandEffectConflictException (HTTP 409).
        assertThrows(CommandEffectConflictException.class,
            () -> storeA.createPending(req, binding, 1_001L).await().atMost(TIMEOUT));

        // Single-winner claimPendingDispatch succeeds once; repeated claim fails with 409 conflict.
        CommandEffectRecord claimed = storeA.claimPendingDispatch(binding, 1_100L).await().atMost(TIMEOUT);
        assertEquals(CommandEffectStatus.DISPATCHING, claimed.status());
        assertThrows(CommandEffectConflictException.class,
            () -> storeA.claimPendingDispatch(binding, 1_101L).await().atMost(TIMEOUT));

        // Mark FAILED_RETRYABLE preserving exact errorClass/errorMessage without Coordinator loading exception class.
        var ioFailure = new IOException("provider-timeout-504");
        CommandEffectRecord failed = storeA.markFailed(TENANT_A, "cmd-pay-1", "att-1", ioFailure, 1_200L)
            .await().atMost(TIMEOUT);
        assertEquals(CommandEffectStatus.FAILED_RETRYABLE, failed.status());
        assertEquals(IOException.class.getName(), failed.errorClass());
        assertEquals("provider-timeout-504", failed.errorMessage());

        // 3. Deliberate RETRY attempt with new binding -> claim -> markSucceeded with CommandOutcomeSnapshot.
        var retryReq = request(TENANT_A, PIPELINE_A, "exec-1", "cmd-pay-1", "occ-1", "att-2", input);
        var retryBinding = recoveryBinding(retryReq, input);
        CommandEffectRecord retried = storeA.createAttempt(
            retryReq, CommandAttemptAdmission.retry(), retryBinding, 1_300L).await().atMost(TIMEOUT);
        assertEquals(2, retried.attempts().size());
        assertEquals(CommandAttemptPurpose.RETRY, retried.currentAttempt().purpose());
        assertEquals(CommandEffectStatus.PENDING, retried.status());

        storeA.claimPendingDispatch(retryBinding, 1_350L).await().atMost(TIMEOUT);
        var output = new PaymentCommandOutput("rcpt-999", new BigDecimal("12345678901234567890.123456789"));
        var outcome = outcomeSnapshot(CommandEffectStatus.SUCCEEDED, "settled");
        CommandEffectRecord succeeded = storeA.markSucceeded(TENANT_A, "cmd-pay-1", "att-2", output, outcome, 1_400L)
            .await().atMost(TIMEOUT);
        assertEquals(CommandEffectStatus.SUCCEEDED, succeeded.status());
        assertEquals(output, succeeded.output());
        assertEquals(Optional.of(outcome), succeeded.outcome());

        // 4. Direct DynamoCommandEffectStore reads the EXACT PersistedSnapshotV3 row written by Coordinator!
        var directDynamo = new DynamoCommandEffectStore(dynamo.client(), TABLE);
        CommandEffectRecord directRead = directDynamo.find(TENANT_A, "cmd-pay-1")
            .await().atMost(TIMEOUT).orElseThrow();
        assertEquals(succeeded, directRead);

        // 5. Deliberate REISSUE attempt appends occurrence 2 cleanly.
        var reissueReq = request(TENANT_A, PIPELINE_A, "exec-2", "cmd-pay-1", "occ-2", "att-3", input);
        var reissueBinding = recoveryBinding(reissueReq, input);
        CommandEffectRecord reissued = storeA.createAttempt(
            reissueReq, CommandAttemptAdmission.reissue("operator-approved"), reissueBinding, 1_500L)
            .await().atMost(TIMEOUT);
        assertEquals(3, reissued.attempts().size());
        assertEquals(CommandAttemptPurpose.REISSUE, reissued.currentAttempt().purpose());
        assertEquals("occ-2", reissued.currentAttempt().occurrenceId());
        assertEquals(Optional.of("operator-approved"), reissued.currentAttempt().reason());
    }

    @Test
    void reconcilesAmbiguousDispatchAndPreservesExactJsonNumericDigests() {
        ObjectNode exactNode = JsonNodeFactory.instance.objectNode();
        exactNode.put("precise", new BigDecimal("123456789012345678901234567.89"));
        exactNode.put("negZero", -0.0d);
        exactNode.put("sci", 1.0E7d);

        var descriptor = new CommandDescriptor(
            "PayStep", "native-binding:pay/charge", JsonNode.class.getName(), JsonNode.class.getName(),
            "test-gen", CommandDuplicatePolicy.RETURN_RECORDED, Map.of());
        var ctx = new PipelineExecutionContext(TENANT_A, "exec-rec-1", PIPELINE_A, CONTRACT, RELEASE, 0,
            Optional.empty(), Optional.empty());
        var req = new CommandRequest<JsonNode>(descriptor, "cmd-ambig-1", "occ-a1", "att-a1", exactNode, ctx, Map.of());
        var codec = new CommandEffectRecordCodec();
        var opId = new ConnectorOperationIdentity(new ConnectorProviderId("pay.provider"), "charge", ConnectorOperationKind.COMMAND, 1);
        var cfg = new ConnectorConfigurationSnapshot("pay.cfg", 1, "b".repeat(64), List.of());
        var binding = new CommandRecoveryBinding(
            TENANT_A, "cmd-ambig-1", "occ-a1", "att-a1", "exec-rec-1", PIPELINE_A, CONTRACT, RELEASE, "PayStep",
            opId, 1, new ConnectorBindingName("pay"), JsonNode.class.getName(), JsonNode.class.getName(),
            codec.digest(exactNode, JsonNode.class.getName()), cfg, new CommandRecoveryTarget("pay.target", cfg));

        storeA.createPending(req, binding, 2_000L).await().atMost(TIMEOUT);
        storeA.claimPendingDispatch(binding, 2_100L).await().atMost(TIMEOUT);

        var ambiguousOutcome = new CommandOutcomeSnapshot(
            opId, 1, cfg, CommandEffectStatus.AMBIGUOUS, "network-reset", Set.of(),
            CommandMachineConfirmation.NONE, false, List.of());
        CommandEffectRecord ambiguous = storeA.markOutcome(
            TENANT_A, "cmd-ambig-1", "att-a1", CommandEffectStatus.AMBIGUOUS,
            new IllegalStateException("socket closed"), ambiguousOutcome, 2_200L).await().atMost(TIMEOUT);
        assertEquals(CommandEffectStatus.AMBIGUOUS, ambiguous.status());

        // Stale expectedStatus (DISPATCHING instead of AMBIGUOUS) fails with 409 conflict.
        var settledOutcome = new CommandOutcomeSnapshot(
            opId, 1, cfg, CommandEffectStatus.SUCCEEDED, "reconciled", Set.of(),
            CommandMachineConfirmation.READ_AFTER_WRITE_VERIFIED, false, List.of());
        var receipt = new CommandReconciliationReceipt(
            new CommandReference("provider.tx", "tx-555", CommandReferencePurpose.RECONCILIATION),
            codec.digest(exactNode, JsonNode.class.getName()),
            2_300L);
        assertThrows(CommandEffectConflictException.class, () -> storeA.reconcileSucceeded(
            binding, CommandEffectStatus.DISPATCHING, exactNode, settledOutcome, receipt, 2_300L).await().atMost(TIMEOUT));

        // Exact expectedStatus AMBIGUOUS reconciles cleanly and preserves exact numeric tokens.
        CommandEffectRecord reconciled = storeA.reconcileSucceeded(
            binding, CommandEffectStatus.AMBIGUOUS, exactNode, settledOutcome, receipt, 2_300L).await().atMost(TIMEOUT);
        assertEquals(CommandEffectStatus.SUCCEEDED, reconciled.status());
        assertEquals(Optional.of(receipt), reconciled.currentAttempt().reconciliationReceipt());
        assertEquals(codec.digest(exactNode, JsonNode.class.getName()),
            codec.digest(reconciled.output(), JsonNode.class.getName()));
    }

    @Test
    void legacyOverloadsAndMarkDlqRetainFullParity() {
        var input = new PaymentCommandInput("ord-legacy", BigDecimal.TEN, "EUR");
        var req = request(TENANT_A, PIPELINE_A, "exec-leg-1", "cmd-leg-1", "cmd-leg-1", "att-leg-1", input);
        storeA.createPending(req, 3_000L).await().atMost(TIMEOUT);

        // Legacy markDispatching without attemptId
        CommandEffectRecord disp = storeA.markDispatching(TENANT_A, "cmd-leg-1", 3_100L).await().atMost(TIMEOUT);
        assertEquals(CommandEffectStatus.DISPATCHING, disp.status());

        // Legacy markDlq without attemptId
        CommandEffectRecord dlq = storeA.markDlq(TENANT_A, "cmd-leg-1", new IllegalArgumentException("bad-card"), 3_200L)
            .await().atMost(TIMEOUT);
        assertEquals(CommandEffectStatus.DLQ, dlq.status());
        assertEquals(IllegalArgumentException.class.getName(), dlq.errorClass());
        assertEquals("bad-card", dlq.errorMessage());

        // Legacy markSucceeded directly from PENDING auto-advances via legacyCompletionSource
        var req2 = request(TENANT_A, PIPELINE_A, "exec-leg-2", "cmd-leg-2", "cmd-leg-2", "att-leg-2", input);
        storeA.createPending(req2, 3_300L).await().atMost(TIMEOUT);
        var out2 = new PaymentCommandOutput("rcpt-leg-2", BigDecimal.TEN);
        CommandEffectRecord ok2 = storeA.markSucceeded(TENANT_A, "cmd-leg-2", out2, 3_400L).await().atMost(TIMEOUT);
        assertEquals(CommandEffectStatus.SUCCEEDED, ok2.status());
        assertEquals(out2, ok2.output());
    }

    @Test
    void enforcesStrictMultiTenantIsolationEvenWithIdenticalRawCommandIds() {
        String sharedCommandId = "order-42";
        var inputA = new PaymentCommandInput("alpha-order", new BigDecimal("10.00"), "USD");
        var inputB = new PaymentCommandInput("beta-order", new BigDecimal("99.99"), "GBP");

        var reqA = request(TENANT_A, PIPELINE_A, "exec-a", sharedCommandId, "occ-a", "att-a", inputA);
        var reqB = request(TENANT_B, PIPELINE_B, "exec-b", sharedCommandId, "occ-b", "att-b", inputB);

        storeA.createPending(reqA, 4_000L).await().atMost(TIMEOUT);
        storeB.createPending(reqB, 4_000L).await().atMost(TIMEOUT);

        storeA.markDispatching(TENANT_A, sharedCommandId, "att-a", 4_100L).await().atMost(TIMEOUT);
        storeA.markSucceeded(TENANT_A, sharedCommandId, "att-a",
            new PaymentCommandOutput("rcpt-alpha", new BigDecimal("10.00")), 4_200L).await().atMost(TIMEOUT);

        // Tenant B still sees its own PENDING record untouched despite identical raw commandId!
        CommandEffectRecord readB = storeB.find(TENANT_B, sharedCommandId).await().atMost(TIMEOUT).orElseThrow();
        assertEquals(TENANT_B, readB.tenantId());
        assertEquals(CommandEffectStatus.PENDING, readB.status());
        assertEquals(inputB, readB.input());

        // Tenant A trying to access Tenant B by spoofing requestedTenantId fails closed with 403 BEFORE DynamoDB!
        int callsBefore = dynamoCalls.get();
        CommandEffectStoreException denied = assertThrows(CommandEffectStoreException.class,
            () -> storeA.find(TENANT_B, sharedCommandId).await().atMost(TIMEOUT));
        assertTrue(denied.getMessage().contains("403"), denied.getMessage());
        assertEquals(callsBefore, dynamoCalls.get(), "Spoofed cross-tenant request must never touch DynamoDB");

        // Tenant A trying to claim Tenant B's recovery binding fails closed with 403 BEFORE DynamoDB!
        var bindingB = recoveryBinding(reqB, inputB);
        CommandEffectStoreException claimDenied = assertThrows(CommandEffectStoreException.class,
            () -> storeA.claimPendingDispatch(bindingB, 4_300L).await().atMost(TIMEOUT));
        assertTrue(claimDenied.getMessage().contains("403"), claimDenied.getMessage());
        assertEquals(callsBefore, dynamoCalls.get(), "Cross-tenant claim must never touch DynamoDB");
    }

    @Test
    void rejectsUnsignedBadHmacExpiredReplayedAndUnknownWorkerBeforeDynamoDb() throws Exception {
        byte[] findBody = PipelineJson.mapper().writeValueAsBytes(
            new CommandEffectFindRequest(WORKER_A, ENTRY_A, Optional.of(TENANT_A), "cmd-sec-1"));
        String path = RestCommandEffectProtocol.FIND_PATH;
        int callsBefore = dynamoCalls.get();

        // 1. Unsigned -> 401
        var unsignedResp = rawHttp.send(HttpRequest.newBuilder(origin.resolve(path))
            .header("Content-Type", "application/json")
            .POST(HttpRequest.BodyPublishers.ofByteArray(findBody)).build(), HttpResponse.BodyHandlers.ofString());
        assertEquals(401, unsignedResp.statusCode());

        // 2. Wrong HMAC signature (signed with Worker B's secret for Worker A) -> 401
        String tsNow = Instant.now().toString();
        String nonce1 = UUID.randomUUID().toString();
        String badSig = TransitionWorkerSignature.sign(SECRET_B, "POST", path, tsNow, nonce1, findBody);
        var badSigResp = sendSignedRaw(path, findBody, tsNow, nonce1, badSig);
        assertEquals(401, badSigResp.statusCode());

        // 3. Expired timestamp -> 401
        String expiredTs = Instant.now().minusSeconds(300).toString();
        String nonce2 = UUID.randomUUID().toString();
        String expiredSig = TransitionWorkerSignature.sign(SECRET_A, "POST", path, expiredTs, nonce2, findBody);
        var expiredResp = sendSignedRaw(path, findBody, expiredTs, nonce2, expiredSig);
        assertEquals(401, expiredResp.statusCode());

        // 4. Unknown workerId -> 401
        byte[] unknownBody = PipelineJson.mapper().writeValueAsBytes(
            new CommandEffectFindRequest("unknown-worker", ENTRY_A, Optional.of(TENANT_A), "cmd-sec-1"));
        String nonce3 = UUID.randomUUID().toString();
        String unknownSig = TransitionWorkerSignature.sign(SECRET_A, "POST", path, tsNow, nonce3, unknownBody);
        var unknownResp = sendSignedRaw(path, unknownBody, tsNow, nonce3, unknownSig);
        assertEquals(401, unknownResp.statusCode());

        assertEquals(callsBefore, dynamoCalls.get(), "Unauthorized requests must never touch DynamoDB");

        // 5. Valid request succeeds (200), exact nonce replay immediately fails closed (401) without touching DynamoDB!
        String nonce4 = UUID.randomUUID().toString();
        String validSig = TransitionWorkerSignature.sign(SECRET_A, "POST", path, tsNow, nonce4, findBody);
        var firstResp = sendSignedRaw(path, findBody, tsNow, nonce4, validSig);
        assertEquals(200, firstResp.statusCode());
        int callsAfterValid = dynamoCalls.get();
        assertEquals(callsBefore + 1, callsAfterValid);

        var replayResp = sendSignedRaw(path, findBody, tsNow, nonce4, validSig);
        assertEquals(401, replayResp.statusCode());
        assertEquals(callsAfterValid, dynamoCalls.get(), "Replayed nonce must never touch DynamoDB");
    }

    @Test
    void enforcesLock4PayloadCapAndNeverLeaksSecretsInErrorsOrDynamoItems() throws Exception {
        maxPayloadBytes.set(512);
        var hugeInput = new PaymentCommandInput("x".repeat(600), BigDecimal.ONE, "USD");
        var hugeReq = request(TENANT_A, PIPELINE_A, "exec-big", "cmd-big-1", "occ-big", "att-big", hugeInput);
        int callsBefore = dynamoCalls.get();

        assertThrows(CommandEffectPayloadTooLargeException.class,
            () -> storeA.createPending(hugeReq, 5_000L).await().atMost(TIMEOUT));
        assertEquals(callsBefore, dynamoCalls.get(), "Lock 4 oversized payload must be rejected before DynamoDB");

        // Restore budget, trigger transient DynamoDB error, verify 503 maps to CommandEffectStoreException without leaking secret!
        maxPayloadBytes.set(65_536);
        failDynamoNext.set(true);
        byte[] findBody = PipelineJson.mapper().writeValueAsBytes(
            new CommandEffectFindRequest(WORKER_A, ENTRY_A, Optional.of(TENANT_A), "cmd-err-1"));
        String ts = Instant.now().toString();
        String nonce = UUID.randomUUID().toString();
        String sig = TransitionWorkerSignature.sign(SECRET_A, "POST", RestCommandEffectProtocol.FIND_PATH, ts, nonce, findBody);
        var errResp = sendSignedRaw(RestCommandEffectProtocol.FIND_PATH, findBody, ts, nonce, sig);
        assertEquals(503, errResp.statusCode());
        assertFalse(errResp.body().contains(SECRET_A), "Error response must never contain worker secret");
        assertFalse(errResp.body().contains(SECRET_REF_A), "Error response must never contain secret ref");

        // Client maps 503 to CommandEffectStoreException (not conflict)
        failDynamoNext.set(true);
        CommandEffectStoreException storeErr = assertThrows(CommandEffectStoreException.class,
            () -> storeA.find(TENANT_A, "cmd-err-1").await().atMost(TIMEOUT));
        assertFalse(storeErr instanceof CommandEffectConflictException);

        // Verify persisted DynamoDB items never contain raw worker secrets!
        var normalInput = new PaymentCommandInput("ord-clean", BigDecimal.ONE, "USD");
        var normalReq = request(TENANT_A, PIPELINE_A, "exec-clean", "cmd-clean-1", "occ-c", "att-c", normalInput);
        storeA.createPending(normalReq, 5_100L).await().atMost(TIMEOUT);
        for (String itemDump : dynamo.dumpAllItems()) {
            assertFalse(itemDump.contains(SECRET_A));
            assertFalse(itemDump.contains(SECRET_B));
            assertFalse(itemDump.contains(SECRET_REF_A));
        }
    }

    @Test
    void concurrentClaimsProduceExactlyOneWinnerAndOneConflict() throws Exception {
        var input = new PaymentCommandInput("ord-race", BigDecimal.ONE, "USD");
        var req = request(TENANT_A, PIPELINE_A, "exec-race", "cmd-race-1", "occ-r", "att-r", input);
        var binding = recoveryBinding(req, input);
        storeA.createPending(req, binding, 6_000L).await().atMost(TIMEOUT);

        ExecutorService pool = Executors.newFixedThreadPool(2);
        try {
            CountDownLatch ready = new CountDownLatch(2);
            CountDownLatch go = new CountDownLatch(1);
            Callable<String> racer = () -> {
                ready.countDown();
                go.await(5, TimeUnit.SECONDS);
                try {
                    storeA.claimPendingDispatch(binding, 6_100L).await().atMost(TIMEOUT);
                    return "WON";
                } catch (CommandEffectConflictException conflict) {
                    return "CONFLICT";
                }
            };
            Future<String> f1 = pool.submit(racer);
            Future<String> f2 = pool.submit(racer);
            assertTrue(ready.await(5, TimeUnit.SECONDS));
            go.countDown();
            List<String> outcomes = new ArrayList<>(List.of(f1.get(10, TimeUnit.SECONDS), f2.get(10, TimeUnit.SECONDS)));
            Collections.sort(outcomes);
            assertEquals(List.of("CONFLICT", "WON"), outcomes);
        } finally {
            pool.shutdownNow();
        }
    }

    @Test
    void rejectsIncompatibleOutputTypeBeforeCommittingSucceededOnWarmAndColdStores() {
        var input = new PaymentCommandInput("ord-bad-type", BigDecimal.TEN, "USD");
        var req = request(TENANT_A, PIPELINE_A, "exec-bad-1", "cmd-bad-type-1", "occ-b1", "att-b1", input);
        storeA.createPending(req, 7_000L).await().atMost(TIMEOUT);
        storeA.markDispatching(TENANT_A, "cmd-bad-type-1", "att-b1", 7_100L).await().atMost(TIMEOUT);

        // Warm store rejects incompatible output before touching Coordinator/DynamoDB.
        int callsBeforeWarm = dynamoCalls.get();
        assertThrows(CommandEffectStoreException.class, () -> storeA.markSucceeded(
            TENANT_A, "cmd-bad-type-1", "att-b1", "not-a-payment-output", 7_200L).await().atMost(TIMEOUT));
        assertEquals(callsBeforeWarm, dynamoCalls.get(), "Warm type mismatch must fail before remote write");
        assertEquals(CommandEffectStatus.DISPATCHING,
            storeA.find(TENANT_A, "cmd-bad-type-1").await().atMost(TIMEOUT).orElseThrow().status());

        // Cold store (fresh instance without cached outputDeclaredType) also rejects before committing SUCCEEDED.
        var coldStoreA = new RestCommandEffectStore(origin, SECRET_REF_A, WORKER_A, ENTRY_A, client);
        assertThrows(CommandEffectStoreException.class, () -> coldStoreA.markSucceeded(
            TENANT_A, "cmd-bad-type-1", "att-b1", "still-wrong-output", 7_300L).await().atMost(TIMEOUT));
        assertEquals(CommandEffectStatus.DISPATCHING,
            storeA.find(TENANT_A, "cmd-bad-type-1").await().atMost(TIMEOUT).orElseThrow().status());
    }

    @Test
    void mapsAuthValidationMissingRecordAndOutageErrorsToDistinctHttpStatuses() throws Exception {
        String ts = Instant.now().toString();
        int callsBefore = dynamoCalls.get();

        // 1. Unauthenticated malformed JSON -> 401 (never 400 before HMAC verification)
        byte[] garbage = "{not-valid-json".getBytes(StandardCharsets.UTF_8);
        var unauthGarbage = rawHttp.send(HttpRequest.newBuilder(origin.resolve(RestCommandEffectProtocol.FIND_PATH))
            .header("Content-Type", "application/json")
            .POST(HttpRequest.BodyPublishers.ofByteArray(garbage)).build(), HttpResponse.BodyHandlers.ofString());
        assertEquals(401, unauthGarbage.statusCode());

        // 2. Authenticated malformed request body (valid workerId/entryId, invalid remaining fields) -> 400
        byte[] badAuthenticated = ("{\"workerId\":\"" + WORKER_A + "\",\"entryId\":\"" + ENTRY_A
            + "\",\"commandId\":\"   \"}").getBytes(StandardCharsets.UTF_8);
        String nBad = UUID.randomUUID().toString();
        var badAuthResp = sendSignedRaw(RestCommandEffectProtocol.FIND_PATH, badAuthenticated, ts, nBad,
            TransitionWorkerSignature.sign(SECRET_A, "POST", RestCommandEffectProtocol.FIND_PATH, ts, nBad, badAuthenticated));
        assertEquals(400, badAuthResp.statusCode());
        assertEquals(callsBefore, dynamoCalls.get());

        // 3. Authenticated malformed CommandEffectTypedValue wire JSON -> 400 (not 503)
        var badWireReq = new CommandEffectCreatePendingRequest(
            WORKER_A, ENTRY_A, Optional.of(TENANT_A), "exec-mal", "PayStep", "native-binding:pay/charge",
            "cmd-mal-json", "occ-m", "att-m", PaymentCommandInput.class.getName(), PaymentCommandOutput.class.getName(),
            Optional.of(new CommandEffectTypedValue(PaymentCommandInput.class.getName(), "json", "{broken")),
            Optional.empty(), 8_000L);
        byte[] badWireBody = PipelineJson.mapper().writeValueAsBytes(badWireReq);
        String nWire = UUID.randomUUID().toString();
        var badWireResp = sendSignedRaw(RestCommandEffectProtocol.CREATE_PENDING_PATH, badWireBody, ts, nWire,
            TransitionWorkerSignature.sign(SECRET_A, "POST", RestCommandEffectProtocol.CREATE_PENDING_PATH, ts, nWire, badWireBody));
        assertEquals(400, badWireResp.statusCode());
        assertTrue(badWireResp.body().contains(CommandEffectErrorResponse.CODE_BAD_REQUEST), badWireResp.body());

        // 4. Authenticated recovery binding digest mismatch -> 400 (not 503)
        var input = new PaymentCommandInput("ord-digest", BigDecimal.ONE, "USD");
        var req = request(TENANT_A, PIPELINE_A, "exec-dig", "cmd-bad-digest", "occ-d", "att-d", input);
        var validBinding = recoveryBinding(req, input);
        var wrongDigestBinding = new CommandRecoveryBinding(
            validBinding.tenantId(), validBinding.commandId(), validBinding.occurrenceId(), validBinding.attemptId(),
            validBinding.executionId(), validBinding.pipelineId(), validBinding.contractVersion(),
            validBinding.releaseVersion(), validBinding.stepId(), validBinding.operationIdentity(),
            validBinding.providerMajorVersion(), validBinding.binding(), validBinding.inputType(),
            validBinding.outputType(), "0".repeat(64), validBinding.operationConfiguration(), validBinding.target());
        var codec = new CommandEffectRecordCodec();
        var badDigestReq = new CommandEffectCreatePendingRequest(
            WORKER_A, ENTRY_A, Optional.of(TENANT_A), "exec-dig", "PayStep", "native-binding:pay/charge",
            "cmd-bad-digest", "occ-d", "att-d", PaymentCommandInput.class.getName(), PaymentCommandOutput.class.getName(),
            codec.encodeWireValue(input, Optional.of(PaymentCommandInput.class.getName())),
            Optional.of(wrongDigestBinding), 8_100L);
        byte[] badDigestBody = PipelineJson.mapper().writeValueAsBytes(badDigestReq);
        String nDigest = UUID.randomUUID().toString();
        var badDigestResp = sendSignedRaw(RestCommandEffectProtocol.CREATE_PENDING_PATH, badDigestBody, ts, nDigest,
            TransitionWorkerSignature.sign(SECRET_A, "POST", RestCommandEffectProtocol.CREATE_PENDING_PATH, ts, nDigest, badDigestBody));
        assertEquals(400, badDigestResp.statusCode());
        assertTrue(badDigestResp.body().contains(CommandEffectErrorResponse.CODE_BAD_REQUEST), badDigestResp.body());

        // 5. Transition on missing commandId -> 404 NOT_FOUND (not 503)
        var missingReq = new CommandEffectMarkDispatchingRequest(
            WORKER_A, ENTRY_A, Optional.of(TENANT_A), "cmd-does-not-exist", Optional.of("att-1"), 8_200L);
        byte[] missingBody = PipelineJson.mapper().writeValueAsBytes(missingReq);
        String nMissing = UUID.randomUUID().toString();
        var missingResp = sendSignedRaw(RestCommandEffectProtocol.MARK_DISPATCHING_PATH, missingBody, ts, nMissing,
            TransitionWorkerSignature.sign(SECRET_A, "POST", RestCommandEffectProtocol.MARK_DISPATCHING_PATH, ts, nMissing, missingBody));
        assertEquals(404, missingResp.statusCode());
        assertTrue(missingResp.body().contains(CommandEffectErrorResponse.CODE_NOT_FOUND), missingResp.body());
    }

    private HttpResponse<String> sendSignedRaw(String path, byte[] body, String ts, String nonce, String sig) throws Exception {
        return rawHttp.send(HttpRequest.newBuilder(origin.resolve(path))
            .header("Content-Type", "application/json")
            .header(TransitionWorkerSignature.TIMESTAMP_HEADER, ts)
            .header(TransitionWorkerSignature.NONCE_HEADER, nonce)
            .header(TransitionWorkerSignature.SIGNATURE_HEADER, sig)
            .POST(HttpRequest.BodyPublishers.ofByteArray(body))
            .build(), HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
    }

    private static CommandRequest<PaymentCommandInput> request(
        String tenantId, String pipelineId, String executionId, String commandId,
        String occurrenceId, String attemptId, PaymentCommandInput input
    ) {
        var descriptor = new CommandDescriptor(
            "PayStep", "native-binding:pay/charge",
            PaymentCommandInput.class.getName(), PaymentCommandOutput.class.getName(),
            "test-gen", CommandDuplicatePolicy.RETURN_RECORDED, Map.of());
        var ctx = new PipelineExecutionContext(
            tenantId, executionId, pipelineId, CONTRACT, RELEASE, 0, Optional.empty(), Optional.empty());
        return new CommandRequest<>(descriptor, commandId, occurrenceId, attemptId, input, ctx, Map.of());
    }

    private static CommandRecoveryBinding recoveryBinding(
        CommandRequest<PaymentCommandInput> req, PaymentCommandInput input
    ) {
        var codec = new CommandEffectRecordCodec();
        var opId = new ConnectorOperationIdentity(
            new ConnectorProviderId("pay.provider"), "charge", ConnectorOperationKind.COMMAND, 1);
        var cfg = new ConnectorConfigurationSnapshot("pay.cfg", 1, "c".repeat(64), List.of());
        return new CommandRecoveryBinding(
            req.executionContext().tenantId(),
            req.commandId(),
            req.occurrenceId(),
            req.attemptId(),
            req.executionContext().executionId(),
            req.executionContext().pipelineId(),
            req.executionContext().contractVersion(),
            req.executionContext().releaseVersion(),
            req.descriptor().stepId(),
            opId, 1, new ConnectorBindingName("pay"),
            PaymentCommandInput.class.getName(),
            PaymentCommandOutput.class.getName(),
            codec.digest(input, PaymentCommandInput.class.getName()),
            cfg,
            new CommandRecoveryTarget("pay.target", cfg));
    }

    private static CommandOutcomeSnapshot outcomeSnapshot(CommandEffectStatus status, String code) {
        var opId = new ConnectorOperationIdentity(
            new ConnectorProviderId("pay.provider"), "charge", ConnectorOperationKind.COMMAND, 1);
        var cfg = new ConnectorConfigurationSnapshot("pay.cfg", 1, "c".repeat(64), List.of());
        return new CommandOutcomeSnapshot(
            opId, 1, cfg, status, code, Set.of(),
            CommandMachineConfirmation.PROVIDER_ACKNOWLEDGED, false, List.of());
    }

    private static final class InMemoryConditionalDynamoTable {
        private final Map<String, NavigableMap<Long, Map<String, AttributeValue>>> partitions = new ConcurrentHashMap<>();
        private final AtomicInteger calls;
        private final AtomicBoolean failNext;

        InMemoryConditionalDynamoTable(AtomicInteger calls, AtomicBoolean failNext) {
            this.calls = calls;
            this.failNext = failNext;
        }

        DynamoDbClient client() {
            DynamoDbClient mock = mock(DynamoDbClient.class);
            when(mock.query(any(QueryRequest.class))).thenAnswer(inv -> {
                calls.incrementAndGet();
                if (failNext.compareAndSet(true, false)) {
                    throw DynamoDbException.builder().message("simulated dynamo throttle").build();
                }
                QueryRequest req = inv.getArgument(0);
                assertEquals(TABLE, req.tableName());
                assertEquals(Boolean.TRUE, req.consistentRead());
                String pk = req.expressionAttributeValues().get(":commandKey").s();
                NavigableMap<Long, Map<String, AttributeValue>> revisions = partitions.get(pk);
                if (revisions == null || revisions.isEmpty()) {
                    return QueryResponse.builder().items(List.of()).build();
                }
                synchronized (revisions) {
                    Map<String, AttributeValue> latest = revisions.lastEntry().getValue();
                    return QueryResponse.builder().items(List.of(latest)).build();
                }
            });
            when(mock.putItem(any(PutItemRequest.class))).thenAnswer(inv -> {
                calls.incrementAndGet();
                if (failNext.compareAndSet(true, false)) {
                    throw DynamoDbException.builder().message("simulated dynamo write error").build();
                }
                PutItemRequest req = inv.getArgument(0);
                assertEquals(TABLE, req.tableName());
                assertEquals("attribute_not_exists(#commandKey) AND attribute_not_exists(#revision)",
                    req.conditionExpression());
                Map<String, AttributeValue> item = Map.copyOf(req.item());
                String pk = item.get(DynamoCommandEffectStore.COMMAND_KEY).s();
                long rev = Long.parseLong(item.get(DynamoCommandEffectStore.REVISION).n());
                NavigableMap<Long, Map<String, AttributeValue>> revisions =
                    partitions.computeIfAbsent(pk, ignored -> new TreeMap<>());
                synchronized (revisions) {
                    if (revisions.containsKey(rev)) {
                        throw ConditionalCheckFailedException.builder().message("Revision already exists").build();
                    }
                    revisions.put(rev, item);
                }
                return PutItemResponse.builder().build();
            });
            return mock;
        }

        List<String> dumpAllItems() {
            List<String> result = new ArrayList<>();
            for (var revMap : partitions.values()) {
                synchronized (revMap) {
                    for (var item : revMap.values()) {
                        result.add(item.toString());
                    }
                }
            }
            return result;
        }
    }
}
