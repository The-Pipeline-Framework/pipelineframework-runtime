package org.pipelineframework.orchestrator;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.net.http.HttpHeaders;
import java.net.http.HttpResponse;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.UUID;
import java.util.concurrent.CompletionException;
import java.util.concurrent.Flow;
import java.util.concurrent.atomic.AtomicBoolean;

import io.smallrye.mutiny.Uni;
import jakarta.ws.rs.core.Response;
import org.junit.jupiter.api.Test;
import org.pipelineframework.config.pipeline.PipelineJson;

/**
 * Verification suite for multi-tenant execution budgets, step usage telemetry, payload caps,
 * and signed asynchronous worker callback settlement.
 */
class MultiTenantBudgetAndPerimeterTest {

    private static final long FIXED_EPOCH_MS = Instant.parse("2026-12-14T10:00:00Z").toEpochMilli();
    private static final Clock FIXED_CLOCK = Clock.fixed(Instant.ofEpochMilli(FIXED_EPOCH_MS), ZoneOffset.UTC);

    @Test
    void singleAuthoritativeRecordDeduplicatesAndUsesDeploymentOwnedMemory() {
        InMemoryTenantUsageStore store = new InMemoryTenantUsageStore();
        List<String> emittedJsonLines = new ArrayList<>();
        StructuredStepUsageSink sink = new StructuredStepUsageSink(emittedJsonLines::add);
        TenantBudgetPolicy policy = TenantBudgetPolicy.builder("tenant-a")
            .scopeId(Optional.of("env-prod"))
            .defaultWorkerMemoryMb(512)
            .build();
        TenantBudgetPolicyProvider provider = (tenant, scope) -> Uni.createFrom().item(policy);
        CoordinatorStepUsageRecorder recorder =
            new CoordinatorStepUsageRecorder(null, provider, store, sink, FIXED_CLOCK);

        var obs = new CoordinatorStepUsageRecorder.StepObservationInput(
            "tenant-a", "orders", "1.0.0", "1.0.0-r1", "exec-1", 0, Optional.of("step-1"),
            0, "tk-1", "step-return", 1, 2_000L, OptionalInt.of(512), 1_024L, 2_048L,
            StepUsageStatus.COMPLETED, 1L, FIXED_EPOCH_MS);

        // First recording applies and emits structured event
        TenantUsageRecordResult first = recorder.recordStep(obs).await().indefinitely();
        assertTrue(first.applied());
        // Independent oracle: 2,000 ms * 512 MB = 1,024,000 MB-ms (exact 1.0 binary GB-s)
        assertEquals(1_024_000L, first.snapshot().workerMbMs());
        assertEquals(1L, first.snapshot().transitions());
        assertEquals(1L, first.snapshot().finishedItems());
        assertEquals(1, emittedJsonLines.size());
        assertTrue(emittedJsonLines.get(0).contains("\"schema\":\"tpf.step-usage.v1\""));
        assertTrue(emittedJsonLines.get(0).contains("\"workerMbMs\":1024000"));
        assertTrue(emittedJsonLines.get(0).contains("\"workerMemoryMb\":512"));

        // Duplicate replay of exact same idempotencyKey must NOT double-count totals
        TenantUsageRecordResult duplicate = recorder.recordStep(obs).await().indefinitely();
        assertFalse(duplicate.applied());
        assertEquals(1_024_000L, duplicate.snapshot().workerMbMs());
        assertEquals(1L, duplicate.snapshot().transitions());
        assertEquals(1L, duplicate.snapshot().finishedItems());

        // FAILED and TIMED_OUT steps count transitions & MB-ms with finishedItemDelta = 0
        var timedOut = new CoordinatorStepUsageRecorder.StepObservationInput(
            "tenant-a", "orders", "1.0.0", "1.0.0-r1", "exec-2", 0, Optional.empty(),
            0, "tk-2", "step-return", 1, 30_000L, OptionalInt.empty(), 512L, 0L,
            StepUsageStatus.TIMED_OUT, 0L, FIXED_EPOCH_MS + 1_000L);
        TenantUsageRecordResult afterTimeout = recorder.recordStep(timedOut).await().indefinitely();
        assertTrue(afterTimeout.applied());
        // Independent oracle: 1,024,000 + (30,000 * 512 = 15,360,000) = 16,384,000 MB-ms
        assertEquals(16_384_000L, afterTimeout.snapshot().workerMbMs());
        assertEquals(2L, afterTimeout.snapshot().transitions());
        assertEquals(1L, afterTimeout.snapshot().finishedItems());
        assertEquals(1, afterTimeout.snapshot().consecutiveFailures());
    }

    @Test
    void enforcesWindowedBudgetAutoPauseAndTenantConcurrencyOverride() {
        InMemoryTenantUsageStore store = new InMemoryTenantUsageStore();
        // Policy: 10 GiB-s (= 10,240,000 MB-ms), max 3 consecutive failures -> 15m pause, maxInFlight = 2
        TenantBudgetPolicy policy = TenantBudgetPolicy.builder("tenant-limited")
            .maxWindowWorkerGbSeconds(10L)
            .maxWindowTransitions(100L)
            .maxConsecutiveFailures(3)
            .consecutiveFailurePauseDuration(Duration.ofMinutes(15))
            .maxInFlightTransitions(2)
            .defaultWorkerMemoryMb(512)
            .build();
        TenantBudgetPolicyProvider provider = (tenant, scope) -> Uni.createFrom().item(policy);
        CoordinatorStepUsageRecorder recorder =
            new CoordinatorStepUsageRecorder(null, provider, store, new NoopStepUsageSink(), FIXED_CLOCK);

        PipelineOrchestratorConfig config = mockOrchestratorConfig(10, false, 65_536);
        LocalControlPlaneAdmissionPolicy admission =
            new LocalControlPlaneAdmissionPolicy(config, null, recorder, FIXED_CLOCK, 1_000L);

        // Concurrency quota: regional cap is 10, tenant override is 2 -> 3rd concurrent transition saturates
        ControlPlaneAdmissionRequest workReq = new ControlPlaneAdmissionRequest(
            "tenant-limited", ControlPlaneAdmissionOperation.PROCESS_WORK_ITEM, null, null, "e1", "test", true);
        ControlPlaneTransitionAdmission p1 = admission.admitTransition(workReq);
        ControlPlaneTransitionAdmission p2 = admission.admitTransition(workReq);
        ControlPlaneTransitionAdmission p3 = admission.admitTransition(workReq);
        assertTrue(p1.decision().allowed());
        assertTrue(p2.decision().allowed());
        assertFalse(p3.decision().allowed());
        assertEquals(ControlPlaneRejectionCode.TENANT_TRANSITION_QUOTA_SATURATED, p3.decision().errorCode());
        p1.permit().close();
        p2.permit().close();

        // Consecutive-failure auto-pause: 3 failures across separate executions pause the tenant
        for (int i = 1; i <= 3; i++) {
            recorder.recordStep(new CoordinatorStepUsageRecorder.StepObservationInput(
                "tenant-limited", "p", "1", "1", "exec-f-" + i, 0, Optional.empty(), 0,
                "tk-f-" + i, "step-return", 1, 100L, OptionalInt.of(512), 64L, 0L,
                StepUsageStatus.FAILED, 0L, FIXED_EPOCH_MS)).await().indefinitely();
        }
        ControlPlaneAdmissionDecision pausedDecision = admission.admit(new ControlPlaneAdmissionRequest(
            "tenant-limited", ControlPlaneAdmissionOperation.SUBMIT_EXECUTION, null, null, null, "test", true));
        assertFalse(pausedDecision.allowed());
        assertEquals(ControlPlaneRejectionCode.TENANT_CONSECUTIVE_FAILURE_PAUSED, pausedDecision.errorCode());

        // Operator clears auto-pause; recorded usage totals remain intact
        store.clearAutoPause("tenant-limited", "2026-12", FIXED_EPOCH_MS + 1_000L).await().indefinitely();
        assertTrue(admission.admit(workReq).allowed());

        // Windowed compute ceiling: exceed exact 10 GiB-s (10,240,000 MB-ms) -> THROTTLED_BUDGET_EXCEEDED
        recorder.recordStep(new CoordinatorStepUsageRecorder.StepObservationInput(
            "tenant-limited", "p", "1", "1", "exec-big", 0, Optional.empty(), 0,
            "tk-big", "step-return", 1, 20_000L, OptionalInt.of(512), 64L, 64L,
            StepUsageStatus.COMPLETED, 1L, FIXED_EPOCH_MS + 2_000L)).await().indefinitely();
        ControlPlaneAdmissionDecision throttled = admission.admit(workReq);
        assertFalse(throttled.allowed());
        assertEquals(ControlPlaneRejectionCode.THROTTLED_BUDGET_EXCEEDED, throttled.errorCode());
    }

    @Test
    void boundedHttpBodySubscriberAbortsOversizedStreamInBoundedMemory() {
        int cap = 65_536;
        HttpResponse.BodyHandler<String> handler = RestPipelineTransitionWorker.boundedUtf8BodyHandler(cap);

        // Exact 65,536 UTF-8 bytes (including multi-byte UTF-8) succeeds
        byte[] exactBytes = ("€".repeat(21_845) + "a").getBytes(StandardCharsets.UTF_8); // 21,845 * 3 + 1 = 65,536
        assertEquals(65_536, exactBytes.length);
        HttpResponse.BodySubscriber<String> exactSub = handler.apply(responseInfo(Map.of()));
        AtomicBoolean cancelled = new AtomicBoolean(false);
        exactSub.onSubscribe(new StubSubscription(cancelled));
        exactSub.onNext(List.of(ByteBuffer.wrap(exactBytes)));
        exactSub.onComplete();
        assertFalse(cancelled.get());
        assertEquals(65_536, exactSub.getBody().toCompletableFuture().join().getBytes(StandardCharsets.UTF_8).length);

        // 5 MiB streamed in 32 KiB chunks aborts immediately after crossing 65,536 bytes
        HttpResponse.BodySubscriber<String> oversizedSub = handler.apply(responseInfo(Map.of()));
        AtomicBoolean aborted = new AtomicBoolean(false);
        oversizedSub.onSubscribe(new StubSubscription(aborted));
        byte[] chunk = new byte[32_768];
        oversizedSub.onNext(List.of(ByteBuffer.wrap(chunk)));
        assertFalse(aborted.get());
        oversizedSub.onNext(List.of(ByteBuffer.wrap(chunk)));
        assertFalse(aborted.get());
        oversizedSub.onNext(List.of(ByteBuffer.wrap(new byte[]{'x'}))); // byte 65,537!
        assertTrue(aborted.get(), "Subscription must cancel immediately upon exceeding 64 KiB cap");
        CompletionException failure = assertThrows(CompletionException.class,
            () -> oversizedSub.getBody().toCompletableFuture().join());
        TransitionPayloadTooLargeException tooLarge =
            assertInstanceOf(TransitionPayloadTooLargeException.class, failure.getCause());
        assertEquals(65_537L, tooLarge.actualBytes());
        assertEquals(65_536, tooLarge.maxBytes());

        // Declared Content-Length > cap cancels immediately before reading any body bytes
        HttpResponse.BodySubscriber<String> headerRejected =
            handler.apply(responseInfo(Map.of("Content-Length", List.of("5000000"))));
        AtomicBoolean headerAborted = new AtomicBoolean(false);
        headerRejected.onSubscribe(new StubSubscription(headerAborted));
        assertTrue(headerAborted.get());
        CompletionException headerFailure = assertThrows(CompletionException.class,
            () -> headerRejected.getBody().toCompletableFuture().join());
        assertInstanceOf(TransitionPayloadTooLargeException.class, headerFailure.getCause());
    }

    @Test
    void asyncSignedCallbackEnforcesAuthCasFencePayloadCapAndTimeoutSettlement() throws Exception {
        String secret = "super-secret-worker-key-for-hmac-v1";
        PipelineOrchestratorConfig config = mockOrchestratorConfigWithSecret(secret, 65_536);
        PipelineOrchestratorBudgetsConfig budgets = mockBudgetsConfig(65_536);
        PipelineOrchestratorWorkerDispatchConfig workerDispatch = mockWorkerDispatchConfig("ASYNC_LAMBDA_CALLBACK");
        InMemoryExecutionStateStore stateStore = new InMemoryExecutionStateStore();
        InMemoryAsyncTransitionDispatchStore dispatchStore = new InMemoryAsyncTransitionDispatchStore();
        InMemoryTenantUsageStore usageStore = new InMemoryTenantUsageStore();
        CoordinatorStepUsageRecorder recorder = new CoordinatorStepUsageRecorder(
            config,
            budgets,
            (t, s) -> Uni.createFrom().item(TenantBudgetPolicy.builder(t).defaultWorkerMemoryMb(512).build()),
            usageStore,
            new NoopStepUsageSink(),
            FIXED_CLOCK);

        RestAsyncTransitionCallbackResource resource = new RestAsyncTransitionCallbackResource(
            config, budgets, workerDispatch, new LocalControlPlaneSecretResolver(), null, stateStore, dispatchStore, recorder, null);

        // Create and claim execution (version becomes 1, executedTransitions becomes 1)
        long futureTtlEpochS = System.currentTimeMillis() / 1000L + 3600L;
        ExecutionRecord<Object, Object> created = stateStore.createOrGetExecution(new ExecutionCreateCommand(
            "t1", "key-1", "orders", "1.0.0", "1.0.0-r1", "in", ExecutionResultShape.SINGLE,
            Optional.empty(), 0, Optional.empty(), FIXED_EPOCH_MS, futureTtlEpochS)).await().indefinitely().record();
        ExecutionRecord<Object, Object> claimed = stateStore.claimLease(
            "t1", created.executionId(), "coord-1", FIXED_EPOCH_MS, 30_000L).await().indefinitely().orElseThrow();
        assertEquals(1, claimed.executedTransitions());

        String dispatchId = "disp-" + UUID.randomUUID();
        AsyncTransitionDispatchRecord dispatch = new AsyncTransitionDispatchRecord(
            dispatchId, "t1", claimed.executionId(), "orders", "1.0.0", "1.0.0-r1",
            claimed.version(), 0, 0, "tk-async-1", "worker-1", "entry-1",
            System.currentTimeMillis() - 500L, System.currentTimeMillis() + 29_500L,
            OptionalInt.of(512), 128L, Optional.empty(), false, Optional.empty());
        assertTrue(dispatchStore.reserveDispatch(dispatch).await().indefinitely());

        // Duplicate pre-send reservation fails closed (ADR-0014)
        assertFalse(dispatchStore.reserveDispatch(dispatch).await().indefinitely());

        AsyncTransitionCallbackEnvelope callback = new AsyncTransitionCallbackEnvelope(
            1, dispatchId, "t1", claimed.executionId(), "orders", "1.0.0", "1.0.0-r1",
            claimed.version(), 0, 0, "tk-async-1", "worker-1", "entry-1",
            new TransitionWireResult(
                TransitionWorkerOutcome.COMPLETED,
                List.of(new SerializedTransitionPayload("OrderOut", "JSON", "{\"ok\":true}")),
                null, null, false, false, null));
        byte[] body = PipelineJson.mapper().writeValueAsBytes(callback);
        String ts = Instant.now().toString();
        String nonce = UUID.randomUUID().toString();
        String validSig = TransitionWorkerSignature.sign(
            secret, RestTransitionWorkerProtocol.ASYNC_CALLBACK_METHOD,
            RestTransitionWorkerProtocol.ASYNC_CALLBACK_PATH, ts, nonce, body);

        // Forged signature rejected with 401
        Response forged = resource.handleCallback(ts, nonce, "bad-signature", body).await().indefinitely();
        assertEquals(401, forged.getStatus());

        // Oversized callback body rejected with 413 before touching ExecutionStateStore
        byte[] oversized = new byte[65_537];
        Response tooBig = resource.handleCallback(ts, UUID.randomUUID().toString(), validSig, oversized)
            .await().indefinitely();
        assertEquals(413, tooBig.getStatus());

        // Valid signed callback commits execution SUCCEEDED and records usage
        Response ok = resource.handleCallback(ts, nonce, validSig, body).await().indefinitely();
        assertEquals(200, ok.getStatus());
        ExecutionRecord<Object, Object> after =
            stateStore.getExecution("t1", claimed.executionId()).await().indefinitely().orElseThrow();
        assertEquals(ExecutionStatus.SUCCEEDED, after.status());

        // Replayed nonce rejected with 401
        Response replay = resource.handleCallback(ts, nonce, validSig, body).await().indefinitely();
        assertEquals(401, replay.getStatus());

        // Timeout sweep transitions unsettled expired dispatch to REMOTE_OUTCOME_UNKNOWN and charges full hard timeout
        ExecutionRecord<Object, Object> exec2 = stateStore.createOrGetExecution(new ExecutionCreateCommand(
            "t1", "key-2", "orders", "1.0.0", "1.0.0-r1", "in", ExecutionResultShape.SINGLE,
            Optional.empty(), 0, Optional.empty(), FIXED_EPOCH_MS, futureTtlEpochS)).await().indefinitely().record();
        ExecutionRecord<Object, Object> claimed2 = stateStore.claimLease(
            "t1", exec2.executionId(), "coord-1", FIXED_EPOCH_MS, 30_000L).await().indefinitely().orElseThrow();
        AsyncTransitionDispatchRecord expiredDispatch = new AsyncTransitionDispatchRecord(
            "disp-expired", "t1", claimed2.executionId(), "orders", "1.0.0", "1.0.0-r1",
            claimed2.version(), 0, 0, "tk-async-2", "worker-1", "entry-1",
            FIXED_EPOCH_MS, FIXED_EPOCH_MS + 30_000L, OptionalInt.of(512), 100L,
            Optional.empty(), false, Optional.empty());
        assertTrue(dispatchStore.reserveDispatch(expiredDispatch).await().indefinitely());

        int swept = resource.sweepExpiredDispatches(FIXED_EPOCH_MS + 31_000L, 10).await().indefinitely();
        assertEquals(1, swept);
        ExecutionRecord<Object, Object> afterTimeout =
            stateStore.getExecution("t1", claimed2.executionId()).await().indefinitely().orElseThrow();
        assertEquals(ExecutionStatus.REMOTE_OUTCOME_UNKNOWN, afterTimeout.status());
        TenantUsageSnapshot usageAfterTimeout = usageStore.getWindowUsage("t1", "2026-12").await().indefinitely();
        assertTrue(usageAfterTimeout.workerMbMs() >= 30_000L * 512L);

        // Version mismatch, late callback after deadline, RemoteTransitionOutcomeUnknownException, and passthrough input
        ExecutionRecord<Object, Object> exec3 = stateStore.createOrGetExecution(new ExecutionCreateCommand(
            "t1", "key-3", "orders", "1.0.0", "1.0.0-r1", "retained-input", ExecutionResultShape.SINGLE,
            Optional.empty(), 0, Optional.empty(), FIXED_EPOCH_MS, futureTtlEpochS)).await().indefinitely().record();
        ExecutionRecord<Object, Object> claimed3 = stateStore.claimLease(
            "t1", exec3.executionId(), "coord-1", FIXED_EPOCH_MS, 30_000L).await().indefinitely().orElseThrow();
        long nowMs = System.currentTimeMillis();
        AsyncTransitionDispatchRecord passthroughDispatch = new AsyncTransitionDispatchRecord(
            "disp-passthrough", "t1", claimed3.executionId(), "orders", "1.0.0", "1.0.0-r1",
            claimed3.version(), 0, 0, "tk-async-3", "worker-1", "entry-1",
            nowMs - 500L, nowMs + 29_500L, OptionalInt.of(512), 100L,
            Optional.empty(), false, Optional.empty());
        assertTrue(dispatchStore.reserveDispatch(passthroughDispatch).await().indefinitely());

        // Mismatched executionVersion rejected with 409
        AsyncTransitionCallbackEnvelope wrongVersion = new AsyncTransitionCallbackEnvelope(
            1, "disp-passthrough", "t1", claimed3.executionId(), "orders", "1.0.0", "1.0.0-r1",
            claimed3.version() + 99, 0, 0, "tk-async-3", "worker-1", "entry-1",
            new TransitionWireResult(TransitionWorkerOutcome.COMPLETED, List.of(), null, null, false, true, null));
        byte[] wrongVersionBody = PipelineJson.mapper().writeValueAsBytes(wrongVersion);
        String nWrong = UUID.randomUUID().toString();
        String sigWrong = TransitionWorkerSignature.sign(
            secret, RestTransitionWorkerProtocol.ASYNC_CALLBACK_METHOD,
            RestTransitionWorkerProtocol.ASYNC_CALLBACK_PATH, ts, nWrong, wrongVersionBody);
        assertEquals(409, resource.handleCallback(ts, nWrong, sigWrong, wrongVersionBody).await().indefinitely().getStatus());

        // Valid terminalInputPassthrough=true preserves retained input instead of overwriting with empty list
        AsyncTransitionCallbackEnvelope passthroughCb = new AsyncTransitionCallbackEnvelope(
            1, "disp-passthrough", "t1", claimed3.executionId(), "orders", "1.0.0", "1.0.0-r1",
            claimed3.version(), 0, 0, "tk-async-3", "worker-1", "entry-1",
            new TransitionWireResult(TransitionWorkerOutcome.COMPLETED, List.of(), null, null, false, true, null));
        byte[] ptBody = PipelineJson.mapper().writeValueAsBytes(passthroughCb);
        String nPt = UUID.randomUUID().toString();
        String sigPt = TransitionWorkerSignature.sign(
            secret, RestTransitionWorkerProtocol.ASYNC_CALLBACK_METHOD,
            RestTransitionWorkerProtocol.ASYNC_CALLBACK_PATH, ts, nPt, ptBody);
        assertEquals(200, resource.handleCallback(ts, nPt, sigPt, ptBody).await().indefinitely().getStatus());
        ExecutionRecord<Object, Object> afterPt =
            stateStore.getExecution("t1", claimed3.executionId()).await().indefinitely().orElseThrow();
        assertEquals(ExecutionStatus.SUCCEEDED, afterPt.status());
        assertEquals("retained-input", afterPt.resultPayload());

        // Late callback past hard deadline rejected with 409 without committing
        ExecutionRecord<Object, Object> exec4 = stateStore.createOrGetExecution(new ExecutionCreateCommand(
            "t1", "key-4", "orders", "1.0.0", "1.0.0-r1", "in-4", ExecutionResultShape.SINGLE,
            Optional.empty(), 0, Optional.empty(), FIXED_EPOCH_MS, futureTtlEpochS)).await().indefinitely().record();
        ExecutionRecord<Object, Object> claimed4 = stateStore.claimLease(
            "t1", exec4.executionId(), "coord-1", FIXED_EPOCH_MS, 30_000L).await().indefinitely().orElseThrow();
        AsyncTransitionDispatchRecord lateDispatch = new AsyncTransitionDispatchRecord(
            "disp-late", "t1", claimed4.executionId(), "orders", "1.0.0", "1.0.0-r1",
            claimed4.version(), 0, 0, "tk-async-4", "worker-1", "entry-1",
            nowMs - 60_000L, nowMs - 1_000L, OptionalInt.of(512), 100L,
            Optional.empty(), false, Optional.empty());
        assertTrue(dispatchStore.reserveDispatch(lateDispatch).await().indefinitely());
        AsyncTransitionCallbackEnvelope lateCb = new AsyncTransitionCallbackEnvelope(
            1, "disp-late", "t1", claimed4.executionId(), "orders", "1.0.0", "1.0.0-r1",
            claimed4.version(), 0, 0, "tk-async-4", "worker-1", "entry-1",
            new TransitionWireResult(TransitionWorkerOutcome.COMPLETED,
                List.of(new SerializedTransitionPayload("OrderOut", "JSON", "{\"late\":true}")),
                null, null, false, false, null));
        byte[] lateBody = PipelineJson.mapper().writeValueAsBytes(lateCb);
        String nLate = UUID.randomUUID().toString();
        String sigLate = TransitionWorkerSignature.sign(
            secret, RestTransitionWorkerProtocol.ASYNC_CALLBACK_METHOD,
            RestTransitionWorkerProtocol.ASYNC_CALLBACK_PATH, ts, nLate, lateBody);
        assertEquals(409, resource.handleCallback(ts, nLate, sigLate, lateBody).await().indefinitely().getStatus());
        assertEquals(ExecutionStatus.RUNNING,
            stateStore.getExecution("t1", claimed4.executionId()).await().indefinitely().orElseThrow().status());

        // RemoteTransitionOutcomeUnknownException routes to REMOTE_OUTCOME_UNKNOWN instead of FAILED
        ExecutionRecord<Object, Object> exec5 = stateStore.createOrGetExecution(new ExecutionCreateCommand(
            "t1", "key-5", "orders", "1.0.0", "1.0.0-r1", "in-5", ExecutionResultShape.SINGLE,
            Optional.empty(), 0, Optional.empty(), FIXED_EPOCH_MS, futureTtlEpochS)).await().indefinitely().record();
        ExecutionRecord<Object, Object> claimed5 = stateStore.claimLease(
            "t1", exec5.executionId(), "coord-1", FIXED_EPOCH_MS, 30_000L).await().indefinitely().orElseThrow();
        AsyncTransitionDispatchRecord unknownDispatch = new AsyncTransitionDispatchRecord(
            "disp-unknown", "t1", claimed5.executionId(), "orders", "1.0.0", "1.0.0-r1",
            claimed5.version(), 0, 0, "tk-async-5", "worker-1", "entry-1",
            nowMs - 500L, nowMs + 29_500L, OptionalInt.of(512), 100L,
            Optional.empty(), false, Optional.empty());
        assertTrue(dispatchStore.reserveDispatch(unknownDispatch).await().indefinitely());
        AsyncTransitionCallbackEnvelope unknownCb = new AsyncTransitionCallbackEnvelope(
            1, "disp-unknown", "t1", claimed5.executionId(), "orders", "1.0.0", "1.0.0-r1",
            claimed5.version(), 0, 0, "tk-async-5", "worker-1", "entry-1",
            new TransitionWireResult(TransitionWorkerOutcome.FAILED, List.of(), null,
                new TransitionFailureEnvelope(RemoteTransitionOutcomeUnknownException.class.getName(),
                    "uncertain remote call"),
                false, false, null));
        byte[] unknownBody = PipelineJson.mapper().writeValueAsBytes(unknownCb);
        String nUnknown = UUID.randomUUID().toString();
        String sigUnknown = TransitionWorkerSignature.sign(
            secret, RestTransitionWorkerProtocol.ASYNC_CALLBACK_METHOD,
            RestTransitionWorkerProtocol.ASYNC_CALLBACK_PATH, ts, nUnknown, unknownBody);
        assertEquals(200, resource.handleCallback(ts, nUnknown, sigUnknown, unknownBody).await().indefinitely().getStatus());
        assertEquals(ExecutionStatus.REMOTE_OUTCOME_UNKNOWN,
            stateStore.getExecution("t1", claimed5.executionId()).await().indefinitely().orElseThrow().status());
    }

    @Test
    void siblingConfigMappingsCoexistWithStrictUnknownPropertyValidation() {
        io.smallrye.config.SmallRyeConfig smallRye = new io.smallrye.config.SmallRyeConfigBuilder()
            .withMapping(PipelineOrchestratorConfig.class)
            .withMapping(PipelineOrchestratorBudgetsConfig.class)
            .withMapping(PipelineOrchestratorWorkerDispatchConfig.class)
            .withMapping(PipelineOrchestratorDynamoUsageConfig.class)
            .withValidateUnknown(true)
            .withDefaultValue("pipeline.orchestrator.mode", "QUEUE_ASYNC")
            .withDefaultValue("pipeline.orchestrator.budgets.usage-store", "dynamo")
            .withDefaultValue("pipeline.orchestrator.budgets.dynamo-step-ledger-enabled", "true")
            .withDefaultValue("pipeline.orchestrator.budgets.max-transition-payload-bytes", "32768")
            .withDefaultValue("pipeline.orchestrator.budgets.tenants.acme.max-window-worker-mb-ms", "1024000")
            .withDefaultValue("pipeline.orchestrator.dynamo.tenant-usage-table", "custom_usage_table")
            .withDefaultValue("pipeline.orchestrator.worker.dispatch-mode", "ASYNC_LAMBDA_CALLBACK")
            .withDefaultValue("pipeline.orchestrator.worker.async-callback-url", "https://coord.example/pipeline/coordinator/transitions/callback")
            .withDefaultValue("pipeline.orchestrator.worker.targets.orders.tenant-id", "acme")
            .withDefaultValue("pipeline.orchestrator.worker.targets.orders.pipeline-id", "orders")
            .withDefaultValue("pipeline.orchestrator.worker.targets.orders.contract-version", "1.0.0")
            .withDefaultValue("pipeline.orchestrator.worker.targets.orders.release-version", "1.0.0-r1")
            .withDefaultValue("pipeline.orchestrator.worker.targets.orders.worker-id", "w1")
            .withDefaultValue("pipeline.orchestrator.worker.targets.orders.endpoint", "https://worker.example")
            .withDefaultValue("pipeline.orchestrator.worker.targets.orders.shared-secret-ref", "env:SECRET")
            .withDefaultValue("pipeline.orchestrator.worker.targets.orders.artifact-id", "orders-worker")
            .withDefaultValue("pipeline.orchestrator.worker.targets.orders.artifact-digest", "sha256:abc")
            .withDefaultValue("pipeline.orchestrator.worker.targets.orders.memory-mb", "512")
            .withDefaultValue("pipeline.orchestrator.worker.targets.orders.lambda-function-arn", "arn:aws:lambda:eu-west-1:123456789012:function:orders-worker:live")
            .build();

        PipelineOrchestratorConfig base = smallRye.getConfigMapping(PipelineOrchestratorConfig.class);
        PipelineOrchestratorBudgetsConfig budgets = smallRye.getConfigMapping(PipelineOrchestratorBudgetsConfig.class);
        PipelineOrchestratorWorkerDispatchConfig workerDispatch =
            smallRye.getConfigMapping(PipelineOrchestratorWorkerDispatchConfig.class);
        PipelineOrchestratorDynamoUsageConfig dynamoUsage =
            smallRye.getConfigMapping(PipelineOrchestratorDynamoUsageConfig.class);

        assertEquals("dynamo", budgets.usageStore());
        assertTrue(budgets.dynamoStepLedgerEnabled());
        assertEquals(32_768, budgets.maxTransitionPayloadBytes());
        assertEquals(Optional.of(1_024_000L), budgets.tenants().get("acme").maxWindowWorkerMbMs());
        assertEquals("custom_usage_table", dynamoUsage.tenantUsageTable());
        assertEquals("ASYNC_LAMBDA_CALLBACK", workerDispatch.dispatchMode());
        assertEquals(
            Optional.of("https://coord.example/pipeline/coordinator/transitions/callback"),
            workerDispatch.asyncCallbackUrl());
        assertEquals(Optional.of(512), base.worker().targets().get("orders").memoryMb());
        assertEquals(
            Optional.of("arn:aws:lambda:eu-west-1:123456789012:function:orders-worker:live"),
            base.worker().targets().get("orders").lambdaFunctionArn());
    }

    @Test
    void admitAsyncAndEffectiveLimitsExecuteNonBlockinglyOnVertxEventLoop() throws Exception {
        TenantBudgetPolicy delayedPolicy = TenantBudgetPolicy.builder("t-reactive")
            .maxWindowTransitions(10L)
            .maxStepsPerExecution(5)
            .maxRetriesPerStep(2)
            .maxStepTimeout(Duration.ofSeconds(10))
            .maxTransitionPayloadBytes(4096)
            .build();
        io.vertx.core.Vertx vertx = io.vertx.core.Vertx.vertx();
        TenantBudgetPolicyProvider asyncProvider = (tenant, scope) -> Uni.createFrom().emitter(emitter ->
            vertx.setTimer(10L, ignored -> emitter.complete(delayedPolicy)));
        InMemoryTenantUsageStore store = new InMemoryTenantUsageStore();
        CoordinatorStepUsageRecorder recorder =
            new CoordinatorStepUsageRecorder(null, asyncProvider, store, new NoopStepUsageSink(), FIXED_CLOCK);
        PipelineOrchestratorConfig config = mockOrchestratorConfig(0, false, 65_536);
        LocalControlPlaneAdmissionPolicy admission =
            new LocalControlPlaneAdmissionPolicy(config, null, recorder, FIXED_CLOCK, 1_000L);

        try {
            java.util.concurrent.CompletableFuture<Void> done = new java.util.concurrent.CompletableFuture<>();
            vertx.runOnContext(ignored -> {
                if (!io.vertx.core.Context.isOnEventLoopThread()) {
                    done.completeExceptionally(new AssertionError("Expected Vert.x event-loop thread"));
                    return;
                }
                ControlPlaneAdmissionRequest req = new ControlPlaneAdmissionRequest(
                    "t-reactive", ControlPlaneAdmissionOperation.SUBMIT_EXECUTION, null, null, null, "eventloop", true);
                ControlPlaneAdmissionPolicy.admitTransitionOrFallback(admission, req)
                    .chain(transition -> recorder.effectiveMaxTransitionPayloadBytesAsync("t-reactive")
                        .chain(cap -> recorder.effectiveMaxStepsPerExecutionAsync("t-reactive")
                            .chain(steps -> recorder.effectiveMaxRetriesPerStepAsync("t-reactive", 5)
                                .chain(retries -> recorder.effectiveMaxStepTimeoutAsync("t-reactive", Duration.ofSeconds(30))
                                    .map(timeout -> {
                                        assertTrue(io.vertx.core.Context.isOnEventLoopThread());
                                        assertTrue(transition.decision().allowed());
                                        assertEquals(4096, cap);
                                        assertEquals(OptionalInt.of(5), steps);
                                        assertEquals(2, retries);
                                        assertEquals(Duration.ofSeconds(10), timeout);
                                        transition.permit().close();
                                        return null;
                                    })))))
                    .subscribe().with(ok -> done.complete(null), done::completeExceptionally);
            });
            done.get(5, java.util.concurrent.TimeUnit.SECONDS);
        } finally {
            vertx.close().toCompletionStage().toCompletableFuture().get(5, java.util.concurrent.TimeUnit.SECONDS);
        }
    }

    @Test
    void localInFlightPermitConcurrencyRemainsAtomicAcrossCounterRemovalAndDuplicateClose() throws Exception {
        TenantBudgetPolicy concPolicy = TenantBudgetPolicy.builder("t-conc")
            .maxInFlightTransitions(1)
            .build();
        TenantBudgetPolicyProvider provider = (t, s) -> Uni.createFrom().item(concPolicy);
        InMemoryTenantUsageStore store = new InMemoryTenantUsageStore();
        CoordinatorStepUsageRecorder recorder =
            new CoordinatorStepUsageRecorder(null, provider, store, new NoopStepUsageSink(), FIXED_CLOCK);
        PipelineOrchestratorConfig config = mockOrchestratorConfig(0, false, 65_536);
        LocalControlPlaneAdmissionPolicy admission =
            new LocalControlPlaneAdmissionPolicy(config, null, recorder, FIXED_CLOCK, 1_000L);

        ControlPlaneAdmissionRequest req = new ControlPlaneAdmissionRequest(
            "t-conc", ControlPlaneAdmissionOperation.PROCESS_WORK_ITEM, null, null, "exec-1", "step-0", true);
        java.util.concurrent.atomic.AtomicInteger concurrentActive = new java.util.concurrent.atomic.AtomicInteger();
        java.util.concurrent.atomic.AtomicInteger maxObserved = new java.util.concurrent.atomic.AtomicInteger();
        int threads = 8;
        int iterations = 150;
        java.util.concurrent.ExecutorService pool = java.util.concurrent.Executors.newFixedThreadPool(threads);
        try {
            java.util.List<java.util.concurrent.Future<?>> futures = new java.util.ArrayList<>();
            for (int t = 0; t < threads; t++) {
                futures.add(pool.submit(() -> {
                    for (int i = 0; i < iterations; i++) {
                        ControlPlaneTransitionAdmission result = admission.admitTransition(req);
                        if (result.decision().allowed()) {
                            int nowActive = concurrentActive.incrementAndGet();
                            maxObserved.accumulateAndGet(nowActive, Math::max);
                            Thread.yield();
                            concurrentActive.decrementAndGet();
                            result.permit().close();
                            result.permit().close(); // Duplicate close must be idempotent
                        }
                    }
                }));
            }
            for (var f : futures) {
                f.get(10, java.util.concurrent.TimeUnit.SECONDS);
            }
            assertEquals(1, maxObserved.get(), "Concurrency cap of 1 must never be exceeded");
            assertEquals(0, concurrentActive.get());
            ControlPlaneTransitionAdmission permitA = admission.admitTransition(req);
            assertTrue(permitA.decision().allowed());
            permitA.permit().close();

            ControlPlaneTransitionAdmission permitB = admission.admitTransition(req);
            assertTrue(permitB.decision().allowed());
            // Stale duplicate close on permitA must not release permitB's active slot
            permitA.permit().close();
            ControlPlaneTransitionAdmission deniedC = admission.admitTransition(req);
            assertFalse(deniedC.decision().allowed());
            permitB.permit().close();

            ControlPlaneTransitionAdmission allowedC = admission.admitTransition(req);
            assertTrue(allowedC.decision().allowed());
            allowedC.permit().close();
        } finally {
            pool.shutdownNow();
        }
    }

    private static HttpResponse.ResponseInfo responseInfo(Map<String, List<String>> headers) {
        return new HttpResponse.ResponseInfo() {
            @Override
            public int statusCode() {
                return 200;
            }

            @Override
            public HttpHeaders headers() {
                return HttpHeaders.of(headers, (k, v) -> true);
            }

            @Override
            public java.net.http.HttpClient.Version version() {
                return java.net.http.HttpClient.Version.HTTP_1_1;
            }
        };
    }

    private static PipelineOrchestratorConfig mockOrchestratorConfig(
        int maxInFlight,
        boolean distributed,
        int payloadCapBytes
    ) {
        PipelineOrchestratorConfig config = mock(PipelineOrchestratorConfig.class);
        PipelineOrchestratorConfig.TenancyConfig tenancy = mock(PipelineOrchestratorConfig.TenancyConfig.class);
        PipelineOrchestratorConfig.QuotaConfig quotas = mock(PipelineOrchestratorConfig.QuotaConfig.class);
        when(tenancy.allowedTenants()).thenReturn(List.of());
        when(tenancy.requireExplicitTenant()).thenReturn(false);
        when(quotas.maxInFlightTransitionsPerTenant()).thenReturn(maxInFlight);
        when(quotas.distributedTransitionAdmission()).thenReturn(distributed);
        when(quotas.transitionLeaseDuration()).thenReturn(Duration.ofMinutes(3));
        when(quotas.transitionAdmissionStore()).thenReturn(Optional.empty());
        when(config.defaultTenant()).thenReturn("default");
        when(config.tenancy()).thenReturn(tenancy);
        when(config.quotas()).thenReturn(quotas);
        return config;
    }

    private static PipelineOrchestratorBudgetsConfig mockBudgetsConfig(int payloadCapBytes) {
        PipelineOrchestratorBudgetsConfig budgets = mock(PipelineOrchestratorBudgetsConfig.class);
        when(budgets.maxTransitionPayloadBytes()).thenReturn(payloadCapBytes);
        when(budgets.defaultWorkerMemoryMb()).thenReturn(512);
        return budgets;
    }

    private static PipelineOrchestratorWorkerDispatchConfig mockWorkerDispatchConfig(String mode) {
        PipelineOrchestratorWorkerDispatchConfig workerDispatch = mock(PipelineOrchestratorWorkerDispatchConfig.class);
        when(workerDispatch.dispatchMode()).thenReturn(mode);
        when(workerDispatch.asyncCallbackUrl()).thenReturn(Optional.empty());
        return workerDispatch;
    }

    private static PipelineOrchestratorConfig mockOrchestratorConfigWithSecret(String secret, int payloadCapBytes) {
        PipelineOrchestratorConfig config = mockOrchestratorConfig(0, false, payloadCapBytes);
        PipelineOrchestratorConfig.ControlPlaneConfig cp = mock(PipelineOrchestratorConfig.ControlPlaneConfig.class);
        PipelineOrchestratorConfig.WorkerConfig worker = mock(PipelineOrchestratorConfig.WorkerConfig.class);
        PipelineOrchestratorConfig.RestWorkerConfig rest = mock(PipelineOrchestratorConfig.RestWorkerConfig.class);
        when(cp.enabled()).thenReturn(true);
        when(worker.targetingMode()).thenReturn("legacy");
        when(rest.sharedSecret()).thenReturn(Optional.of(secret));
        when(rest.sharedSecretRef()).thenReturn(Optional.empty());
        when(rest.signatureTolerance()).thenReturn(Duration.ofMinutes(2));
        when(config.controlPlane()).thenReturn(cp);
        when(config.worker()).thenReturn(worker);
        when(config.workerRest()).thenReturn(rest);
        return config;
    }

    private static final class StubSubscription implements Flow.Subscription {
        private final AtomicBoolean cancelled;

        private StubSubscription(AtomicBoolean cancelled) {
            this.cancelled = cancelled;
        }

        @Override
        public void request(long n) {
        }

        @Override
        public void cancel() {
            cancelled.set(true);
        }
    }
}
