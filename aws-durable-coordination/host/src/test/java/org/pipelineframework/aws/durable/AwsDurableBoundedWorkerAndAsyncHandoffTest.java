package org.pipelineframework.aws.durable;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.time.Duration;
import java.time.Instant;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.concurrent.CountDownLatch;
import java.util.logging.Handler;
import java.util.logging.LogRecord;
import java.util.logging.Logger;
import java.util.logging.SimpleFormatter;

import io.smallrye.mutiny.Uni;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.pipelineframework.PipelineExecutionService;
import org.pipelineframework.config.pipeline.PipelineJson;
import org.pipelineframework.orchestrator.AsyncTransitionDispatchEnvelope;
import org.pipelineframework.orchestrator.AsyncTransitionDispatchRecord;
import org.pipelineframework.orchestrator.ExecutionRedriveIntent;
import org.pipelineframework.orchestrator.ExecutionResultShape;
import org.pipelineframework.orchestrator.InMemoryAsyncTransitionDispatchStore;
import org.pipelineframework.orchestrator.LocalControlPlaneSecretResolver;
import org.pipelineframework.orchestrator.PipelineOrchestratorConfig;
import org.pipelineframework.orchestrator.RemoteTransitionOutcomeUnknownException;
import org.pipelineframework.orchestrator.RestTransitionWorkerProtocol;
import org.pipelineframework.orchestrator.SerializedTransitionPayload;
import org.pipelineframework.orchestrator.TransitionCommandEnvelope;
import org.pipelineframework.orchestrator.TransitionResultEnvelope;
import org.pipelineframework.orchestrator.TransitionWireResult;
import org.pipelineframework.orchestrator.TransitionWorkerOutcome;
import org.pipelineframework.orchestrator.TransitionWorkerSignature;
import software.amazon.awssdk.services.lambda.LambdaClient;
import software.amazon.awssdk.services.lambda.model.InvocationType;
import software.amazon.awssdk.services.lambda.model.InvokeRequest;
import software.amazon.awssdk.services.lambda.model.InvokeResponse;

/**
 * Verifies worker host per-invocation log output bounds, asynchronous dispatcher and worker
 * handler handoff, and deployment-owned worker memory/ARN routing metadata.
 */
class AwsDurableBoundedWorkerAndAsyncHandoffTest {

    @Test
    void workerHostCapsCombinedStdoutStderrJulAndBackgroundThreadsAndResetsPerInvocation() throws Exception {
        ByteArrayOutputStream captured = new ByteArrayOutputStream();
        PrintStream underlying = new PrintStream(captured, true, StandardCharsets.UTF_8);
        PrintStream wrappedOut = AwsDurableBoundedWorkerStreamHandler.wrapPrintStream(underlying);
        PrintStream wrappedErr = AwsDurableBoundedWorkerStreamHandler.wrapPrintStream(underlying);

        Logger testLogger = Logger.getLogger("tpf.test.bounded.log." + System.nanoTime());
        testLogger.setUseParentHandlers(false);
        Handler capturingHandler = new Handler() {
            {
                setFormatter(new SimpleFormatter());
            }

            @Override
            public void publish(LogRecord record) {
                if (isLoggable(record)) {
                    underlying.print(getFormatter().format(record));
                }
            }

            @Override
            public void flush() {
                underlying.flush();
            }

            @Override
            public void close() {
            }
        };
        capturingHandler.setFilter(AwsDurableBoundedWorkerStreamHandler.createLogRecordBudgetFilter(capturingHandler));
        testLogger.addHandler(capturingHandler);

        long cap = 4_096L;
        // Invocation #1: spam 50 KiB across stdout, stderr, JUL logger, and a spawned background thread
        AwsDurableBoundedWorkerStreamHandler.InvocationLogBudget inv1 =
            AwsDurableBoundedWorkerStreamHandler.beginScopedBudget(cap, underlying);
        try {
            CountDownLatch bgDone = new CountDownLatch(1);
            Thread bg = new Thread(() -> {
                for (int i = 0; i < 100; i++) {
                    wrappedOut.println("bg-spam-" + "B".repeat(128));
                }
                bgDone.countDown();
            });
            bg.start();
            for (int i = 0; i < 150; i++) {
                wrappedOut.println("stdout-spam-" + "X".repeat(128));
                wrappedErr.println("stderr-spam-" + "E".repeat(128));
                testLogger.info("jul-spam-" + "J".repeat(128));
            }
            bgDone.await();
        } finally {
            AwsDurableBoundedWorkerStreamHandler.clearScopedBudget();
        }

        assertTrue(inv1.truncated());
        String inv1Text = captured.toString(StandardCharsets.UTF_8);
        assertEquals(1, countOccurrences(inv1Text, AwsDurableBoundedWorkerStreamHandler.TRUNCATION_MARKER_PREFIX),
            "Exactly one truncation marker must be emitted per invocation");
        // Output must stay bounded by cap + single marker line (<= cap + 256 bytes)
        assertTrue(captured.size() <= cap + 256,
            "Captured log bytes " + captured.size() + " exceeded bounded cap + marker");

        // Invocation #2: fresh budget resets cleanly and emits full output with 0 truncation markers
        captured.reset();
        AwsDurableBoundedWorkerStreamHandler.InvocationLogBudget inv2 =
            AwsDurableBoundedWorkerStreamHandler.beginScopedBudget(cap, underlying);
        try {
            wrappedOut.println("clean-second-invocation");
            testLogger.info("clean-jul-record");
        } finally {
            AwsDurableBoundedWorkerStreamHandler.clearScopedBudget();
        }
        assertFalse(inv2.truncated());
        String inv2Text = captured.toString(StandardCharsets.UTF_8);
        assertTrue(inv2Text.contains("clean-second-invocation"));
        assertTrue(inv2Text.contains("clean-jul-record"));
        assertEquals(0, countOccurrences(inv2Text, AwsDurableBoundedWorkerStreamHandler.TRUNCATION_MARKER_PREFIX));

        // Verify RequestStreamHandler leaves response OutputStream completely untouched
        ByteArrayOutputStream responseOut = new ByteArrayOutputStream();
        AwsDurableBoundedWorkerStreamHandler handler = new AwsDurableBoundedWorkerStreamHandler(
            (in, out, ctx) -> out.write("{\"status\":\"ok\"}".getBytes(StandardCharsets.UTF_8)),
            cap,
            false);
        handler.handleRequest(new ByteArrayInputStream(new byte[0]), responseOut, null);
        assertEquals("{\"status\":\"ok\"}", responseOut.toString(StandardCharsets.UTF_8));
    }

    @Test
    void asyncDispatcherFencesPreSendAndWorkerHandlerDeliversSignedCallback() throws Exception {
        LambdaClient lambda = mock(LambdaClient.class);
        when(lambda.invoke(any(InvokeRequest.class)))
            .thenReturn(InvokeResponse.builder().statusCode(202).build());

        InMemoryAsyncTransitionDispatchStore dispatchStore = new InMemoryAsyncTransitionDispatchStore();
        AwsDurableAsyncTransitionDispatcher dispatcher =
            new AwsDurableAsyncTransitionDispatcher(lambda, dispatchStore, null, null);

        TransitionCommandEnvelope command = new TransitionCommandEnvelope(
            "t1", "exec-async", "orders", "1.0.0", "1.0.0-r1", 0, -1, 0,
            ExecutionResultShape.SINGLE, 1L, "tk-async-1", "trace-async",
            "OrderIn", "JSON", "{\"id\":1}", ExecutionRedriveIntent.REPLAY, -1, Optional.empty());
        String secret = "async-worker-shared-secret";
        String workerArn = "arn:aws:lambda:us-east-2:123456789012:function:orders-worker:release";
        String callbackUrl = "https://lifecycle.example.com" + RestTransitionWorkerProtocol.ASYNC_CALLBACK_PATH;

        AsyncTransitionDispatchRecord record = dispatcher.dispatch(
            command, workerArn, callbackUrl, "worker-1", "entry-1", secret, 30_000L, OptionalInt.of(512))
            .await().indefinitely();
        assertEquals("t1", record.tenantId());
        assertEquals(OptionalInt.of(512), record.declaredWorkerMemoryMb());

        ArgumentCaptor<InvokeRequest> invokeCaptor = ArgumentCaptor.forClass(InvokeRequest.class);
        verify(lambda, times(1)).invoke(invokeCaptor.capture());
        assertEquals(InvocationType.EVENT, invokeCaptor.getValue().invocationType());
        assertEquals(workerArn, invokeCaptor.getValue().functionName());

        // Duplicate dispatch for same transitionKey fails closed with RemoteTransitionOutcomeUnknownException
        assertThrows(RemoteTransitionOutcomeUnknownException.class, () -> dispatcher.dispatch(
            command, workerArn, callbackUrl, "worker-1", "entry-1", secret, 30_000L, OptionalInt.of(512))
            .await().indefinitely());
        verify(lambda, times(1)).invoke(any(InvokeRequest.class));

        // Feed the exact Lambda EVENT payload into AwsDurableAsyncWorkerTransitionHandler
        AsyncTransitionDispatchEnvelope envelope = PipelineJson.mapper().readValue(
            invokeCaptor.getValue().payload().asByteArray(), AsyncTransitionDispatchEnvelope.class);

        PipelineOrchestratorConfig workerCfg = mock(PipelineOrchestratorConfig.class);
        PipelineOrchestratorConfig.RestWorkerConfig restCfg = mock(PipelineOrchestratorConfig.RestWorkerConfig.class);
        when(restCfg.sharedSecret()).thenReturn(Optional.of(secret));
        when(restCfg.sharedSecretRef()).thenReturn(Optional.empty());
        when(restCfg.signatureTolerance()).thenReturn(Duration.ofMinutes(2));
        when(workerCfg.workerRest()).thenReturn(restCfg);

        PipelineExecutionService executionService = mock(PipelineExecutionService.class);
        when(executionService.executePortableTransition(any())).thenReturn(Uni.createFrom().item(
            TransitionResultEnvelope.fromWireResult(new TransitionWireResult(
                TransitionWorkerOutcome.COMPLETED,
                List.of(new SerializedTransitionPayload("OrderOut", "JSON", "{\"done\":true}")),
                null, null, false, false, null))));

        HttpClient httpClient = mock(HttpClient.class);
        @SuppressWarnings("unchecked")
        HttpResponse<String> okResp = mock(HttpResponse.class);
        when(okResp.statusCode()).thenReturn(200);
        when(httpClient.send(any(HttpRequest.class), any(HttpResponse.BodyHandler.class))).thenReturn(okResp);

        AwsDurableAsyncWorkerTransitionHandler workerHandler = new AwsDurableAsyncWorkerTransitionHandler(
            workerCfg, new LocalControlPlaneSecretResolver(), executionService, null, httpClient);
        assertEquals("DELIVERED", workerHandler.handleRequest(envelope, null));
        ArgumentCaptor<HttpRequest> callbackCaptor = ArgumentCaptor.forClass(HttpRequest.class);
        verify(httpClient, times(1)).send(callbackCaptor.capture(), any(HttpResponse.BodyHandler.class));
        HttpRequest sentCallback = callbackCaptor.getValue();
        String cbTs = sentCallback.headers().firstValue(TransitionWorkerSignature.TIMESTAMP_HEADER).orElseThrow();
        String cbNonce = sentCallback.headers().firstValue(TransitionWorkerSignature.NONCE_HEADER).orElseThrow();
        String cbSig = sentCallback.headers().firstValue(TransitionWorkerSignature.SIGNATURE_HEADER).orElseThrow();
        java.io.ByteArrayOutputStream capturedBody = new java.io.ByteArrayOutputStream();
        sentCallback.bodyPublisher().orElseThrow().subscribe(new java.util.concurrent.Flow.Subscriber<>() {
            @Override public void onSubscribe(java.util.concurrent.Flow.Subscription s) { s.request(Long.MAX_VALUE); }
            @Override public void onNext(java.nio.ByteBuffer b) { byte[] a = new byte[b.remaining()]; b.get(a); capturedBody.writeBytes(a); }
            @Override public void onError(Throwable t) { throw new AssertionError(t); }
            @Override public void onComplete() {}
        });
        String expectedCbSig = TransitionWorkerSignature.sign(
            secret, RestTransitionWorkerProtocol.ASYNC_CALLBACK_METHOD,
            RestTransitionWorkerProtocol.ASYNC_CALLBACK_PATH, cbTs, cbNonce, capturedBody.toByteArray());
        assertTrue(TransitionWorkerSignature.matches(expectedCbSig, cbSig));

        // Replayed nonce on worker handler is rejected
        assertThrows(SecurityException.class, () -> workerHandler.handleRequest(envelope, null));

        // Expired dispatch is rejected before invoking executionService
        byte[] commandBytes = PipelineJson.mapper().writeValueAsBytes(envelope.command());
        String expTs = Instant.now().toString();
        String expNonce = "expired-nonce";
        String expSig = TransitionWorkerSignature.sign(
            secret, RestTransitionWorkerProtocol.EXECUTE_METHOD, RestTransitionWorkerProtocol.EXECUTE_PATH,
            expTs, expNonce, commandBytes);
        AsyncTransitionDispatchEnvelope expired = new AsyncTransitionDispatchEnvelope(
            1, envelope.dispatchId(), envelope.callbackUrl(), envelope.workerId(), envelope.entryId(),
            System.currentTimeMillis() - 60_000L, System.currentTimeMillis() - 1_000L,
            expTs, expNonce, expSig, envelope.command());
        assertThrows(IllegalStateException.class, () -> workerHandler.handleRequest(expired, null));

        // Tampered signature is rejected
        AsyncTransitionDispatchEnvelope tampered = new AsyncTransitionDispatchEnvelope(
            1, envelope.dispatchId(), envelope.callbackUrl(), envelope.workerId(), envelope.entryId(),
            envelope.dispatchedAtEpochMs(), envelope.deadlineEpochMs(),
            Instant.now().toString(), "fresh-nonce", "forged-sig", envelope.command());
        assertThrows(SecurityException.class, () -> workerHandler.handleRequest(tampered, null));
    }

    @Test
    void asyncDispatcherReleasesAdmissionReservationWhenReserveDispatchThrows() {
        LambdaClient lambda = mock(LambdaClient.class);
        org.pipelineframework.orchestrator.AsyncTransitionDispatchStore failingStore =
            mock(org.pipelineframework.orchestrator.AsyncTransitionDispatchStore.class);
        when(failingStore.reserveDispatch(any()))
            .thenReturn(Uni.createFrom().failure(new IllegalStateException("dynamo write failed")));

        org.pipelineframework.orchestrator.LocalControlPlaneAdmissionPolicy admissionPolicy =
            mock(org.pipelineframework.orchestrator.LocalControlPlaneAdmissionPolicy.class);
        var scope = new org.pipelineframework.awaitable.admission.AwaitAdmissionScope("p", "s", "t1");
        var owner = new org.pipelineframework.awaitable.admission.AwaitAdmissionOwner("o1");
        var reservation = new org.pipelineframework.awaitable.admission.AwaitAdmissionReservation(
            scope, owner, 0, 200L);
        when(admissionPolicy.acquireDecoupledDistributedReservation(any(), any(), any()))
            .thenReturn(Optional.of(reservation));

        AwsDurableAsyncTransitionDispatcher dispatcher =
            new AwsDurableAsyncTransitionDispatcher(lambda, failingStore, null, admissionPolicy);
        TransitionCommandEnvelope command = new TransitionCommandEnvelope(
            "t1", "exec-fail", "orders", "1.0.0", "1.0.0-r1", 0, -1, 0,
            ExecutionResultShape.SINGLE, 1L, "tk-fail", "trace-fail",
            "OrderIn", "JSON", "{\"id\":1}", ExecutionRedriveIntent.REPLAY, -1, Optional.empty());

        assertThrows(IllegalStateException.class, () -> dispatcher.dispatch(
            command, "arn:aws:lambda:us-east-2:123456789012:function:w", "https://cb.example.com",
            "w1", "e1", "secret", 10_000L, OptionalInt.of(512)).await().indefinitely());
        verify(admissionPolicy, times(1)).releaseDecoupledDistributedReservation(reservation);
    }

    @Test
    void asyncWorkerRetriesTransientCallbackFailureWithFreshNonceWithoutReexecutingTransition() throws Exception {
        String secret = "async-worker-shared-secret";
        PipelineOrchestratorConfig workerCfg = mock(PipelineOrchestratorConfig.class);
        PipelineOrchestratorConfig.RestWorkerConfig restCfg = mock(PipelineOrchestratorConfig.RestWorkerConfig.class);
        when(restCfg.sharedSecret()).thenReturn(Optional.of(secret));
        when(restCfg.sharedSecretRef()).thenReturn(Optional.empty());
        when(restCfg.signatureTolerance()).thenReturn(Duration.ofMinutes(2));
        when(workerCfg.workerRest()).thenReturn(restCfg);

        PipelineExecutionService executionService = mock(PipelineExecutionService.class);
        when(executionService.executePortableTransition(any())).thenReturn(Uni.createFrom().item(
            TransitionResultEnvelope.fromWireResult(new TransitionWireResult(
                TransitionWorkerOutcome.COMPLETED,
                List.of(new SerializedTransitionPayload("OrderOut", "JSON", "{\"done\":true}")),
                null, null, false, false, null))));

        HttpClient httpClient = mock(HttpClient.class);
        @SuppressWarnings("unchecked")
        HttpResponse<String> resp503 = mock(HttpResponse.class);
        when(resp503.statusCode()).thenReturn(503);
        @SuppressWarnings("unchecked")
        HttpResponse<String> resp200 = mock(HttpResponse.class);
        when(resp200.statusCode()).thenReturn(200);
        when(httpClient.send(any(HttpRequest.class), any(HttpResponse.BodyHandler.class)))
            .thenReturn(resp503)
            .thenThrow(new java.io.IOException("transient reset"))
            .thenReturn(resp200);

        TransitionCommandEnvelope command = new TransitionCommandEnvelope(
            "t1", "exec-retry-cb", "orders", "1.0.0", "1.0.0-r1", 0, -1, 0,
            ExecutionResultShape.SINGLE, 1L, "tk-cb-1", "trace-cb",
            "OrderIn", "JSON", "{\"id\":1}", ExecutionRedriveIntent.REPLAY, -1, Optional.empty());
        byte[] commandBytes = PipelineJson.mapper().writeValueAsBytes(command);
        String ts = Instant.now().toString();
        String sig = TransitionWorkerSignature.sign(
            secret, RestTransitionWorkerProtocol.EXECUTE_METHOD, RestTransitionWorkerProtocol.EXECUTE_PATH,
            ts, "dispatch-nonce-1", commandBytes);
        AsyncTransitionDispatchEnvelope envelope = new AsyncTransitionDispatchEnvelope(
            1, "dispatch-1", "https://lifecycle.example.com" + RestTransitionWorkerProtocol.ASYNC_CALLBACK_PATH,
            "w1", "e1", System.currentTimeMillis(), System.currentTimeMillis() + 30_000L,
            ts, "dispatch-nonce-1", sig, command);

        AwsDurableAsyncWorkerTransitionHandler workerHandler = new AwsDurableAsyncWorkerTransitionHandler(
            workerCfg, new LocalControlPlaneSecretResolver(), executionService, null, httpClient);
        assertEquals("DELIVERED", workerHandler.handleRequest(envelope, null));

        verify(executionService, times(1)).executePortableTransition(any());
        ArgumentCaptor<HttpRequest> sent = ArgumentCaptor.forClass(HttpRequest.class);
        verify(httpClient, times(3)).send(sent.capture(), any(HttpResponse.BodyHandler.class));
        String nonce1 = sent.getAllValues().get(0).headers().firstValue(TransitionWorkerSignature.NONCE_HEADER).orElseThrow();
        String nonce2 = sent.getAllValues().get(1).headers().firstValue(TransitionWorkerSignature.NONCE_HEADER).orElseThrow();
        String nonce3 = sent.getAllValues().get(2).headers().firstValue(TransitionWorkerSignature.NONCE_HEADER).orElseThrow();
        assertTrue(!nonce1.equals(nonce2) && !nonce2.equals(nonce3) && !nonce1.equals(nonce3));
    }

    @Test
    void registeredRestTargetSourceParsesDeploymentOwnedMemoryMbAndLambdaArn() throws Exception {
        String prefix = "arn:aws:ssm:us-east-2:123456789012:parameter/tpf/worker-signing/r1/";
        String props = String.join("\n",
            "pipeline.orchestrator.worker.targets.orders.entry-id=entry-1",
            "pipeline.orchestrator.worker.targets.orders.tenant-id=t1",
            "pipeline.orchestrator.worker.targets.orders.pipeline-id=orders",
            "pipeline.orchestrator.worker.targets.orders.contract-version=1.0.0",
            "pipeline.orchestrator.worker.targets.orders.release-version=1.0.0-r1",
            "pipeline.orchestrator.worker.targets.orders.worker-id=worker-1",
            "pipeline.orchestrator.worker.targets.orders.endpoint=https://orders.lambda-url.us-east-2.on.aws/",
            "pipeline.orchestrator.worker.targets.orders.shared-secret-ref="
                + AwsDurableRegisteredRestTargetSource.CREDENTIAL_PREFIX + prefix + "orders@1",
            "pipeline.orchestrator.worker.targets.orders.artifact-id=orders-worker",
            "pipeline.orchestrator.worker.targets.orders.artifact-digest=sha256:abcd",
            "pipeline.orchestrator.worker.targets.orders.memory-mb=512",
            "pipeline.orchestrator.worker.targets.orders.lambda-function-arn=arn:aws:lambda:us-east-2:123456789012:function:orders-worker:release");
        byte[] bytes = props.getBytes(StandardCharsets.UTF_8);
        String digest = HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(bytes));

        Map<String, PipelineOrchestratorConfig.RegisteredRestTargetConfig> parsed =
            AwsDurableRegisteredRestTargetSource.parse(bytes, "v1", digest, prefix);
        PipelineOrchestratorConfig.RegisteredRestTargetConfig target = parsed.get("orders");
        assertEquals(Optional.of(512), target.memoryMb());
        assertEquals(
            Optional.of("arn:aws:lambda:us-east-2:123456789012:function:orders-worker:release"),
            target.lambdaFunctionArn());
    }

    @Test
    void lifecycleEndpointFilterAllowsAsyncCallbackRouteAndRejectsItOnWorker() {
        AwsDurableRestEndpointFilter lifecycleFilter = new AwsDurableRestEndpointFilter();
        lifecycleFilter.lifecycle = true;
        lifecycleFilter.worker = false;
        var lifecycleReq = mockRequestContext("POST", "https://lifecycle.example.com" + RestTransitionWorkerProtocol.ASYNC_CALLBACK_PATH);
        lifecycleFilter.filter(lifecycleReq);
        verify(lifecycleReq, times(0)).abortWith(any());

        AwsDurableRestEndpointFilter workerFilter = new AwsDurableRestEndpointFilter();
        workerFilter.lifecycle = false;
        workerFilter.worker = true;
        var workerReq = mockRequestContext("POST", "https://worker.example.com" + RestTransitionWorkerProtocol.ASYNC_CALLBACK_PATH);
        workerFilter.filter(workerReq);
        verify(workerReq, times(1)).abortWith(any());
    }

    private static jakarta.ws.rs.container.ContainerRequestContext mockRequestContext(String method, String uri) {
        var req = mock(jakarta.ws.rs.container.ContainerRequestContext.class);
        var uriInfo = mock(jakarta.ws.rs.core.UriInfo.class);
        when(req.getMethod()).thenReturn(method);
        when(req.getUriInfo()).thenReturn(uriInfo);
        when(uriInfo.getRequestUri()).thenReturn(java.net.URI.create(uri));
        return req;
    }

    private static int countOccurrences(String text, String needle) {
        int count = 0;
        int idx = 0;
        while ((idx = text.indexOf(needle, idx)) >= 0) {
            count++;
            idx += needle.length();
        }
        return count;
    }
}
