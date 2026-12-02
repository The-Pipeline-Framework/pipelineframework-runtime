package org.pipelineframework.orchestrator;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicReference;
import java.util.logging.Handler;
import java.util.logging.Level;
import java.util.logging.LogRecord;
import java.util.logging.Logger;

import io.smallrye.mutiny.Uni;
import jakarta.ws.rs.core.Response;
import org.jboss.logging.MDC;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.pipelineframework.PipelineExecutionService;
import org.pipelineframework.config.pipeline.PipelineJson;
import org.pipelineframework.invocation.PipelineInvocationRuntime;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class WorkerTransitionLoggingTest {

    private static final String SHARED_SECRET = "SUPER_SECRET_SIGNING_KEY_DO_NOT_LOG";
    private static final String SECRET_PAYLOAD = "TOP_SECRET_CUSTOMER_PAYLOAD_987654";

    private final JsonTransitionPayloadCodec payloadCodec = new JsonTransitionPayloadCodec();

    @AfterEach
    void cleanupMdc() {
        TransitionLoggingContext.clear();
    }

    @Test
    void restWorkerPopulatesAndClearsMdcAcrossSuccessAndFailureWithoutLeakingSecrets() throws Exception {
        RestTransitionWorkerResource resource = new RestTransitionWorkerResource();
        PipelineOrchestratorConfig config = mock(PipelineOrchestratorConfig.class);
        PipelineOrchestratorConfig.RestWorkerConfig restConfig = mock(PipelineOrchestratorConfig.RestWorkerConfig.class);
        PipelineExecutionService executionService = mock(PipelineExecutionService.class);
        PipelineReleaseIdentityResolver identityResolver = mock(PipelineReleaseIdentityResolver.class);

        resource.orchestratorConfig = config;
        resource.executionService = executionService;
        resource.requestThreadContext = mock(org.eclipse.microprofile.context.ThreadContext.class);
        when(resource.requestThreadContext.currentContextExecutor()).thenReturn(Runnable::run);
        resource.identityResolver = identityResolver;
        resource.awaitValueOperations = mock(org.pipelineframework.awaitable.AwaitValueOperationExecutor.class);

        when(config.workerRest()).thenReturn(restConfig);
        when(restConfig.serverEnabled()).thenReturn(true);
        when(restConfig.path()).thenReturn(RestTransitionWorkerProtocol.EXECUTE_PATH);
        when(restConfig.capabilitiesPath()).thenReturn(RestTransitionWorkerProtocol.CAPABILITIES_PATH);
        when(restConfig.sharedSecret()).thenReturn(Optional.of(SHARED_SECRET));
        when(restConfig.sharedSecretRef()).thenReturn(Optional.empty());
        when(restConfig.signatureTolerance()).thenReturn(Duration.ofMinutes(2));

        TransitionCommandEnvelope envelope = secretEnvelope("exec-log-1", 2, 3);
        AtomicReference<Object> observedExecutionId = new AtomicReference<>();
        AtomicReference<Object> observedStepIndex = new AtomicReference<>();
        AtomicReference<Object> observedAttempt = new AtomicReference<>();
        AtomicReference<Object> observedPipelineId = new AtomicReference<>();

        when(executionService.executePortableTransition(envelope)).thenAnswer(call -> {
            observedExecutionId.set(MDC.get(TransitionLoggingContext.MDC_EXECUTION_ID));
            observedStepIndex.set(MDC.get(TransitionLoggingContext.MDC_STEP_INDEX));
            observedAttempt.set(MDC.get(TransitionLoggingContext.MDC_ATTEMPT));
            observedPipelineId.set(MDC.get(TransitionLoggingContext.MDC_PIPELINE_ID));
            return Uni.createFrom().item(TransitionResultEnvelope.completed(payloadCodec, List.of("ok")));
        });

        SignedRequest okRequest = signed(envelope);
        Response okResponse = resource.execute(
            okRequest.timestamp(), okRequest.nonce(), okRequest.signature(), okRequest.body()).await().indefinitely();
        assertEquals(200, okResponse.getStatus());
        assertEquals("exec-log-1", observedExecutionId.get());
        assertEquals("2", observedStepIndex.get());
        assertEquals("3", observedAttempt.get());
        assertEquals("org.example.pipeline", observedPipelineId.get());
        assertNull(MDC.get(TransitionLoggingContext.MDC_EXECUTION_ID));
        assertNull(MDC.get(TransitionLoggingContext.MDC_STEP_INDEX));
        assertNull(MDC.get(TransitionLoggingContext.MDC_ATTEMPT));
        assertNull(MDC.get(TransitionLoggingContext.MDC_PIPELINE_ID));

        CapturingHandler handler = new CapturingHandler();
        Logger resourceLogger = Logger.getLogger(RestTransitionWorkerResource.class.getName());
        resourceLogger.addHandler(handler);
        try {
            TransitionCommandEnvelope failingEnvelope = secretEnvelope("exec-log-fail", 4, 5);
            when(executionService.executePortableTransition(failingEnvelope))
                .thenReturn(Uni.createFrom().failure(failingStepException()));

            SignedRequest failRequest = signed(failingEnvelope);
            assertThrows(IllegalStateException.class, () -> resource.execute(
                failRequest.timestamp(), failRequest.nonce(), failRequest.signature(), failRequest.body())
                .await().indefinitely());

            assertNull(MDC.get(TransitionLoggingContext.MDC_EXECUTION_ID));
            assertNull(MDC.get(TransitionLoggingContext.MDC_STEP_INDEX));
            assertNull(MDC.get(TransitionLoggingContext.MDC_ATTEMPT));
            assertNull(MDC.get(TransitionLoggingContext.MDC_PIPELINE_ID));

            LogRecord errorRecord = handler.records.stream()
                .filter(record -> record.getLevel().intValue() >= Level.SEVERE.intValue())
                .findFirst()
                .orElseThrow(() -> new AssertionError("Expected SEVERE failure log record"));
            String message = errorRecord.getMessage();
            assertTrue(message.contains("event=worker_transition_failed"), message);
            assertTrue(message.contains("executionId=exec-log-fail"), message);
            assertTrue(message.contains("stepIndex=4"), message);
            assertTrue(message.contains("attempt=5"), message);
            assertTrue(message.contains("failureClass=java.lang.IllegalStateException"), message);
            assertNotNull(errorRecord.getThrown());
            assertTrue(containsFrame(errorRecord.getThrown(), "failingStepException"));
            assertNoSecretOrPayloadLeaked(handler.records, failRequest.signature());
        } finally {
            resourceLogger.removeHandler(handler);
        }
    }

    @Test
    void transitionWorkerExecutorLogsStackTraceAndClearsMdcOnSynchronousFailure() {
        PipelineOrchestratorConfig config = mock(PipelineOrchestratorConfig.class);
        TransitionWorkerExecutor executor = new TransitionWorkerExecutor(config, new PipelineInvocationRuntime());
        TransitionCommandEnvelope envelope = secretEnvelope("exec-worker-sync", 1, 2);

        CapturingHandler handler = new CapturingHandler();
        Logger executorLogger = Logger.getLogger(TransitionWorkerExecutor.class.getName());
        executorLogger.addHandler(handler);
        try {
            AtomicReference<Object> mdcDuringCall = new AtomicReference<>();
            TransitionResultEnvelope result = executor.execute(command -> {
                mdcDuringCall.set(MDC.get(TransitionLoggingContext.MDC_EXECUTION_ID));
                throw failingStepException();
            }, envelope).await().indefinitely();

            assertEquals(TransitionWorkerOutcome.FAILED, result.outcome());
            assertEquals("exec-worker-sync", mdcDuringCall.get());
            assertNull(MDC.get(TransitionLoggingContext.MDC_EXECUTION_ID));
            assertNull(MDC.get(TransitionLoggingContext.MDC_STEP_INDEX));
            assertNull(MDC.get(TransitionLoggingContext.MDC_ATTEMPT));
            assertNull(MDC.get(TransitionLoggingContext.MDC_PIPELINE_ID));

            LogRecord errorRecord = handler.records.stream()
                .filter(record -> record.getLevel().intValue() >= Level.SEVERE.intValue())
                .findFirst()
                .orElseThrow(() -> new AssertionError("Expected SEVERE failure log record"));
            String message = errorRecord.getMessage();
            assertTrue(message.contains("event=worker_transition_failed"), message);
            assertTrue(message.contains("executionId=exec-worker-sync"), message);
            assertTrue(message.contains("stepIndex=1"), message);
            assertTrue(message.contains("attempt=2"), message);
            assertTrue(message.contains("failureClass=java.lang.IllegalStateException"), message);
            assertNotNull(errorRecord.getThrown());
            assertTrue(containsFrame(errorRecord.getThrown(), "failingStepException"));
            assertNoSecretOrPayloadLeaked(handler.records, "");
        } finally {
            executorLogger.removeHandler(handler);
        }
    }

    private static IllegalStateException failingStepException() {
        return new IllegalStateException("downstream calculation failed");
    }

    private static boolean containsFrame(Throwable throwable, String methodName) {
        for (StackTraceElement frame : throwable.getStackTrace()) {
            if (methodName.equals(frame.getMethodName())) {
                return true;
            }
        }
        return false;
    }

    private static void assertNoSecretOrPayloadLeaked(List<LogRecord> records, String signature) {
        for (LogRecord record : records) {
            String message = record.getMessage() == null ? "" : record.getMessage();
            assertFalse(message.contains(SECRET_PAYLOAD), "Raw payload leaked into log: " + message);
            assertFalse(message.contains(SHARED_SECRET), "Shared secret leaked into log: " + message);
            if (signature != null && !signature.isBlank()) {
                assertFalse(message.contains(signature), "Signature header leaked into log: " + message);
            }
        }
    }

    private TransitionCommandEnvelope secretEnvelope(String executionId, int stepIndex, int attempt) {
        SerializedTransitionPayload encoded = payloadCodec.encode(SECRET_PAYLOAD);
        return new TransitionCommandEnvelope(
            "tenant-1",
            executionId,
            "org.example.pipeline",
            "sha256:contract",
            "sha256:release",
            stepIndex,
            -1,
            attempt,
            ExecutionResultShape.SINGLE,
            7L,
            "transition-" + executionId,
            "trace-" + executionId,
            encoded.payloadTypeId(),
            encoded.payloadEncoding(),
            encoded.payload());
    }

    private SignedRequest signed(TransitionCommandEnvelope envelope) throws Exception {
        byte[] body = PipelineJson.mapper().writeValueAsBytes(envelope);
        String timestamp = Instant.now().toString();
        String nonce = UUID.randomUUID().toString();
        String signature = TransitionWorkerSignature.sign(
            SHARED_SECRET,
            RestTransitionWorkerProtocol.EXECUTE_METHOD,
            RestTransitionWorkerProtocol.EXECUTE_PATH,
            timestamp,
            nonce,
            body);
        return new SignedRequest(timestamp, nonce, signature, body);
    }

    private record SignedRequest(String timestamp, String nonce, String signature, byte[] body) {
    }

    private static final class CapturingHandler extends Handler {
        private final List<LogRecord> records = new ArrayList<>();

        @Override
        public void publish(LogRecord record) {
            if (record != null) {
                records.add(record);
            }
        }

        @Override
        public void flush() {
        }

        @Override
        public void close() {
        }
    }
}
