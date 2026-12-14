package org.pipelineframework.aws.durable;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.time.Instant;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.inject.Instance;
import jakarta.inject.Inject;

import com.amazonaws.services.lambda.runtime.Context;
import org.pipelineframework.PipelineExecutionService;
import org.pipelineframework.config.pipeline.PipelineJson;
import org.pipelineframework.orchestrator.AsyncTransitionCallbackEnvelope;
import org.pipelineframework.orchestrator.AsyncTransitionDispatchEnvelope;
import org.pipelineframework.orchestrator.ControlPlaneSecretResolver;
import org.pipelineframework.orchestrator.PipelineOrchestratorConfig;
import org.pipelineframework.orchestrator.RestTransitionWorkerProtocol;
import org.pipelineframework.orchestrator.TransitionCommandEnvelope;
import org.pipelineframework.orchestrator.TransitionResultEnvelope;
import org.pipelineframework.orchestrator.TransitionWorkerNonceReplayGuard;
import org.pipelineframework.orchestrator.TransitionWorkerSignature;
import org.pipelineframework.orchestrator.WorkerRestRequestSigner;
import org.pipelineframework.orchestrator.WorkerSecretSupport;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.ObjectMapper;

/**
 * Worker-side asynchronous Lambda transition processor.
 *
 * <p>Receives a signed {@link AsyncTransitionDispatchEnvelope} delivered via {@code Invoke(EVENT)},
 * authenticates the Coordinator HMAC signature and nonce replay fence, executes the pinned step
 * transition via {@link PipelineExecutionService#executePortableTransition}, and posts the signed
 * {@link AsyncTransitionCallbackEnvelope} back to {@code LifecycleFunction}.
 *
 * <p>Deliberately exposes the {@code handleRequest(AsyncTransitionDispatchEnvelope, Context)}
 * Lambda method entrypoint without implementing {@code RequestHandler} directly so HTTP worker
 * deployments using {@code quarkus-amazon-lambda-http} do not fail handler discovery.
 */
@ApplicationScoped
public final class AwsDurableAsyncWorkerTransitionHandler {

    private static final ObjectMapper JSON = PipelineJson.mapper();
    private static final int CALLBACK_MAX_ATTEMPTS = 3;
    private static final long CALLBACK_RETRY_BASE_DELAY_MS = 100L;

    @Inject
    PipelineOrchestratorConfig orchestratorConfig;

    @Inject
    ControlPlaneSecretResolver secretResolver;

    @Inject
    PipelineExecutionService executionService;

    @Inject
    Instance<WorkerRestRequestSigner> requestSigner;

    private final HttpClient httpClient;
    private final TransitionWorkerNonceReplayGuard nonceReplayGuard = new TransitionWorkerNonceReplayGuard();

    public AwsDurableAsyncWorkerTransitionHandler() {
        this(HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(5)).build());
    }

    AwsDurableAsyncWorkerTransitionHandler(
        PipelineOrchestratorConfig orchestratorConfig,
        ControlPlaneSecretResolver secretResolver,
        PipelineExecutionService executionService,
        Instance<WorkerRestRequestSigner> requestSigner,
        HttpClient httpClient
    ) {
        this.orchestratorConfig = orchestratorConfig;
        this.secretResolver = secretResolver;
        this.executionService = executionService;
        this.requestSigner = requestSigner;
        this.httpClient = Objects.requireNonNull(httpClient, "httpClient must not be null");
    }

    private AwsDurableAsyncWorkerTransitionHandler(HttpClient httpClient) {
        this.httpClient = Objects.requireNonNull(httpClient, "httpClient must not be null");
    }

    public String handleRequest(AsyncTransitionDispatchEnvelope dispatch, Context context) {
        Objects.requireNonNull(dispatch, "dispatch must not be null");
        String secret = resolveSharedSecret();
        verifyDispatchSignature(dispatch, secret);
        long remainingMs = dispatch.deadlineEpochMs() - System.currentTimeMillis();
        if (remainingMs <= 0L) {
            throw new IllegalStateException("Async transition dispatch " + dispatch.dispatchId()
                + " expired before worker execution");
        }
        TransitionCommandEnvelope command = dispatch.command();
        TransitionResultEnvelope result;
        try {
            result = executionService.executePortableTransition(command)
                .await().atMost(Duration.ofMillis(remainingMs));
            if (result == null) {
                result = TransitionResultEnvelope.failed(
                    new IllegalStateException("Worker execution service returned null result"));
            }
        } catch (Throwable failure) {
            result = TransitionResultEnvelope.failed(failure);
        }
        AsyncTransitionCallbackEnvelope callback = new AsyncTransitionCallbackEnvelope(
            AsyncTransitionCallbackEnvelope.CURRENT_PROTOCOL_VERSION,
            dispatch.dispatchId(),
            command.tenantId(),
            command.executionId(),
            command.pipelineId(),
            command.contractVersion(),
            command.releaseVersion(),
            command.executionVersion(),
            command.currentStepIndex(),
            command.attempt(),
            command.transitionKey(),
            dispatch.workerId(),
            dispatch.entryId(),
            result.toWireResult());
        postSignedCallback(dispatch.callbackUrl(), callback, secret, dispatch.deadlineEpochMs());
        return "DELIVERED";
    }

    private void verifyDispatchSignature(AsyncTransitionDispatchEnvelope dispatch, String secret) {
        long received = TransitionWorkerSignature.parseTimestamp(dispatch.timestamp());
        long tolerance = orchestratorConfig == null || orchestratorConfig.workerRest() == null
            ? 120_000L
            : Math.max(0L, orchestratorConfig.workerRest().signatureTolerance().toMillis());
        long now = System.currentTimeMillis();
        if (received < now - tolerance || received > now + tolerance) {
            throw new SecurityException("Async transition dispatch timestamp outside tolerance");
        }
        byte[] commandBytes = encodeJson(dispatch.command());
        String expected = TransitionWorkerSignature.sign(
            secret,
            RestTransitionWorkerProtocol.EXECUTE_METHOD,
            RestTransitionWorkerProtocol.EXECUTE_PATH,
            dispatch.timestamp(),
            dispatch.nonce(),
            commandBytes);
        if (!TransitionWorkerSignature.matches(expected, dispatch.signature())) {
            throw new SecurityException("Invalid async transition dispatch HMAC signature");
        }
        if (!nonceReplayGuard.accept(dispatch.nonce(), received, now, tolerance)) {
            throw new SecurityException("Replayed async transition dispatch nonce");
        }
    }

    private void postSignedCallback(
        String callbackUrl,
        AsyncTransitionCallbackEnvelope callback,
        String secret,
        long deadlineEpochMs
    ) {
        byte[] body = encodeJson(callback);
        for (int attempt = 1; attempt <= CALLBACK_MAX_ATTEMPTS; attempt++) {
            long remainingMs = deadlineEpochMs - System.currentTimeMillis();
            if (remainingMs <= 0L) {
                throw new IllegalStateException("Async transition dispatch " + callback.dispatchId()
                    + " expired before delivering signed async transition callback");
            }
            long requestTimeoutMs = Math.min(15_000L, remainingMs);
            String timestamp = Instant.now().toString();
            String nonce = UUID.randomUUID().toString();
            String signature = TransitionWorkerSignature.sign(
                secret,
                RestTransitionWorkerProtocol.ASYNC_CALLBACK_METHOD,
                RestTransitionWorkerProtocol.ASYNC_CALLBACK_PATH,
                timestamp,
                nonce,
                body);
            HttpRequest.Builder builder = HttpRequest.newBuilder(URI.create(callbackUrl))
                .timeout(Duration.ofMillis(requestTimeoutMs))
                .header("Content-Type", "application/json")
                .header("Accept", "application/json")
                .header(TransitionWorkerSignature.TIMESTAMP_HEADER, timestamp)
                .header(TransitionWorkerSignature.NONCE_HEADER, nonce)
                .header(TransitionWorkerSignature.SIGNATURE_HEADER, signature)
                .POST(HttpRequest.BodyPublishers.ofByteArray(body));
            HttpRequest request = WorkerRestRequestSigner.finish(requestSigner, builder, body);
            try {
                HttpResponse<String> response = httpClient.send(request, HttpResponse.BodyHandlers.ofString());
                int status = response.statusCode();
                if (status >= 200 && status < 300) {
                    return;
                }
                if (status == 409) {
                    // Stale/cancelled execution version rejected cleanly by Coordinator CAS.
                    return;
                }
                boolean transientStatus = status >= 500 || status == 429;
                if (!transientStatus || !sleepBeforeCallbackRetry(attempt, deadlineEpochMs)) {
                    throw new IllegalStateException("Coordinator async callback returned HTTP " + status);
                }
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException("Interrupted delivering signed async transition callback", interrupted);
            } catch (IOException failure) {
                if (!sleepBeforeCallbackRetry(attempt, deadlineEpochMs)) {
                    throw new IllegalStateException("Failed delivering signed async transition callback", failure);
                }
            }
        }
    }

    private static boolean sleepBeforeCallbackRetry(int attempt, long deadlineEpochMs) {
        if (attempt >= CALLBACK_MAX_ATTEMPTS) {
            return false;
        }
        long remainingMs = deadlineEpochMs - System.currentTimeMillis();
        long backoffMs = CALLBACK_RETRY_BASE_DELAY_MS << (attempt - 1);
        if (remainingMs <= backoffMs + 50L) {
            return false;
        }
        try {
            Thread.sleep(backoffMs);
            return true;
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            return false;
        }
    }

    private String resolveSharedSecret() {
        return WorkerSecretSupport.resolve(
            orchestratorConfig.workerRest().sharedSecret(),
            orchestratorConfig.workerRest().sharedSecretRef(),
            secretResolver,
            "pipeline.orchestrator.worker.rest.shared-secret",
            "pipeline.orchestrator.worker.rest.shared-secret-ref");
    }

    private static byte[] encodeJson(Object value) {
        try {
            return JSON.writeValueAsBytes(value);
        } catch (JacksonException failure) {
            throw new IllegalStateException("Failed encoding async transition JSON", failure);
        }
    }
}
