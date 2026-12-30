package org.pipelineframework.orchestrator;

import org.pipelineframework.orchestrator.worker.PipelineWorkerCapability;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.net.http.HttpTimeoutException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Flow;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import tools.jackson.databind.ObjectMapper;
import jakarta.annotation.PreDestroy;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;

import io.smallrye.mutiny.Uni;
import org.jboss.logging.Logger;
import org.pipelineframework.config.pipeline.PipelineJson;
import org.pipelineframework.invocation.PipelineInvocationRuntime;
import org.pipelineframework.invocation.TransportBoundaryDescriptor;
import org.pipelineframework.invocation.TransportBoundaryInvocation;
import org.pipelineframework.awaitable.AwaitValueOperationRequest;
import org.pipelineframework.awaitable.AwaitValueOperationResult;
import org.pipelineframework.awaitable.AwaitValueOperationFailure;
import org.pipelineframework.awaitable.CommandCompletionRejectedException;

/**
 * REST client adapter for transition workers.
 */
@ApplicationScoped
public class RestPipelineTransitionWorker implements PipelineTransitionWorker, TransportBoundaryInvocation {

    private static final ObjectMapper JSON = PipelineJson.mapper();
    private static final Logger LOG = Logger.getLogger(RestPipelineTransitionWorker.class);
    private static final AtomicInteger THREAD_SEQUENCE = new AtomicInteger();
    private static final TransportBoundaryDescriptor BOUNDARY =
        new TransportBoundaryDescriptor("rest", "transition-worker.execute");

    @Inject
    PipelineOrchestratorConfig orchestratorConfig;

    @Inject
    PipelineOrchestratorBudgetsConfig budgetsConfig;

    @Inject
    ControlPlaneSecretResolver secretResolver;

    @Inject
    PipelineInvocationRuntime invocationRuntime;

    @Inject
    CoordinatorStepUsageRecorder stepUsageRecorder;

    private final ExecutorService blockingExecutor = Executors.newCachedThreadPool(task -> {
        Thread thread = new Thread(task, "rest-transition-worker-client-" + THREAD_SEQUENCE.incrementAndGet());
        thread.setDaemon(true);
        return thread;
    });
    private final ScheduledThreadPoolExecutor deadlineWarningExecutor = newDeadlineWarningExecutor();

    @Inject
    jakarta.enterprise.inject.Instance<WorkerRestRequestSigner> requestSigner;

    private volatile HttpClient httpClient;

    public RestPipelineTransitionWorker() {
        this(null);
    }

    RestPipelineTransitionWorker(HttpClient httpClient) {
        this(httpClient, null);
    }

    RestPipelineTransitionWorker(HttpClient httpClient, PipelineInvocationRuntime invocationRuntime) {
        this.httpClient = httpClient;
        this.invocationRuntime = invocationRuntime;
    }

    private static ScheduledThreadPoolExecutor newDeadlineWarningExecutor() {
        ScheduledThreadPoolExecutor executor = new ScheduledThreadPoolExecutor(1, task -> {
            Thread thread = new Thread(task, "rest-transition-worker-deadline-warning-" + THREAD_SEQUENCE.incrementAndGet());
            thread.setDaemon(true);
            return thread;
        });
        executor.setRemoveOnCancelPolicy(true);
        return executor;
    }

    @Override
    public Uni<TransitionResultEnvelope> executeTransition(TransitionCommandEnvelope command) {
        return executeTransition(command, null);
    }

    /**
     * Executes against the configured legacy endpoint, invoking {@code onWorkerDispatchStart}
     * immediately before {@link HttpClient#sendAsync} so policy resolution, encoding, and request
     * signing are excluded from worker wall-time measurement.
     */
    public Uni<TransitionResultEnvelope> executeTransition(
        TransitionCommandEnvelope command,
        Runnable onWorkerDispatchStart) {
        var runtime = invocationRuntime();
        return Uni.createFrom().deferred(() -> {
            Executor signalContext = subscriberSignalContext();
            return runtime.invokeTransportUni(this, scopedCircuitIdentity(command), () ->
                Uni.createFrom().deferred(() -> executeRequest(command, signalContext, onWorkerDispatchStart)));
        });
    }

    /** Execute against an environment-owned target without changing the legacy global endpoint. */
    public Uni<TransitionResultEnvelope> executeTransition(TransitionCommandEnvelope command, URI endpoint, String secretRef) {
        return executeTransition(command, endpoint, secretRef, null);
    }

    /**
     * Execute against an environment-owned target without changing the legacy global endpoint,
     * invoking {@code onWorkerDispatchStart} immediately before {@link HttpClient#sendAsync}.
     */
    public Uni<TransitionResultEnvelope> executeTransition(
        TransitionCommandEnvelope command,
        URI endpoint,
        String secretRef,
        Runnable onWorkerDispatchStart) {
        var runtime = invocationRuntime();
        return Uni.createFrom().deferred(() -> {
            Executor signalContext = subscriberSignalContext();
            return runtime.invokeTransportUni(this, scopedCircuitIdentity(command), () -> Uni.createFrom().deferred(() ->
                executeRequest(command, endpoint, targetSecret(secretRef), signalContext, onWorkerDispatchStart)));
        });
    }

    private static Optional<org.pipelineframework.runtime.core.resilience.CircuitIdentity> scopedCircuitIdentity(
        TransitionCommandEnvelope command
    ) {
        if (command == null
            || command.tenantId() == null || command.tenantId().isBlank()
            || command.pipelineId() == null || command.pipelineId().isBlank()) {
            return Optional.empty();
        }
        return Optional.of(org.pipelineframework.runtime.core.resilience.CircuitIdentity.forExecutionScope(
            command.tenantId(), command.pipelineId()));
    }

    private Uni<TransitionResultEnvelope> executeRequest(
        TransitionCommandEnvelope command,
        Executor signalContext,
        Runnable onWorkerDispatchStart) {
        return executeRequest(command, configuredEndpoint(), sharedSecret(), signalContext, onWorkerDispatchStart);
    }

    private Uni<TransitionResultEnvelope> executeRequest(
        TransitionCommandEnvelope command,
        URI endpoint,
        String secret,
        Executor signalContext,
        Runnable onWorkerDispatchStart) {
        java.time.Duration regionalTimeout = orchestratorConfig.workerRest().requestTimeout();
        String tenantId = command == null ? null : command.tenantId();
        Uni<java.time.Duration> timeoutUni = stepUsageRecorder != null
            ? stepUsageRecorder.effectiveMaxStepTimeoutAsync(tenantId, regionalTimeout)
            : Uni.createFrom().item(regionalTimeout);
        Uni<Integer> payloadCapUni = effectivePayloadCapBytesAsync(tenantId);
        return Uni.combine().all().unis(timeoutUni, payloadCapUni).asTuple().chain(tuple -> {
            java.time.Duration effectiveTimeout = tuple.getItem1();
            int payloadCapBytes = tuple.getItem2();
            long deadlineMillis = Math.max(1L, effectiveTimeout.toMillis());
            long startedAtNanos = System.nanoTime();
            String target = workerTarget(endpoint);
            ScheduledFuture<?> warning = scheduleDeadlineWarning(command, target, deadlineMillis);
            return Uni.createFrom().completionStage(() -> CompletableFuture
                    .supplyAsync(() -> request(command, endpoint, secret, payloadCapBytes, effectiveTimeout), blockingExecutor)
                    .thenCompose(request -> {
                        if (onWorkerDispatchStart != null) {
                            onWorkerDispatchStart.run();
                        }
                        return httpClient().sendAsync(request, boundedUtf8BodyHandler(payloadCapBytes))
                            .thenApplyAsync(response -> decodeResponse(response, command, payloadCapBytes), blockingExecutor);
                    }))
                .emitOn(signalContext)
                .onItemOrFailure().invoke((ignored, failure) -> warning.cancel(false))
                .onFailure().transform(failure -> classifyFailure(failure, target, startedAtNanos, deadlineMillis));
        });
    }

    private ScheduledFuture<?> scheduleDeadlineWarning(
        TransitionCommandEnvelope command,
        String target,
        long deadlineMillis
    ) {
        long warningDelayMillis = Math.max(1L, deadlineMillis * 3L / 4L);
        return deadlineWarningExecutor.schedule(() -> LOG.warnf(
            "event=remote_transition_deadline_warning executionId=%s attempt=%d transitionKey=%s "
                + "protocol=rest target=%s elapsedMs=%d deadlineMs=%d state=running",
            command.executionId(),
            command.attempt(),
            command.transitionKey(),
            target,
            warningDelayMillis,
            deadlineMillis), warningDelayMillis, TimeUnit.MILLISECONDS);
    }

    private Throwable classifyFailure(
        Throwable failure,
        String target,
        long startedAtNanos,
        long deadlineMillis
    ) {
        Throwable unwrapped = unwrapFailure(failure);
        if (unwrapped instanceof HttpTimeoutException) {
            long elapsedMillis = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startedAtNanos);
            return new RemoteTransitionOutcomeUnknownException(
                "rest",
                target,
                elapsedMillis,
                deadlineMillis,
                unwrapped);
        }
        return unwrapped;
    }

    /**
     * Fetches worker release capabilities from the REST worker.
     *
     * @return remote worker capabilities
     */
    public Uni<PipelineWorkerCapability> capabilities() {
        return Uni.createFrom().deferred(() -> {
            Executor signalContext = subscriberSignalContext();
            return capabilitiesAt(configuredEndpoint(), sharedSecret(), signalContext);
        });
    }

    public Uni<PipelineWorkerCapability> capabilities(URI endpoint, String secretRef) {
        return Uni.createFrom().deferred(() -> {
            Executor signalContext = subscriberSignalContext();
            return capabilitiesAt(endpoint, targetSecret(secretRef), signalContext);
        });
    }

    public Uni<AwaitValueOperationResult> executeAwaitValueOperation(AwaitValueOperationRequest request) {
        return Uni.createFrom().deferred(() -> awaitValueOperationAt(request, configuredEndpoint(), sharedSecret(),
            subscriberSignalContext()));
    }

    public Uni<AwaitValueOperationResult> executeAwaitValueOperation(
        AwaitValueOperationRequest request, URI endpoint, String secretRef) {
        return Uni.createFrom().deferred(() -> awaitValueOperationAt(request, endpoint, targetSecret(secretRef),
            subscriberSignalContext()));
    }

    private Uni<AwaitValueOperationResult> awaitValueOperationAt(
        AwaitValueOperationRequest request, URI endpoint, String secret, Executor signalContext) {
        return capabilitiesAt(endpoint, secret, signalContext).chain(capability -> {
            if (!PipelineWorkerCapability.PROTOCOL_VERSION.equals(capability.protocolVersion())
                || !"rest".equals(capability.providerName())
                || !capability.workerProtocols().contains(AwaitValueOperationRequest.CAPABILITY)
                || !capability.payloadEncodings().contains(TransitionPayloadEncoding.JSON)
                || !request.pipelineId().equals(capability.pipelineId())
                || !request.contractVersion().equals(capability.contractVersion())
                || !request.releaseVersion().equals(capability.releaseVersion())) {
                return Uni.createFrom().failure(new TransitionWorkerFailureException(
                    "REST worker does not support Await value operations for the pinned Release"));
            }
            return Uni.createFrom().completionStage(() -> CompletableFuture.supplyAsync(
                    () -> awaitValueRequest(request, endpoint, secret), blockingExecutor)
                .thenCompose(httpRequest -> httpClient().sendAsync(httpRequest, HttpResponse.BodyHandlers.ofString()))
                .thenCompose(response -> CompletableFuture.supplyAsync(
                    () -> decodeAwaitValueResponse(response, request), blockingExecutor)))
                .emitOn(signalContext).onFailure().transform(this::unwrapFailure);
        });
    }

    private HttpRequest awaitValueRequest(AwaitValueOperationRequest request, URI endpoint, String secret) {
        try {
            byte[] body = JSON.writeValueAsBytes(request);
            String timestamp = Instant.now().toString();
            String nonce = UUID.randomUUID().toString();
            String signature = TransitionWorkerSignature.sign(secret,
                RestTransitionWorkerProtocol.AWAIT_VALUE_OPERATION_METHOD,
                RestTransitionWorkerProtocol.AWAIT_VALUE_OPERATION_PATH, timestamp, nonce, body);
            return WorkerRestRequestSigner.finish(requestSigner,
                HttpRequest.newBuilder(workerUri(endpoint, RestTransitionWorkerProtocol.AWAIT_VALUE_OPERATION_PATH))
                .timeout(orchestratorConfig.workerRest().requestTimeout())
                .header("Content-Type", "application/json").header("Accept", "application/json")
                .header(TransitionWorkerSignature.TIMESTAMP_HEADER, timestamp)
                .header(TransitionWorkerSignature.NONCE_HEADER, nonce)
                .header(TransitionWorkerSignature.SIGNATURE_HEADER, signature)
                .POST(HttpRequest.BodyPublishers.ofByteArray(body)), body);
        } catch (tools.jackson.core.JacksonException failure) {
            throw new IllegalArgumentException("Unable to encode Await value operation", failure);
        }
    }

    private AwaitValueOperationResult decodeAwaitValueResponse(
        HttpResponse<String> response, AwaitValueOperationRequest request) {
        if (response.statusCode() == 422) {
            try {
                AwaitValueOperationFailure rejection = JSON.readerFor(AwaitValueOperationFailure.class)
                    .with(tools.jackson.databind.DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
                    .readValue(response.body());
                if (rejection != null && rejection.matches(request)
                    && rejection.code() == AwaitValueOperationFailure.Code.COMMAND_COMPLETION_REJECTED) {
                    throw new CommandCompletionRejectedException("Pinned worker rejected Command completion identity");
                }
                throw new TransitionWorkerFailureException("REST Await rejection differs from the admitted operation");
            } catch (tools.jackson.core.JacksonException failure) {
                throw new TransitionWorkerFailureException("REST Await value rejection returned malformed JSON", failure);
            }
        }
        if (response.statusCode() < 200 || response.statusCode() >= 300) {
            throw new TransitionWorkerFailureException("REST Await value operation returned HTTP "
                + response.statusCode() + " with response body omitted");
        }
        try {
            AwaitValueOperationResult result = JSON.readerFor(AwaitValueOperationResult.class)
                .with(tools.jackson.databind.DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
                .readValue(response.body());
            if (result == null || !result.matches(request)) {
                throw new TransitionWorkerFailureException("REST Await value result differs from the admitted operation");
            }
            return result;
        } catch (tools.jackson.core.JacksonException failure) {
            throw new TransitionWorkerFailureException("REST Await value operation returned malformed JSON", failure);
        }
    }

    private Uni<PipelineWorkerCapability> capabilitiesAt(URI endpoint, String secret, Executor signalContext) {
        return Uni.createFrom().completionStage(() -> CompletableFuture.supplyAsync(() -> capabilitiesRequest(endpoint, secret), blockingExecutor)
            .thenCompose(request -> httpClient().sendAsync(request, HttpResponse.BodyHandlers.ofString()))
            .thenCompose(response -> CompletableFuture.supplyAsync(
                () -> decodeCapabilitiesResponse(response),
                blockingExecutor)))
            .emitOn(signalContext)
            .onFailure().transform(this::unwrapFailure);
    }

    /** Preserve the server-side subscription loader only while delivering either transport signal. */
    private static Executor subscriberSignalContext() {
        ClassLoader subscriberLoader = Thread.currentThread().getContextClassLoader();
        return signal -> {
            Thread thread = Thread.currentThread();
            ClassLoader previous = thread.getContextClassLoader();
            try {
                thread.setContextClassLoader(subscriberLoader);
                signal.run();
            } finally {
                thread.setContextClassLoader(previous);
            }
        };
    }

    @Override
    public String providerName() {
        return "rest";
    }

    @Override
    public TransportBoundaryDescriptor transportBoundary() {
        return BOUNDARY;
    }

    @Override
    public Optional<String> startupValidationError(PipelineOrchestratorConfig config) {
        if (!config.workerRest().isEnabled()) {
            return Optional.empty();
        }
        Optional<String> secretError = WorkerSecretSupport.validationError(
            config.workerRest().sharedSecret(),
            config.workerRest().sharedSecretRef(),
            "pipeline.orchestrator.worker.rest.shared-secret",
            "pipeline.orchestrator.worker.rest.shared-secret-ref",
            "pipeline.orchestrator.worker.rest.base-url is configured");
        if (secretError.isPresent()) {
            return secretError;
        }
        return config.workerRest().baseUrl()
            .flatMap(value -> {
                try {
                    URI uri = URI.create(value);
                    if (!uri.isAbsolute() || uri.getHost() == null) {
                        return Optional.of("Invalid pipeline.orchestrator.worker.rest.base-url: " + value);
                    }
                    return Optional.empty();
                } catch (IllegalArgumentException e) {
                    return Optional.of("Invalid pipeline.orchestrator.worker.rest.base-url: " + value);
                }
            });
    }

    private TransitionResultEnvelope decodeResponse(
        HttpResponse<String> response,
        TransitionCommandEnvelope command,
        int payloadCapBytes
    ) {
        if (response.statusCode() == 413) {
            long actualBytes = command != null && command.payload() != null
                ? command.payload().getBytes(StandardCharsets.UTF_8).length
                : Math.max(1L, payloadCapBytes + 1L);
            throw new TransitionPayloadTooLargeException("dispatch", actualBytes, Math.max(0, payloadCapBytes));
        }
        if (response.statusCode() < 200 || response.statusCode() >= 300) {
            throw new TransitionWorkerFailureException(
                "REST transition worker returned HTTP " + response.statusCode()
                    + " for execution " + command.executionId()
                    + " with response body omitted");
        }
        String body = response.body();
        if (payloadCapBytes > 0 && body != null) {
            long actualBytes = body.getBytes(StandardCharsets.UTF_8).length;
            if (actualBytes > payloadCapBytes) {
                throw new TransitionPayloadTooLargeException("step-return", actualBytes, payloadCapBytes);
            }
        }
        try {
            TransitionWireResult result = JSON.readValue(body, TransitionWireResult.class);
            if (result == null) {
                throw new TransitionWorkerFailureException(
                    "REST transition worker returned an empty result for execution "
                        + command.executionId()
                        + " with HTTP " + response.statusCode()
                        + " and response body omitted");
            }
            return TransitionResultEnvelope.fromWireResult(result);
        } catch (tools.jackson.core.JacksonException e) {
            throw new TransitionWorkerFailureException(
                "REST transition worker returned malformed JSON for execution "
                    + command.executionId()
                    + " with HTTP " + response.statusCode()
                    + " and response body omitted",
                e);
        }
    }

    private Uni<Integer> effectivePayloadCapBytesAsync(String tenantId) {
        if (stepUsageRecorder != null) {
            return stepUsageRecorder.effectiveMaxTransitionPayloadBytesAsync(tenantId);
        }
        if (budgetsConfig != null) {
            return Uni.createFrom().item(Math.max(0, budgetsConfig.maxTransitionPayloadBytes()));
        }
        return Uni.createFrom().item(0);
    }

    static HttpResponse.BodyHandler<String> boundedUtf8BodyHandler(int maxBytes) {
        if (maxBytes <= 0) {
            return HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8);
        }
        return responseInfo -> {
            Optional<String> contentLength = responseInfo.headers().firstValue("Content-Length");
            if (contentLength.isPresent()) {
                try {
                    long declared = Long.parseLong(contentLength.get().trim());
                    if (declared > maxBytes) {
                        return failingSubscriber(new TransitionPayloadTooLargeException(
                            "step-return", declared, maxBytes));
                    }
                } catch (NumberFormatException ignored) {
                    // Fall through to streaming byte enforcement.
                }
            }
            return new BoundedUtf8BodySubscriber(maxBytes);
        };
    }

    private static HttpResponse.BodySubscriber<String> failingSubscriber(RuntimeException failure) {
        return new HttpResponse.BodySubscriber<>() {
            private final CompletableFuture<String> result = CompletableFuture.failedFuture(failure);

            @Override
            public CompletionStage<String> getBody() {
                return result;
            }

            @Override
            public void onSubscribe(Flow.Subscription subscription) {
                subscription.cancel();
            }

            @Override
            public void onNext(List<ByteBuffer> item) {
            }

            @Override
            public void onError(Throwable throwable) {
            }

            @Override
            public void onComplete() {
            }
        };
    }

    private static final class BoundedUtf8BodySubscriber implements HttpResponse.BodySubscriber<String> {
        private final int maxBytes;
        private final ByteArrayOutputStream buffer = new ByteArrayOutputStream(1024);
        private final CompletableFuture<String> completion = new CompletableFuture<>();
        private Flow.Subscription subscription;
        private long totalBytes;

        private BoundedUtf8BodySubscriber(int maxBytes) {
            this.maxBytes = maxBytes;
        }

        @Override
        public CompletionStage<String> getBody() {
            return completion;
        }

        @Override
        public void onSubscribe(Flow.Subscription subscription) {
            this.subscription = subscription;
            subscription.request(Long.MAX_VALUE);
        }

        @Override
        public void onNext(List<ByteBuffer> items) {
            if (completion.isDone()) {
                return;
            }
            for (ByteBuffer item : items) {
                int remaining = item.remaining();
                if (remaining <= 0) {
                    continue;
                }
                totalBytes += remaining;
                if (totalBytes > maxBytes) {
                    if (subscription != null) {
                        subscription.cancel();
                    }
                    completion.completeExceptionally(
                        new TransitionPayloadTooLargeException("step-return", totalBytes, maxBytes));
                    return;
                }
                byte[] chunk = new byte[remaining];
                item.get(chunk);
                buffer.write(chunk, 0, chunk.length);
            }
        }

        @Override
        public void onError(Throwable throwable) {
            completion.completeExceptionally(throwable);
        }

        @Override
        public void onComplete() {
            if (!completion.isDone()) {
                completion.complete(buffer.toString(StandardCharsets.UTF_8));
            }
        }
    }

    private static byte[] requestBody(TransitionCommandEnvelope command, int payloadCapBytes) {
        try {
            byte[] encoded = JSON.writeValueAsBytes(command);
            if (payloadCapBytes > 0 && encoded.length > payloadCapBytes) {
                throw new TransitionPayloadTooLargeException("dispatch", encoded.length, payloadCapBytes);
            }
            return encoded;
        } catch (tools.jackson.core.JacksonException e) {
            throw new IllegalStateException("Failed encoding REST transition worker command", e);
        }
    }

    private HttpRequest request(
        TransitionCommandEnvelope command,
        URI endpoint,
        String secret,
        int payloadCapBytes,
        java.time.Duration requestTimeout
    ) {
        byte[] body = requestBody(command, payloadCapBytes);
        URI uri = workerUri(endpoint, orchestratorConfig.workerRest().path());
        String timestamp = Instant.now().toString();
        String nonce = UUID.randomUUID().toString();
        String signature = TransitionWorkerSignature.sign(
            secret,
            RestTransitionWorkerProtocol.EXECUTE_METHOD,
            orchestratorConfig.workerRest().path(),
            timestamp,
            nonce,
            body);
        HttpRequest.Builder request = HttpRequest.newBuilder(uri)
            .timeout(requestTimeout)
            .header("Content-Type", "application/json")
            .header("Accept", "application/json")
            .header(TransitionWorkerSignature.TIMESTAMP_HEADER, timestamp)
            .header(TransitionWorkerSignature.NONCE_HEADER, nonce)
            .header(TransitionWorkerSignature.SIGNATURE_HEADER, signature)
            .POST(HttpRequest.BodyPublishers.ofByteArray(body));
        return WorkerRestRequestSigner.finish(requestSigner, request, body);
    }

    private HttpRequest capabilitiesRequest(URI endpoint, String secret) {
        URI uri = workerUri(endpoint, orchestratorConfig.workerRest().capabilitiesPath());
        byte[] body = new byte[0];
        String timestamp = Instant.now().toString();
        String nonce = UUID.randomUUID().toString();
        String signature = TransitionWorkerSignature.sign(
            secret,
            RestTransitionWorkerProtocol.CAPABILITIES_METHOD,
            orchestratorConfig.workerRest().capabilitiesPath(),
            timestamp,
            nonce,
            body);
        return WorkerRestRequestSigner.finish(requestSigner, HttpRequest.newBuilder(uri)
            .timeout(orchestratorConfig.workerRest().requestTimeout())
            .header("Accept", "application/json")
            .header(TransitionWorkerSignature.TIMESTAMP_HEADER, timestamp)
            .header(TransitionWorkerSignature.NONCE_HEADER, nonce)
            .header(TransitionWorkerSignature.SIGNATURE_HEADER, signature)
            .GET(), body);
    }

    private PipelineWorkerCapability decodeCapabilitiesResponse(HttpResponse<String> response) {
        if (response.statusCode() < 200 || response.statusCode() >= 300) {
            throw new TransitionWorkerFailureException(
                "REST transition worker capabilities returned HTTP " + response.statusCode()
                    + " with response body omitted");
        }
        try {
            PipelineWorkerCapability capability = JSON.readValue(response.body(), PipelineWorkerCapability.class);
            if (capability == null) {
                throw new TransitionWorkerFailureException(
                    "REST transition worker capabilities returned an empty response");
            }
            return capability;
        } catch (tools.jackson.core.JacksonException e) {
            throw new TransitionWorkerFailureException(
                "REST transition worker capabilities returned malformed JSON",
                e);
        }
    }

    private URI configuredEndpoint() {
        String baseUrl = orchestratorConfig.workerRest().baseUrl()
            .orElseThrow(() -> new IllegalStateException(
                "pipeline.orchestrator.worker.rest.base-url is required for REST transition worker"));
        return URI.create(baseUrl);
    }

    private URI workerUri(URI endpoint, String path) {
        String baseUrl = endpoint.toString();
        String normalizedBase = baseUrl.endsWith("/") ? baseUrl.substring(0, baseUrl.length() - 1) : baseUrl;
        String normalizedPath = path.startsWith("/") ? path : "/" + path;
        return URI.create(normalizedBase + normalizedPath);
    }

    private String targetSecret(String reference) {
        return WorkerSecretSupport.resolve(Optional.empty(), Optional.of(reference), secretResolver,
            "registered REST target shared-secret", "registered REST target shared-secret-ref");
    }

    private String workerTarget(URI endpoint) {
        URI uri = workerUri(endpoint, orchestratorConfig.workerRest().path());
        String host = uri.getHost() == null ? "<unknown>" : uri.getHost();
        return uri.getScheme() + "://" + host + (uri.getPort() < 0 ? "" : ":" + uri.getPort()) + uri.getPath();
    }

    private String sharedSecret() {
        return WorkerSecretSupport.resolve(
            orchestratorConfig.workerRest().sharedSecret(),
            orchestratorConfig.workerRest().sharedSecretRef(),
            secretResolver,
            "pipeline.orchestrator.worker.rest.shared-secret",
            "pipeline.orchestrator.worker.rest.shared-secret-ref");
    }

    private HttpClient httpClient() {
        HttpClient client = httpClient;
        if (client != null) {
            return client;
        }
        synchronized (this) {
            if (httpClient == null) {
                httpClient = HttpClient.newBuilder()
                    .connectTimeout(orchestratorConfig.workerRest().connectTimeout())
                    .build();
            }
            return httpClient;
        }
    }

    private PipelineInvocationRuntime invocationRuntime() {
        if (invocationRuntime == null) {
            throw new IllegalStateException("PipelineInvocationRuntime was not injected into "
                + "RestPipelineTransitionWorker.invocationRuntime");
        }
        return invocationRuntime;
    }

    private Throwable unwrapFailure(Throwable failure) {
        if (failure instanceof CompletionException && failure.getCause() != null) {
            return unwrapFailure(failure.getCause());
        }
        return failure;
    }

    @PreDestroy
    void close() {
        deadlineWarningExecutor.shutdownNow();
        blockingExecutor.shutdownNow();
    }
}
