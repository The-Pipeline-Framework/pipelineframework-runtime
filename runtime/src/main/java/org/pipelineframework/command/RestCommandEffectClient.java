package org.pipelineframework.command;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Instant;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.CompletionException;

import io.smallrye.mutiny.Uni;
import jakarta.annotation.PreDestroy;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.inject.Instance;
import jakarta.inject.Inject;
import org.pipelineframework.config.pipeline.PipelineJson;
import org.pipelineframework.orchestrator.ControlPlaneSecretResolver;
import org.pipelineframework.orchestrator.PipelineOrchestratorConfig;
import org.pipelineframework.orchestrator.TransitionWorkerSignature;
import org.pipelineframework.orchestrator.WorkerAuthorityResolver;
import org.pipelineframework.orchestrator.WorkerRestRequestSigner;
import org.pipelineframework.orchestrator.WorkerSecretSupport;
import tools.jackson.core.StreamReadFeature;
import tools.jackson.databind.DeserializationFeature;

/**
 * Signed, non-retrying worker HTTP client for Coordinator-brokered Command effect operations
 * ({@code command-effects-authority-v1}).
 *
 * <p>Mirrors {@code RestAwaitLifecycleClient}: signs every POST with the worker's HMAC secret and
 * optional {@link WorkerRestRequestSigner} (AWS SigV4 for Lambda Function URLs), never retries on
 * ambiguous transport outcomes, and never includes raw credentials or tokens in errors.</p>
 */
@ApplicationScoped
public class RestCommandEffectClient {
    @Inject PipelineOrchestratorConfig config;
    @Inject ControlPlaneSecretResolver secrets;
    @Inject org.eclipse.microprofile.context.ThreadContext requestContext;
    @Inject Instance<WorkerRestRequestSigner> requestSigner;

    private volatile HttpClient http;

    public RestCommandEffectClient() {
    }

    /** Explicit constructor for unit and contract tests. */
    public RestCommandEffectClient(
        PipelineOrchestratorConfig config,
        ControlPlaneSecretResolver secrets,
        Instance<WorkerRestRequestSigner> requestSigner
    ) {
        this.config = Objects.requireNonNull(config, "config must not be null");
        this.secrets = Objects.requireNonNull(secrets, "secrets must not be null");
        this.requestSigner = requestSigner;
    }

    public Uni<CommandEffectResponse> send(
        URI coordinator,
        String credentialRef,
        String path,
        Object requestPayload
    ) {
        return Uni.createFrom().deferred(() -> {
            URI origin;
            String secret;
            byte[] body;
            HttpRequest httpRequest;
            try {
                origin = WorkerAuthorityResolver.requireOrigin(coordinator, config.worker().allowLoopbackHttp());
                secret = WorkerSecretSupport.resolve(
                    null, credentialRef, secrets, "unused", "worker credential reference");
                body = PipelineJson.mapper().writeValueAsBytes(requestPayload);
                String timestamp = Instant.now().toString();
                String nonce = UUID.randomUUID().toString();
                String signature = TransitionWorkerSignature.sign(
                    secret, RestCommandEffectProtocol.METHOD, path, timestamp, nonce, body);
                httpRequest = WorkerRestRequestSigner.finish(
                    requestSigner,
                    HttpRequest.newBuilder(origin.resolve(path))
                        .timeout(config.workerRest().requestTimeout())
                        .header("Content-Type", "application/json")
                        .header(TransitionWorkerSignature.TIMESTAMP_HEADER, timestamp)
                        .header(TransitionWorkerSignature.NONCE_HEADER, nonce)
                        .header(TransitionWorkerSignature.SIGNATURE_HEADER, signature)
                        .POST(HttpRequest.BodyPublishers.ofByteArray(body)),
                    body);
            } catch (CommandEffectStoreException failure) {
                return Uni.createFrom().failure(failure);
            } catch (RuntimeException failure) {
                return Uni.createFrom().failure(new CommandEffectStoreException(
                    "Failed preparing signed Coordinator command-effect request", failure));
            }
            var signal = org.pipelineframework.runtime.RuntimeAdapterBootstrap.captureRequestExecutor(
                requestContext == null ? Runnable::run : requestContext.currentContextExecutor());
            return Uni.createFrom().completionStage(() -> client().sendAsync(httpRequest, HttpResponse.BodyHandlers.ofByteArray()))
                .onFailure().transform(RestCommandEffectClient::transportFailure)
                .map(RestCommandEffectClient::decodeResponse)
                .emitOn(signal);
        });
    }

    private static CommandEffectResponse decodeResponse(HttpResponse<byte[]> response) {
        int status = response.statusCode();
        if (status == 409) {
            throw new CommandEffectConflictException(
                "Coordinator reported a Command effect optimistic concurrency or state conflict (HTTP 409)", null);
        }
        if (status == 413) {
            throw new CommandEffectPayloadTooLargeException(
                "Coordinator rejected Command effect payload as exceeding size limit (HTTP 413)");
        }
        if (status == 401) {
            throw new CommandEffectStoreException(
                "Coordinator rejected worker authentication for Command effect authority (HTTP 401)");
        }
        if (status == 403) {
            throw new CommandEffectStoreException(
                "Coordinator denied worker scope for Command effect authority (HTTP 403)");
        }
        if (status == 404) {
            throw new CommandEffectStoreException(
                "Coordinator Command effect resource or endpoint was not found (HTTP 404)");
        }
        if (status >= 500) {
            throw new CommandEffectStoreException(
                "Coordinator Command effect store was unavailable (HTTP " + status + ")");
        }
        if (status < 200 || status >= 300) {
            throw new CommandEffectStoreException(
                "Coordinator rejected Command effect request (HTTP " + status + ")");
        }
        try {
            CommandEffectResponse value = PipelineJson.mapper().readerFor(CommandEffectResponse.class)
                .with(DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
                .with(StreamReadFeature.STRICT_DUPLICATE_DETECTION)
                .readValue(response.body() == null ? new byte[0] : response.body());
            if (value == null) {
                throw new CommandEffectStoreException("Missing Coordinator Command effect response");
            }
            return value;
        } catch (CommandEffectStoreException failure) {
            throw failure;
        } catch (RuntimeException malformed) {
            throw new CommandEffectStoreException("Malformed Coordinator Command effect response", malformed);
        }
    }

    private static Throwable transportFailure(Throwable failure) {
        Throwable root = failure;
        while (root instanceof CompletionException && root.getCause() != null) {
            root = root.getCause();
        }
        if (root instanceof CommandEffectStoreException) {
            return root;
        }
        return new CommandEffectStoreException("Coordinator Command effect request failed over HTTP", root);
    }

    private HttpClient client() {
        if (http == null) {
            synchronized (this) {
                if (http == null) {
                    http = HttpClient.newBuilder()
                        .followRedirects(HttpClient.Redirect.NEVER)
                        .connectTimeout(config.workerRest().connectTimeout())
                        .build();
                }
            }
        }
        return http;
    }

    @PreDestroy
    public void close() {
        HttpClient current = http;
        if (current != null) {
            current.close();
        }
    }
}
