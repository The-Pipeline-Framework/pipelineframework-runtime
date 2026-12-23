package org.pipelineframework.orchestrator;

import java.util.Optional;
import java.util.function.Function;

import io.smallrye.common.annotation.Blocking;
import io.smallrye.mutiny.Uni;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.inject.Instance;
import jakarta.inject.Inject;
import jakarta.ws.rs.Consumes;
import jakarta.ws.rs.HeaderParam;
import jakarta.ws.rs.POST;
import jakarta.ws.rs.Path;
import jakarta.ws.rs.Produces;
import jakarta.ws.rs.core.MediaType;
import jakarta.ws.rs.core.Response;
import org.pipelineframework.command.CommandEffectClaimDispatchRequest;
import org.pipelineframework.command.CommandEffectConflictException;
import org.pipelineframework.command.CommandEffectCreateAttemptRequest;
import org.pipelineframework.command.CommandEffectCreatePendingRequest;
import org.pipelineframework.command.CommandEffectErrorResponse;
import org.pipelineframework.command.CommandEffectFindRequest;
import org.pipelineframework.command.CommandEffectForbiddenException;
import org.pipelineframework.command.CommandEffectMarkDispatchingRequest;
import org.pipelineframework.command.CommandEffectMarkOutcomeRequest;
import org.pipelineframework.command.CommandEffectMarkSucceededRequest;
import org.pipelineframework.command.CommandEffectNotFoundException;
import org.pipelineframework.command.CommandEffectPayloadTooLargeException;
import org.pipelineframework.command.CommandEffectReconcileSucceededRequest;
import org.pipelineframework.command.CommandEffectResponse;
import org.pipelineframework.command.CommandEffectValidationException;
import org.pipelineframework.command.CoordinatorCommandEffectBackend;
import org.pipelineframework.command.RestCommandEffectProtocol;
import org.pipelineframework.config.pipeline.PipelineJson;
import org.pipelineframework.connector.CommandRecoveryBinding;
import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import tools.jackson.core.StreamReadFeature;
import tools.jackson.databind.DeserializationFeature;

/**
 * Default-disabled, worker-authenticated Coordinator endpoint brokering durable Command effect
 * revisions over signed worker authority ({@code command-effects-authority-v1}).
 *
 * <p>Tenant and release scope are derived exclusively from the verified registered worker identity;
 * caller-supplied tenant or binding scope mismatches fail closed with HTTP 403 before touching storage.</p>
 */
@ApplicationScoped
@Path(RestCommandEffectProtocol.ROOT)
@Consumes(MediaType.APPLICATION_JSON)
@Produces(MediaType.APPLICATION_JSON)
public class RestCommandEffectResource {
    static final int MAX_REQUEST_BODY_BYTES = 300 * 1024;

    @Inject PipelineOrchestratorConfig config;
    @Inject PipelineOrchestratorBudgetsConfig budgetsConfig;
    @Inject RegisteredRestWorkerTargets workers;
    @Inject ControlPlaneSecretResolver secrets;
    @Inject Instance<CoordinatorCommandEffectBackend> backends;
    @Inject Instance<CoordinatorStepUsageRecorder> stepUsageRecorders;
    @Inject org.eclipse.microprofile.context.ThreadContext requestContext;

    CoordinatorCommandEffectBackend directBackend;
    CoordinatorStepUsageRecorder directStepUsageRecorder;
    private final TransitionWorkerNonceReplayGuard nonces = new TransitionWorkerNonceReplayGuard();

    public RestCommandEffectResource() {
    }

    /** Explicit constructor for unit, contract, and end-to-end tests without CDI field injection. */
    public RestCommandEffectResource(
        PipelineOrchestratorConfig config,
        PipelineOrchestratorBudgetsConfig budgetsConfig,
        RegisteredRestWorkerTargets workers,
        ControlPlaneSecretResolver secrets,
        CoordinatorCommandEffectBackend directBackend
    ) {
        this.config = config;
        this.budgetsConfig = budgetsConfig;
        this.workers = workers;
        this.secrets = secrets;
        this.directBackend = directBackend;
    }

    @POST @Path(RestCommandEffectProtocol.FIND_RESOURCE_PATH) @Blocking
    public Uni<Response> find(
        @HeaderParam(TransitionWorkerSignature.TIMESTAMP_HEADER) String timestamp,
        @HeaderParam(TransitionWorkerSignature.NONCE_HEADER) String nonce,
        @HeaderParam(TransitionWorkerSignature.SIGNATURE_HEADER) String signature,
        byte[] body
    ) {
        return handle(
            RestCommandEffectProtocol.FIND_PATH,
            CommandEffectFindRequest.class,
            CommandEffectFindRequest::workerId,
            CommandEffectFindRequest::entryId,
            CommandEffectFindRequest::requestedTenantId,
            req -> Optional.empty(),
            false,
            false,
            timestamp, nonce, signature, body,
            (auth, req, backend) -> backend.find(auth, req));
    }

    @POST @Path(RestCommandEffectProtocol.CREATE_PENDING_RESOURCE_PATH) @Blocking
    public Uni<Response> createPending(
        @HeaderParam(TransitionWorkerSignature.TIMESTAMP_HEADER) String timestamp,
        @HeaderParam(TransitionWorkerSignature.NONCE_HEADER) String nonce,
        @HeaderParam(TransitionWorkerSignature.SIGNATURE_HEADER) String signature,
        byte[] body
    ) {
        return handle(
            RestCommandEffectProtocol.CREATE_PENDING_PATH,
            CommandEffectCreatePendingRequest.class,
            CommandEffectCreatePendingRequest::workerId,
            CommandEffectCreatePendingRequest::entryId,
            CommandEffectCreatePendingRequest::requestedTenantId,
            CommandEffectCreatePendingRequest::recoveryBinding,
            true,
            false,
            timestamp, nonce, signature, body,
            (auth, req, backend) -> backend.createPending(auth, req));
    }

    @POST @Path(RestCommandEffectProtocol.CREATE_ATTEMPT_RESOURCE_PATH) @Blocking
    public Uni<Response> createAttempt(
        @HeaderParam(TransitionWorkerSignature.TIMESTAMP_HEADER) String timestamp,
        @HeaderParam(TransitionWorkerSignature.NONCE_HEADER) String nonce,
        @HeaderParam(TransitionWorkerSignature.SIGNATURE_HEADER) String signature,
        byte[] body
    ) {
        return handle(
            RestCommandEffectProtocol.CREATE_ATTEMPT_PATH,
            CommandEffectCreateAttemptRequest.class,
            CommandEffectCreateAttemptRequest::workerId,
            CommandEffectCreateAttemptRequest::entryId,
            CommandEffectCreateAttemptRequest::requestedTenantId,
            CommandEffectCreateAttemptRequest::recoveryBinding,
            true,
            false,
            timestamp, nonce, signature, body,
            (auth, req, backend) -> backend.createAttempt(auth, req));
    }

    @POST @Path(RestCommandEffectProtocol.CLAIM_PENDING_DISPATCH_RESOURCE_PATH) @Blocking
    public Uni<Response> claimPendingDispatch(
        @HeaderParam(TransitionWorkerSignature.TIMESTAMP_HEADER) String timestamp,
        @HeaderParam(TransitionWorkerSignature.NONCE_HEADER) String nonce,
        @HeaderParam(TransitionWorkerSignature.SIGNATURE_HEADER) String signature,
        byte[] body
    ) {
        return handle(
            RestCommandEffectProtocol.CLAIM_PENDING_DISPATCH_PATH,
            CommandEffectClaimDispatchRequest.class,
            CommandEffectClaimDispatchRequest::workerId,
            CommandEffectClaimDispatchRequest::entryId,
            req -> Optional.of(req.expected().tenantId()),
            req -> Optional.of(req.expected()),
            true,
            false,
            timestamp, nonce, signature, body,
            (auth, req, backend) -> backend.claimPendingDispatch(auth, req));
    }

    @POST @Path(RestCommandEffectProtocol.RECONCILE_SUCCEEDED_RESOURCE_PATH) @Blocking
    public Uni<Response> reconcileSucceeded(
        @HeaderParam(TransitionWorkerSignature.TIMESTAMP_HEADER) String timestamp,
        @HeaderParam(TransitionWorkerSignature.NONCE_HEADER) String nonce,
        @HeaderParam(TransitionWorkerSignature.SIGNATURE_HEADER) String signature,
        byte[] body
    ) {
        return handle(
            RestCommandEffectProtocol.RECONCILE_SUCCEEDED_PATH,
            CommandEffectReconcileSucceededRequest.class,
            CommandEffectReconcileSucceededRequest::workerId,
            CommandEffectReconcileSucceededRequest::entryId,
            req -> Optional.of(req.expected().tenantId()),
            req -> Optional.of(req.expected()),
            false,
            true,
            timestamp, nonce, signature, body,
            (auth, req, backend) -> backend.reconcileSucceeded(auth, req));
    }

    @POST @Path(RestCommandEffectProtocol.MARK_DISPATCHING_RESOURCE_PATH) @Blocking
    public Uni<Response> markDispatching(
        @HeaderParam(TransitionWorkerSignature.TIMESTAMP_HEADER) String timestamp,
        @HeaderParam(TransitionWorkerSignature.NONCE_HEADER) String nonce,
        @HeaderParam(TransitionWorkerSignature.SIGNATURE_HEADER) String signature,
        byte[] body
    ) {
        return handle(
            RestCommandEffectProtocol.MARK_DISPATCHING_PATH,
            CommandEffectMarkDispatchingRequest.class,
            CommandEffectMarkDispatchingRequest::workerId,
            CommandEffectMarkDispatchingRequest::entryId,
            CommandEffectMarkDispatchingRequest::requestedTenantId,
            req -> Optional.empty(),
            true,
            false,
            timestamp, nonce, signature, body,
            (auth, req, backend) -> backend.markDispatching(auth, req));
    }

    @POST @Path(RestCommandEffectProtocol.MARK_SUCCEEDED_RESOURCE_PATH) @Blocking
    public Uni<Response> markSucceeded(
        @HeaderParam(TransitionWorkerSignature.TIMESTAMP_HEADER) String timestamp,
        @HeaderParam(TransitionWorkerSignature.NONCE_HEADER) String nonce,
        @HeaderParam(TransitionWorkerSignature.SIGNATURE_HEADER) String signature,
        byte[] body
    ) {
        return handle(
            RestCommandEffectProtocol.MARK_SUCCEEDED_PATH,
            CommandEffectMarkSucceededRequest.class,
            CommandEffectMarkSucceededRequest::workerId,
            CommandEffectMarkSucceededRequest::entryId,
            CommandEffectMarkSucceededRequest::requestedTenantId,
            req -> Optional.empty(),
            false,
            true,
            timestamp, nonce, signature, body,
            (auth, req, backend) -> backend.markSucceeded(auth, req));
    }

    @POST @Path(RestCommandEffectProtocol.MARK_OUTCOME_RESOURCE_PATH) @Blocking
    public Uni<Response> markOutcome(
        @HeaderParam(TransitionWorkerSignature.TIMESTAMP_HEADER) String timestamp,
        @HeaderParam(TransitionWorkerSignature.NONCE_HEADER) String nonce,
        @HeaderParam(TransitionWorkerSignature.SIGNATURE_HEADER) String signature,
        byte[] body
    ) {
        return handle(
            RestCommandEffectProtocol.MARK_OUTCOME_PATH,
            CommandEffectMarkOutcomeRequest.class,
            CommandEffectMarkOutcomeRequest::workerId,
            CommandEffectMarkOutcomeRequest::entryId,
            CommandEffectMarkOutcomeRequest::requestedTenantId,
            req -> Optional.empty(),
            false,
            true,
            timestamp, nonce, signature, body,
            (auth, req, backend) -> backend.markOutcome(auth, req));
    }

    private <T> Uni<Response> handle(
        String path,
        Class<T> type,
        Function<T, String> workerIdExtractor,
        Function<T, String> entryIdExtractor,
        Function<T, Optional<String>> requestedTenantExtractor,
        Function<T, Optional<CommandRecoveryBinding>> recoveryBindingExtractor,
        boolean requireHealthyWorker,
        boolean terminalSettlement,
        String timestamp,
        String nonce,
        String signature,
        byte[] body,
        BackendOperation<T> operation
    ) {
        Optional<CoordinatorCommandEffectBackend> backendOpt = activeBackend();
        if (!enabled() || backendOpt.isEmpty()) {
            return response(Response.Status.NOT_FOUND);
        }
        if (body != null && body.length > MAX_REQUEST_BODY_BYTES) {
            return errorResponse(Response.Status.REQUEST_ENTITY_TOO_LARGE,
                CommandEffectErrorResponse.CODE_PAYLOAD_TOO_LARGE,
                "Command effect request exceeds maximum allowed bytes");
        }
        if (timestamp == null || nonce == null || nonce.isBlank() || signature == null || signature.isBlank()) {
            return response(Response.Status.UNAUTHORIZED);
        }
        long received;
        try {
            received = TransitionWorkerSignature.parseTimestamp(timestamp);
        } catch (RuntimeException malformed) {
            return response(Response.Status.UNAUTHORIZED);
        }
        long now = System.currentTimeMillis();
        long tolerance = Math.max(0L, config.workerRest().signatureTolerance().toMillis());
        if (received < now - tolerance || received > now + tolerance) {
            return response(Response.Status.UNAUTHORIZED);
        }
        if (body == null || body.length == 0) {
            return response(Response.Status.UNAUTHORIZED);
        }
        Optional<AuthIdentity> identityOpt = extractAuthIdentity(body);
        if (identityOpt.isEmpty()) {
            return response(Response.Status.UNAUTHORIZED);
        }
        AuthIdentity identity = identityOpt.orElseThrow();
        CoordinatorCommandEffectBackend backend = backendOpt.orElseThrow();
        var signal = signalContext();
        return authenticate(
                identity.workerId(), identity.entryId(), identity.tenantHint(), path, timestamp, received, now, tolerance,
                nonce, signature, body, requireHealthyWorker)
            .chain(authenticatedOpt -> {
                if (authenticatedOpt.isEmpty()) {
                    return response(Response.Status.UNAUTHORIZED);
                }
                RegisteredRestWorkerTargets.AuthenticatedCommandWorker auth = authenticatedOpt.orElseThrow();
                int payloadCap = effectiveMaxPayloadBytes(auth.tenantId(), terminalSettlement);
                if (payloadCap > 0 && body.length > payloadCap) {
                    return errorResponse(Response.Status.REQUEST_ENTITY_TOO_LARGE,
                        CommandEffectErrorResponse.CODE_PAYLOAD_TOO_LARGE,
                        "Command effect request exceeds configured payload budget");
                }
                T request;
                try {
                    request = decode(body, type);
                } catch (RuntimeException failure) {
                    return errorResponse(Response.Status.BAD_REQUEST,
                        CommandEffectErrorResponse.CODE_BAD_REQUEST, "Malformed command effect request");
                }
                if (!auth.workerId().equals(workerIdExtractor.apply(request))
                    || !auth.entryId().equals(entryIdExtractor.apply(request))
                    || !matchesVerifiedScope(auth, requestedTenantExtractor.apply(request), recoveryBindingExtractor.apply(request))) {
                    return response(Response.Status.FORBIDDEN);
                }
                return operation.apply(auth, request, backend)
                    .map(result -> Response.ok(result).build());
            })
            .onFailure(CommandEffectForbiddenException.class)
            .recoverWithItem(failure -> Response.status(Response.Status.FORBIDDEN).build())
            .onFailure(CommandEffectConflictException.class)
            .recoverWithItem(failure -> Response.status(Response.Status.CONFLICT)
                .entity(new CommandEffectErrorResponse(
                    CommandEffectErrorResponse.CODE_CONFLICT, "Command effect conflict"))
                .build())
            .onFailure(CommandEffectNotFoundException.class)
            .recoverWithItem(failure -> Response.status(Response.Status.NOT_FOUND)
                .entity(new CommandEffectErrorResponse(
                    CommandEffectErrorResponse.CODE_NOT_FOUND, "Command effect record not found"))
                .build())
            .onFailure(CommandEffectPayloadTooLargeException.class)
            .recoverWithItem(failure -> Response.status(Response.Status.REQUEST_ENTITY_TOO_LARGE)
                .entity(new CommandEffectErrorResponse(
                    CommandEffectErrorResponse.CODE_PAYLOAD_TOO_LARGE, "Command effect record exceeds maximum size"))
                .build())
            .onFailure(failure -> failure instanceof IllegalArgumentException
                || failure instanceof CommandEffectValidationException)
            .recoverWithItem(failure -> Response.status(Response.Status.BAD_REQUEST)
                .entity(new CommandEffectErrorResponse(
                    CommandEffectErrorResponse.CODE_BAD_REQUEST, "Invalid command effect request"))
                .build())
            .onFailure()
            .recoverWithItem(failure -> Response.status(Response.Status.SERVICE_UNAVAILABLE)
                .entity(new CommandEffectErrorResponse(
                    CommandEffectErrorResponse.CODE_STORE_UNAVAILABLE, "Command effect store is unavailable"))
                .build())
            .emitOn(signal);
    }

    private boolean matchesVerifiedScope(
        RegisteredRestWorkerTargets.AuthenticatedCommandWorker auth,
        Optional<String> requestedTenantId,
        Optional<CommandRecoveryBinding> recoveryBinding
    ) {
        if (requestedTenantId != null && requestedTenantId.isPresent()
            && !auth.tenantId().equals(requestedTenantId.orElseThrow())) {
            return false;
        }
        if (recoveryBinding != null && recoveryBinding.isPresent()) {
            CommandRecoveryBinding binding = recoveryBinding.orElseThrow();
            return auth.tenantId().equals(binding.tenantId())
                && auth.pipelineId().equals(binding.pipelineId())
                && auth.contractVersion().equals(binding.contractVersion())
                && auth.releaseVersion().equals(binding.releaseVersion());
        }
        return true;
    }

    private int effectiveMaxPayloadBytes(String tenantId, boolean terminalSettlement) {
        CoordinatorStepUsageRecorder recorder = activeStepUsageRecorder();
        int cap = recorder != null
            ? recorder.effectiveMaxTransitionPayloadBytes(tenantId)
            : (budgetsConfig == null ? 0 : Math.max(0, budgetsConfig.maxTransitionPayloadBytes()));
        if (cap <= 0) {
            return MAX_REQUEST_BODY_BYTES;
        }
        // Terminal settlement (markSucceeded, reconcileSucceeded, markOutcome) carries JSON-escaped output
        // strings plus recovery/outcome metadata for an already-dispatched provider effect; grant 2x Lock 4
        // envelope headroom while still strictly clamping to DynamoDB's 300 KiB ceiling.
        long effective = terminalSettlement ? Math.max((long) cap, (long) cap * 2L) : cap;
        return (int) Math.min(effective, MAX_REQUEST_BODY_BYTES);
    }

    private CoordinatorStepUsageRecorder activeStepUsageRecorder() {
        if (directStepUsageRecorder != null) {
            return directStepUsageRecorder;
        }
        if (stepUsageRecorders != null && stepUsageRecorders.isResolvable()) {
            return stepUsageRecorders.get();
        }
        return null;
    }

    private Optional<CoordinatorCommandEffectBackend> activeBackend() {
        if (directBackend != null) {
            return directBackend.isConfigured() ? Optional.of(directBackend) : Optional.empty();
        }
        if (backends == null || backends.isUnsatisfied()) {
            return Optional.empty();
        }
        CoordinatorCommandEffectBackend selected = null;
        for (CoordinatorCommandEffectBackend candidate : backends) {
            if (candidate != null && candidate.isConfigured()) {
                if (selected != null) {
                    return Optional.empty();
                }
                selected = candidate;
            }
        }
        return Optional.ofNullable(selected);
    }

    private boolean enabled() {
        return config != null
            && config.mode() == OrchestratorMode.QUEUE_ASYNC
            && RegisteredRestWorkerTargets.enabled(config);
    }

    private Uni<Optional<RegisteredRestWorkerTargets.AuthenticatedCommandWorker>> authenticate(
        String workerId,
        String entryId,
        Optional<String> tenantHint,
        String path,
        String timestamp,
        long received,
        long now,
        long tolerance,
        String nonce,
        String signature,
        byte[] body,
        boolean requireHealthyWorker
    ) {
        return Uni.createFrom().deferred(() -> workers.commandEffectAuthority(
                workerId, entryId, tenantHint, requireHealthyWorker))
            .map(auth -> {
                String secret = WorkerSecretSupport.resolve(
                    null, auth.credentialRef(), secrets, "unused", "retained worker credential reference");
                String expected = TransitionWorkerSignature.sign(
                    secret, RestCommandEffectProtocol.METHOD, path, timestamp, nonce, body);
                if (!TransitionWorkerSignature.matches(expected, signature)) {
                    return Optional.<RegisteredRestWorkerTargets.AuthenticatedCommandWorker>empty();
                }
                String scopedNonce = auth.tenantId().length() + ":" + auth.tenantId()
                    + workerId.length() + ":" + workerId
                    + entryId.length() + ":" + entryId
                    + path.length() + ":" + path
                    + nonce;
                if (!nonces.accept(scopedNonce, received, now, tolerance)) {
                    return Optional.<RegisteredRestWorkerTargets.AuthenticatedCommandWorker>empty();
                }
                return Optional.of(auth);
            })
            .onFailure().recoverWithItem(Optional.empty());
    }

    private static Optional<AuthIdentity> extractAuthIdentity(byte[] body) {
        try {
            AuthIdentity identity = PipelineJson.mapper().readerFor(AuthIdentity.class)
                .with(StreamReadFeature.STRICT_DUPLICATE_DETECTION)
                .readValue(body);
            if (identity == null
                || identity.workerId() == null || identity.workerId().isBlank()
                || !identity.workerId().equals(identity.workerId().trim())
                || identity.entryId() == null || identity.entryId().isBlank()
                || !identity.entryId().equals(identity.entryId().trim())) {
                return Optional.empty();
            }
            return Optional.of(identity);
        } catch (RuntimeException malformed) {
            return Optional.empty();
        }
    }

    @JsonIgnoreProperties(ignoreUnknown = true)
    private record AuthIdentity(
        String workerId,
        String entryId,
        String requestedTenantId,
        AuthTenantHolder expected,
        AuthTenantHolder recoveryBinding
    ) {
        Optional<String> tenantHint() {
            String raw = requestedTenantId != null ? requestedTenantId
                : (expected != null && expected.tenantId() != null ? expected.tenantId()
                    : (recoveryBinding != null ? recoveryBinding.tenantId() : null));
            if (raw == null || raw.isBlank() || !raw.equals(raw.trim())) {
                return Optional.empty();
            }
            return Optional.of(raw);
        }
    }

    @JsonIgnoreProperties(ignoreUnknown = true)
    private record AuthTenantHolder(String tenantId) {
    }

    private java.util.concurrent.Executor signalContext() {
        return org.pipelineframework.runtime.RuntimeAdapterBootstrap.captureRequestExecutor(
            requestContext == null ? Runnable::run : requestContext.currentContextExecutor());
    }

    private static <T> T decode(byte[] body, Class<T> type) {
        try {
            T value = PipelineJson.mapper().readerFor(type)
                .with(DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
                .with(StreamReadFeature.STRICT_DUPLICATE_DETECTION)
                .readValue(body == null ? new byte[0] : body);
            if (value == null) {
                throw new IllegalArgumentException("Request is required");
            }
            return value;
        } catch (tools.jackson.core.JacksonException failure) {
            throw new IllegalArgumentException("Malformed command effect request", failure);
        }
    }

    private static Uni<Response> response(Response.Status status) {
        return Uni.createFrom().item(Response.status(status).build());
    }

    private static Uni<Response> errorResponse(Response.Status status, String code, String message) {
        return Uni.createFrom().item(Response.status(status)
            .entity(new CommandEffectErrorResponse(code, message))
            .build());
    }

    @FunctionalInterface
    private interface BackendOperation<T> {
        Uni<CommandEffectResponse> apply(
            RegisteredRestWorkerTargets.AuthenticatedCommandWorker auth,
            T request,
            CoordinatorCommandEffectBackend backend);
    }
}
