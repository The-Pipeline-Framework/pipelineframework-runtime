package org.pipelineframework.orchestrator;

import org.pipelineframework.orchestrator.worker.PipelineWorkerCapability;
import java.io.IOException;
import java.util.List;

import tools.jackson.databind.ObjectMapper;
import jakarta.annotation.PostConstruct;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;
import jakarta.ws.rs.HeaderParam;
import jakarta.ws.rs.Consumes;
import jakarta.ws.rs.GET;
import jakarta.ws.rs.POST;
import jakarta.ws.rs.Path;
import jakarta.ws.rs.Produces;
import jakarta.ws.rs.core.MediaType;
import jakarta.ws.rs.core.Response;

import io.smallrye.mutiny.Uni;
import io.smallrye.common.annotation.Blocking;
import org.eclipse.microprofile.config.inject.ConfigProperty;
import org.jboss.logging.Logger;
import org.pipelineframework.PipelineExecutionService;
import org.pipelineframework.config.pipeline.PipelineJson;
import org.pipelineframework.awaitable.AwaitValueOperationExecutor;
import org.pipelineframework.awaitable.AwaitValueOperationRequest;
import org.pipelineframework.awaitable.AwaitValueOperationFailure;
import org.pipelineframework.awaitable.CommandCompletionRejectedException;

/**
 * Default-disabled REST endpoint for executing transition worker commands.
 */
@ApplicationScoped
@Path(RestTransitionWorkerProtocol.RESOURCE_ROOT)
@Consumes(MediaType.APPLICATION_JSON)
@Produces(MediaType.APPLICATION_JSON)
public class RestTransitionWorkerResource {

    private static final Logger LOG = Logger.getLogger(RestTransitionWorkerResource.class);
    private static final ObjectMapper JSON = PipelineJson.mapper();

    @Inject
    @ConfigProperty(name = "pipeline.host.read-only", defaultValue = "false")
    boolean readOnlyHost;

    @Inject
    PipelineOrchestratorConfig orchestratorConfig;

    @Inject
    PipelineOrchestratorBudgetsConfig budgetsConfig;

    @Inject
    PipelineExecutionService executionService;

    @Inject
    org.eclipse.microprofile.context.ThreadContext requestThreadContext;

    @Inject
    PipelineReleaseIdentityResolver identityResolver;

    @Inject
    ControlPlaneSecretResolver secretResolver;

    @Inject
    AwaitValueOperationExecutor awaitValueOperations;

    @Inject
    org.pipelineframework.runtime.PipelineShutdownCoordinator shutdownCoordinator;

    private final TransitionWorkerNonceReplayGuard nonceReplayGuard = new TransitionWorkerNonceReplayGuard();

    @PostConstruct
    void validateServerConfig() {
        if (readOnlyHost) {
            if (orchestratorConfig != null && orchestratorConfig.workerRest().serverEnabled()) {
                throw new IllegalStateException(
                    "pipeline.host.read-only=true cannot be combined with "
                        + "pipeline.orchestrator.worker.rest.server-enabled=true");
            }
            return;
        }
        if (!orchestratorConfig.workerRest().serverEnabled()) {
            return;
        }
        if (!RestTransitionWorkerProtocol.EXECUTE_PATH.equals(orchestratorConfig.workerRest().path())) {
            throw new IllegalStateException("REST transition worker server only supports "
                + "pipeline.orchestrator.worker.rest.path=" + RestTransitionWorkerProtocol.EXECUTE_PATH);
        }
        if (!RestTransitionWorkerProtocol.CAPABILITIES_PATH.equals(
            orchestratorConfig.workerRest().capabilitiesPath())) {
            throw new IllegalStateException("REST transition worker server only supports "
                + "pipeline.orchestrator.worker.rest.capabilities-path="
                + RestTransitionWorkerProtocol.CAPABILITIES_PATH);
        }
        WorkerSecretSupport.validationError(
            orchestratorConfig.workerRest().sharedSecret(),
            orchestratorConfig.workerRest().sharedSecretRef(),
            "pipeline.orchestrator.worker.rest.shared-secret",
            "pipeline.orchestrator.worker.rest.shared-secret-ref",
            "pipeline.orchestrator.worker.rest.server-enabled=true")
            .ifPresent(message -> {
                throw new IllegalStateException(message);
            });
    }

    @POST
    @Path(RestTransitionWorkerProtocol.EXECUTE_RESOURCE_PATH)
    @Blocking
    public Uni<Response> execute(
        @HeaderParam(TransitionWorkerSignature.TIMESTAMP_HEADER) String timestamp,
        @HeaderParam(TransitionWorkerSignature.NONCE_HEADER) String nonce,
        @HeaderParam(TransitionWorkerSignature.SIGNATURE_HEADER) String signature,
        byte[] body
    ) {
        if (readOnlyHost || !orchestratorConfig.workerRest().serverEnabled()) {
            return Uni.createFrom().item(Response.status(Response.Status.NOT_FOUND).build());
        }
        int payloadCap = budgetsConfig == null
            ? 0
            : Math.max(0, budgetsConfig.maxTransitionPayloadBytes());
        if (payloadCap > 0 && body != null && body.length > payloadCap) {
            return Uni.createFrom().item(Response.status(Response.Status.REQUEST_ENTITY_TOO_LARGE)
                .entity(ControlPlaneRejectionCode.TRANSITION_PAYLOAD_TOO_LARGE)
                .build());
        }
        Response authFailure = authenticate(
            RestTransitionWorkerProtocol.EXECUTE_METHOD,
            RestTransitionWorkerProtocol.EXECUTE_PATH,
            timestamp,
            nonce,
            signature,
            body);
        if (authFailure != null) {
            return Uni.createFrom().item(authFailure);
        }
        TransitionCommandEnvelope envelope;
        try {
            envelope = JSON.readValue(body == null ? new byte[0] : body, TransitionCommandEnvelope.class);
        } catch (tools.jackson.core.JacksonException e) {
            return Uni.createFrom().item(Response.status(Response.Status.BAD_REQUEST).build());
        }
        if (envelope == null) {
            return Uni.createFrom().item(Response.status(Response.Status.BAD_REQUEST).build());
        }
        // Provider completions may carry another, already terminated CDI request context.
        // Restore this HTTP request for response filters without blocking or replacing its lifecycle.
        java.util.concurrent.Executor threadContext = requestThreadContext.currentContextExecutor();
        // CDI restoration alone does not restore Vert.x's request-local context.
        // Response processing must also return to this request's context instead
        // of inheriting the provider callback's (possibly terminated) context.
        java.util.concurrent.Executor responseContext =
            org.pipelineframework.runtime.RuntimeAdapterBootstrap.captureRequestExecutor(threadContext);
        org.pipelineframework.runtime.PipelineShutdownCoordinator.DrainPermit permit = null;
        if (shutdownCoordinator != null) {
            var permitOpt = shutdownCoordinator.tryAcquire();
            if (permitOpt.isEmpty()) {
                return Uni.createFrom().item(Response.status(Response.Status.SERVICE_UNAVAILABLE).build());
            }
            permit = permitOpt.orElseThrow();
        }
        final org.pipelineframework.runtime.PipelineShutdownCoordinator.DrainPermit activePermit = permit;
        TransitionLoggingContext.Snapshot previousMdc = TransitionLoggingContext.enter(envelope);
        Uni<TransitionResultEnvelope> transition;
        try {
            transition = executionService.executePortableTransition(envelope);
        } catch (Throwable failure) {
            if (activePermit != null) {
                activePermit.close();
            }
            TransitionLoggingContext.logTransitionFailure(LOG, envelope, envelope.currentStepIndex(), failure);
            return Uni.createFrom().failure(failure);
        } finally {
            TransitionLoggingContext.restore(previousMdc);
        }
        if (transition == null) {
            if (activePermit != null) {
                activePermit.close();
            }
            IllegalStateException failure = new IllegalStateException(
                "PipelineExecutionService returned null transition result");
            TransitionLoggingContext.logTransitionFailure(LOG, envelope, envelope.currentStepIndex(), failure);
            return Uni.createFrom().failure(failure);
        }
        Uni<Response> result = transition
            .onFailure().invoke(failure ->
                TransitionLoggingContext.logTransitionFailure(LOG, envelope, envelope.currentStepIndex(), failure))
            .emitOn(responseContext)
            .onItem().transform(wire -> Response.ok(wire.toWireResult()).build());
        return activePermit == null ? result : result.onTermination().invoke(activePermit::close);
    }

    /** Executes typed value conversion only; this endpoint cannot admit or commit completion. */
    @POST
    @Path(RestTransitionWorkerProtocol.AWAIT_VALUE_OPERATION_RESOURCE_PATH)
    @Blocking
    public Uni<Response> executeAwaitValueOperation(
        @HeaderParam(TransitionWorkerSignature.TIMESTAMP_HEADER) String timestamp,
        @HeaderParam(TransitionWorkerSignature.NONCE_HEADER) String nonce,
        @HeaderParam(TransitionWorkerSignature.SIGNATURE_HEADER) String signature,
        byte[] body
    ) {
        if (readOnlyHost || !orchestratorConfig.workerRest().serverEnabled()) {
            return Uni.createFrom().item(Response.status(Response.Status.NOT_FOUND).build());
        }
        int payloadCap = budgetsConfig == null
            ? 0
            : Math.max(0, budgetsConfig.maxTransitionPayloadBytes());
        if (payloadCap > 0 && body != null && body.length > payloadCap) {
            return Uni.createFrom().item(Response.status(Response.Status.REQUEST_ENTITY_TOO_LARGE)
                .entity(ControlPlaneRejectionCode.TRANSITION_PAYLOAD_TOO_LARGE)
                .build());
        }
        Response authFailure = authenticate(RestTransitionWorkerProtocol.AWAIT_VALUE_OPERATION_METHOD,
            RestTransitionWorkerProtocol.AWAIT_VALUE_OPERATION_PATH, timestamp, nonce, signature, body);
        if (authFailure != null) return Uni.createFrom().item(authFailure);
        if (!awaitValueOperations.supported()) {
            return Uni.createFrom().item(Response.status(Response.Status.NOT_FOUND).build());
        }
        AwaitValueOperationRequest request;
        try {
            request = JSON.readerFor(AwaitValueOperationRequest.class)
                .with(tools.jackson.databind.DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
                .readValue(body == null ? new byte[0] : body);
        } catch (tools.jackson.core.JacksonException failure) {
            return Uni.createFrom().item(Response.status(Response.Status.BAD_REQUEST).build());
        }
        if (request == null) return Uni.createFrom().item(Response.status(Response.Status.BAD_REQUEST).build());
        java.util.concurrent.Executor responseContext =
            org.pipelineframework.runtime.RuntimeAdapterBootstrap.captureRequestExecutor(
                requestThreadContext.currentContextExecutor());
        return awaitValueOperations.execute(request).emitOn(responseContext)
            .map(result -> Response.ok(result).build())
            .onFailure(CommandCompletionRejectedException.class)
            .recoverWithItem(failure -> Response.status(422).entity(new AwaitValueOperationFailure(
                request.operation(), request.operationId(), request.requestDigest(),
                AwaitValueOperationFailure.Code.COMMAND_COMPLETION_REJECTED)).build())
            .onFailure(IllegalArgumentException.class)
            .recoverWithItem(Response.status(Response.Status.BAD_REQUEST).build());
    }

    @GET
    @Path(RestTransitionWorkerProtocol.CAPABILITIES_RESOURCE_PATH)
    @Blocking
    public Uni<Response> capabilities(
        @HeaderParam(TransitionWorkerSignature.TIMESTAMP_HEADER) String timestamp,
        @HeaderParam(TransitionWorkerSignature.NONCE_HEADER) String nonce,
        @HeaderParam(TransitionWorkerSignature.SIGNATURE_HEADER) String signature
    ) {
        if (readOnlyHost || !orchestratorConfig.workerRest().serverEnabled()) {
            return Uni.createFrom().item(Response.status(Response.Status.NOT_FOUND).build());
        }
        Response authFailure = authenticate(
            RestTransitionWorkerProtocol.CAPABILITIES_METHOD,
            RestTransitionWorkerProtocol.CAPABILITIES_PATH,
            timestamp,
            nonce,
            signature,
            new byte[0]);
        if (authFailure != null) {
            return Uni.createFrom().item(authFailure);
        }
        return Uni.createFrom().item(Response.ok(capability()).build());
    }

    private PipelineWorkerCapability capability() {
        PipelineBundleCapabilities capabilities = identityResolver.capabilities();
        List<String> protocols = capabilities.transitionWorkerProtocols();
        if (awaitValueOperations.supported()) {
            protocols = java.util.stream.Stream.concat(protocols.stream(),
                java.util.stream.Stream.of(AwaitValueOperationRequest.CAPABILITY)).distinct().toList();
        }
        if (executionService.supportsCanonicalTransitions()) {
            protocols = java.util.stream.Stream.concat(protocols.stream(), java.util.stream.Stream.of("canonical-transition-values-v1")).distinct().toList();
        }
        if (executionService.supportsRemoteAwaitAuthority()) {
            protocols = java.util.stream.Stream.concat(protocols.stream(), java.util.stream.Stream.of("await-authority-v1")).distinct().toList();
        }
        if (executionService.supportsRemoteCommandAuthority()) {
            protocols = java.util.stream.Stream.concat(protocols.stream(),
                java.util.stream.Stream.of(org.pipelineframework.command.CommandStepSupport.COMMAND_AUTHORITY_CAPABILITY)).distinct().toList();
        }
        if (executionService.supportsCoordinatorCommandEffectAuthority()) {
            protocols = java.util.stream.Stream.concat(protocols.stream(),
                java.util.stream.Stream.of(org.pipelineframework.command.RestCommandEffectProtocol.PROTOCOL_CAPABILITY)).distinct().toList();
        }
        return new PipelineWorkerCapability(
            PipelineWorkerCapability.PROTOCOL_VERSION,
            "rest",
            identityResolver.pipelineId(orchestratorConfig),
            identityResolver.contractVersion(),
            identityResolver.releaseVersion(orchestratorConfig),
            identityResolver.artifactId(orchestratorConfig),
            identityResolver.artifactDigest(orchestratorConfig),
            List.of(TransitionPayloadEncoding.JSON),
            protocols);
    }

    private Response authenticate(
        String method,
        String path,
        String timestamp,
        String nonce,
        String signature,
        byte[] body
    ) {
        String secret;
        try {
            secret = WorkerSecretSupport.resolve(
                orchestratorConfig.workerRest().sharedSecret(),
                orchestratorConfig.workerRest().sharedSecretRef(),
                secretResolver,
                "pipeline.orchestrator.worker.rest.shared-secret",
                "pipeline.orchestrator.worker.rest.shared-secret-ref");
        } catch (RuntimeException e) {
            return Response.status(Response.Status.SERVICE_UNAVAILABLE)
                .entity("REST transition worker shared secret is unavailable").build();
        }
        if (timestamp == null || timestamp.isBlank()
            || nonce == null || nonce.isBlank()
            || signature == null || signature.isBlank()) {
            return Response.status(Response.Status.UNAUTHORIZED).build();
        }
        long timestampEpochMs;
        try {
            timestampEpochMs = TransitionWorkerSignature.parseTimestamp(timestamp);
        } catch (IllegalArgumentException e) {
            return Response.status(Response.Status.UNAUTHORIZED).build();
        }
        long now = System.currentTimeMillis();
        long toleranceMs = Math.max(0L, orchestratorConfig.workerRest().signatureTolerance().toMillis());
        if (Math.abs(now - timestampEpochMs) > toleranceMs) {
            return Response.status(Response.Status.UNAUTHORIZED).build();
        }
        String expected = TransitionWorkerSignature.sign(
            secret,
            method,
            path,
            timestamp,
            nonce,
            body == null ? new byte[0] : body);
        if (!TransitionWorkerSignature.matches(expected, signature)) {
            return Response.status(Response.Status.UNAUTHORIZED).build();
        }
        if (!nonceReplayGuard.accept(nonce, timestampEpochMs, now, toleranceMs)) {
            return Response.status(Response.Status.UNAUTHORIZED).build();
        }
        return null;
    }
}
