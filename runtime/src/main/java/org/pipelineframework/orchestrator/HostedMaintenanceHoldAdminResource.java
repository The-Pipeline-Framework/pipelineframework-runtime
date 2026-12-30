package org.pipelineframework.orchestrator;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.time.Duration;
import java.util.Optional;

import io.smallrye.common.annotation.Blocking;
import io.smallrye.mutiny.Uni;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;
import jakarta.ws.rs.Consumes;
import jakarta.ws.rs.GET;
import jakarta.ws.rs.HeaderParam;
import jakarta.ws.rs.POST;
import jakarta.ws.rs.Path;
import jakarta.ws.rs.PathParam;
import jakarta.ws.rs.Produces;
import jakarta.ws.rs.QueryParam;
import jakarta.ws.rs.core.MediaType;
import jakarta.ws.rs.core.Response;
import org.pipelineframework.runtime.core.resilience.SharedCircuitHoldConflictException;

/**
 * Default-disabled bearer-authenticated admin API for explicit caller-initiated proactive
 * maintenance holds and drain-barrier observation.
 */
@ApplicationScoped
@Path("/tpf/admin/tenants/{tenantId}/maintenance/holds")
@Consumes(MediaType.APPLICATION_JSON)
@Produces(MediaType.APPLICATION_JSON)
public class HostedMaintenanceHoldAdminResource {

    private static final String AUTHORIZATION_HEADER = "Authorization";
    private static final String BEARER_PREFIX = "Bearer ";

    @Inject
    PipelineOrchestratorConfig orchestratorConfig;

    @Inject
    PipelineControlPlane controlPlane;

    @Inject
    ControlPlaneSecretResolver secretResolver;

    @POST
    @Blocking
    public Uni<Response> placeHold(
        @PathParam("tenantId") String tenantId,
        @HeaderParam(AUTHORIZATION_HEADER) String authorization,
        PlaceMaintenanceHoldRequest request
    ) {
        Optional<Response> guard = guard(tenantId, authorization);
        if (guard.isPresent()) {
            return Uni.createFrom().item(guard.orElseThrow());
        }
        if (request == null) {
            return Uni.createFrom().item(Response.status(Response.Status.BAD_REQUEST)
                .entity("Maintenance hold request body is required").build());
        }
        if (request.ttlSeconds() <= 0L) {
            return Uni.createFrom().item(Response.status(Response.Status.BAD_REQUEST)
                .entity("ttlSeconds must be positive").build());
        }
        MaintenanceHoldCommand command;
        try {
            command = new MaintenanceHoldCommand(
                Optional.ofNullable(request.circuitIdentity()),
                Optional.of(tenantId),
                Optional.ofNullable(request.pipelineId()),
                request.holdId(),
                request.owner(),
                request.reason(),
                Duration.ofSeconds(request.ttlSeconds()));
        } catch (IllegalArgumentException | NullPointerException invalid) {
            return Uni.createFrom().item(Response.status(Response.Status.BAD_REQUEST)
                .entity(invalid.getMessage()).build());
        }
        return mapResponse(controlPlane.placeMaintenanceHold(command));
    }

    @POST
    @Path("/release")
    @Blocking
    public Uni<Response> releaseHold(
        @PathParam("tenantId") String tenantId,
        @HeaderParam(AUTHORIZATION_HEADER) String authorization,
        ReleaseMaintenanceHoldRequest request
    ) {
        Optional<Response> guard = guard(tenantId, authorization);
        if (guard.isPresent()) {
            return Uni.createFrom().item(guard.orElseThrow());
        }
        if (request == null) {
            return Uni.createFrom().item(Response.status(Response.Status.BAD_REQUEST)
                .entity("Maintenance hold release request body is required").build());
        }
        MaintenanceHoldReleaseCommand command;
        try {
            command = new MaintenanceHoldReleaseCommand(
                Optional.ofNullable(request.circuitIdentity()),
                Optional.of(tenantId),
                Optional.ofNullable(request.pipelineId()),
                Optional.ofNullable(request.expectedHoldId()));
        } catch (IllegalArgumentException | NullPointerException invalid) {
            return Uni.createFrom().item(Response.status(Response.Status.BAD_REQUEST)
                .entity(invalid.getMessage()).build());
        }
        return mapResponse(controlPlane.releaseMaintenanceHold(command));
    }

    @GET
    @Blocking
    public Uni<Response> observeHold(
        @PathParam("tenantId") String tenantId,
        @QueryParam("pipelineId") String pipelineId,
        @QueryParam("circuitIdentity") String circuitIdentity,
        @HeaderParam(AUTHORIZATION_HEADER) String authorization
    ) {
        Optional<Response> guard = guard(tenantId, authorization);
        if (guard.isPresent()) {
            return Uni.createFrom().item(guard.orElseThrow());
        }
        MaintenanceHoldQuery query;
        try {
            query = new MaintenanceHoldQuery(
                Optional.ofNullable(circuitIdentity),
                Optional.of(tenantId),
                Optional.ofNullable(pipelineId));
        } catch (IllegalArgumentException | NullPointerException invalid) {
            return Uni.createFrom().item(Response.status(Response.Status.BAD_REQUEST)
                .entity(invalid.getMessage()).build());
        }
        return mapResponse(controlPlane.observeMaintenanceHold(query));
    }

    private Uni<Response> mapResponse(Uni<MaintenanceHoldObservation> call) {
        return call
            .onItem().transform(result -> Response.ok(result).build())
            .onFailure(UnsupportedOperationException.class).recoverWithItem(failure ->
                Response.status(Response.Status.NOT_IMPLEMENTED).entity(failure.getMessage()).build())
            .onFailure(SharedCircuitHoldConflictException.class).recoverWithItem(failure ->
                Response.status(Response.Status.CONFLICT).entity(failure.getMessage()).build())
            .onFailure(IllegalStateException.class).recoverWithItem(failure ->
                Response.status(Response.Status.CONFLICT).entity(failure.getMessage()).build())
            .onFailure(IllegalArgumentException.class).recoverWithItem(failure ->
                Response.status(Response.Status.BAD_REQUEST).entity(failure.getMessage()).build());
    }

    private Optional<Response> guard(String tenantId, String authorization) {
        if (!enabled()) {
            return Optional.of(Response.status(Response.Status.NOT_FOUND).build());
        }
        if (tenantId == null || tenantId.isBlank()) {
            return Optional.of(Response.status(Response.Status.BAD_REQUEST).entity("tenantId is required").build());
        }
        return authenticate(authorization);
    }

    private Optional<Response> authenticate(String authorization) {
        if (authorization == null || !authorization.startsWith(BEARER_PREFIX)) {
            return Optional.of(Response.status(Response.Status.UNAUTHORIZED).build());
        }
        String presented = authorization.substring(BEARER_PREFIX.length()).trim();
        if (presented.isBlank()) {
            return Optional.of(Response.status(Response.Status.UNAUTHORIZED).build());
        }
        String expected;
        try {
            expected = WorkerSecretSupport.resolve(
                orchestratorConfig.admin().adminToken(),
                orchestratorConfig.admin().adminTokenRef(),
                secretResolver,
                "pipeline.orchestrator.admin.admin-token",
                "pipeline.orchestrator.admin.admin-token-ref");
        } catch (RuntimeException e) {
            return Optional.of(Response.status(Response.Status.SERVICE_UNAVAILABLE)
                .entity("Execution admin token is unavailable").build());
        }
        if (!MessageDigest.isEqual(
            expected.getBytes(StandardCharsets.UTF_8),
            presented.getBytes(StandardCharsets.UTF_8))) {
            return Optional.of(Response.status(Response.Status.UNAUTHORIZED).build());
        }
        return Optional.empty();
    }

    private boolean enabled() {
        return orchestratorConfig != null
            && orchestratorConfig.admin() != null
            && orchestratorConfig.admin().enabled();
    }

    public record PlaceMaintenanceHoldRequest(
        String circuitIdentity,
        String pipelineId,
        String holdId,
        String owner,
        String reason,
        long ttlSeconds
    ) {
    }

    public record ReleaseMaintenanceHoldRequest(
        String circuitIdentity,
        String pipelineId,
        String expectedHoldId
    ) {
    }
}
