package org.pipelineframework.orchestrator;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.time.Instant;
import java.util.Optional;

import io.smallrye.mutiny.Uni;
import jakarta.ws.rs.core.Response;
import org.junit.jupiter.api.Test;
import org.pipelineframework.runtime.core.resilience.SharedCircuitHold;
import org.pipelineframework.runtime.core.resilience.SharedCircuitHoldConflictException;
import org.pipelineframework.runtime.core.resilience.SharedCircuitStatus;

class HostedMaintenanceHoldAdminResourceTest {

    @Test
    void enforcesDisabledGateBearerAuthTenantIsolationAndConflictMapping() {
        PipelineOrchestratorConfig config = mock(PipelineOrchestratorConfig.class);
        PipelineOrchestratorConfig.AdminConfig admin = mock(PipelineOrchestratorConfig.AdminConfig.class);
        PipelineControlPlane controlPlane = mock(PipelineControlPlane.class);

        HostedMaintenanceHoldAdminResource resource = new HostedMaintenanceHoldAdminResource();
        resource.orchestratorConfig = config;
        resource.controlPlane = controlPlane;
        resource.secretResolver = mock(ControlPlaneSecretResolver.class);

        // 1. Default disabled -> 404 NOT_FOUND
        when(config.admin()).thenReturn(admin);
        when(admin.enabled()).thenReturn(false);
        Response disabled = resource.observeHold("tenant-a", "orders", null, "Bearer secret").await().indefinitely();
        assertEquals(404, disabled.getStatus());

        // 2. Enabled -> wrong/missing bearer token -> 401 UNAUTHORIZED
        when(admin.enabled()).thenReturn(true);
        when(admin.adminToken()).thenReturn(Optional.of("top-secret-token"));
        when(admin.adminTokenRef()).thenReturn(Optional.empty());
        Response unauth = resource.observeHold("tenant-a", "orders", null, "Bearer wrong").await().indefinitely();
        assertEquals(401, unauth.getStatus());

        // 3. Cross-tenant execution scope tampering -> 400 BAD_REQUEST before touching controlPlane
        Response tampered = resource.placeHold(
            "tenant-a",
            "Bearer top-secret-token",
            new HostedMaintenanceHoldAdminResource.PlaceMaintenanceHoldRequest(
                "execution:tenant-b:orders", null, "h1", "ops", "cutover", 30L))
            .await().indefinitely();
        assertEquals(400, tampered.getStatus());
        verify(controlPlane, never()).placeMaintenanceHold(any());

        // 4. Valid authorized place -> 200 OK; conflicting hold -> 409 CONFLICT
        Instant now = Instant.parse("2026-12-30T15:00:00Z");
        MaintenanceHoldObservation obs = new MaintenanceHoldObservation(
            "execution:tenant-a:orders",
            SharedCircuitStatus.HELD,
            Optional.of(new SharedCircuitHold("h1", "ops", "cutover", now, now.plusSeconds(30))),
            now,
            Optional.of(now.plusMillis(1500)),
            false,
            0,
            0,
            false);
        when(controlPlane.placeMaintenanceHold(any())).thenReturn(Uni.createFrom().item(obs));
        Response placed = resource.placeHold(
            "tenant-a",
            "Bearer top-secret-token",
            new HostedMaintenanceHoldAdminResource.PlaceMaintenanceHoldRequest(
                null, "orders", "h1", "ops", "cutover", 30L))
            .await().indefinitely();
        assertEquals(200, placed.getStatus());

        when(controlPlane.placeMaintenanceHold(any()))
            .thenReturn(Uni.createFrom().failure(new SharedCircuitHoldConflictException("already held")));
        Response conflict = resource.placeHold(
            "tenant-a",
            "Bearer top-secret-token",
            new HostedMaintenanceHoldAdminResource.PlaceMaintenanceHoldRequest(
                null, "orders", "h2", "ops", "cutover", 30L))
            .await().indefinitely();
        assertEquals(409, conflict.getStatus());
    }
}
