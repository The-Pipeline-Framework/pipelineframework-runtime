package org.pipelineframework.orchestrator;

import java.util.Objects;
import java.util.Optional;

import org.pipelineframework.runtime.core.resilience.CircuitIdentity;

/**
 * Query for authoritative proactive maintenance hold state and drain/quiesce readiness.
 */
public record MaintenanceHoldQuery(
    Optional<String> circuitIdentity,
    Optional<String> tenantId,
    Optional<String> pipelineId
) {
    public MaintenanceHoldQuery {
        circuitIdentity = normalizeOptional(circuitIdentity, "circuitIdentity");
        tenantId = normalizeOptional(tenantId, "tenantId");
        pipelineId = normalizeOptional(pipelineId, "pipelineId");
        if (circuitIdentity.isEmpty() && (tenantId.isEmpty() || pipelineId.isEmpty())) {
            throw new IllegalArgumentException(
                "Either circuitIdentity or both tenantId and pipelineId must be specified");
        }
        MaintenanceHoldScopeValidation.validateScopedIdentity(circuitIdentity, tenantId, pipelineId);
    }

    public CircuitIdentity targetCircuitIdentity() {
        return circuitIdentity
            .map(CircuitIdentity::new)
            .orElseGet(() -> CircuitIdentity.forExecutionScope(tenantId.orElseThrow(), pipelineId.orElseThrow()));
    }

    private static Optional<String> normalizeOptional(Optional<String> value, String name) {
        return Objects.requireNonNull(value, name + " must not be null")
            .map(String::trim)
            .filter(trimmed -> !trimmed.isEmpty());
    }
}
