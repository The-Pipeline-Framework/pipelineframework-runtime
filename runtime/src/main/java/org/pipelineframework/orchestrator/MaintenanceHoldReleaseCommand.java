package org.pipelineframework.orchestrator;

import java.util.Objects;
import java.util.Optional;

import org.pipelineframework.runtime.core.resilience.CircuitIdentity;

/**
 * Explicit caller command to release an active proactive maintenance hold.
 */
public record MaintenanceHoldReleaseCommand(
    Optional<String> circuitIdentity,
    Optional<String> tenantId,
    Optional<String> pipelineId,
    Optional<String> expectedHoldId
) {
    public MaintenanceHoldReleaseCommand {
        circuitIdentity = normalizeOptional(circuitIdentity, "circuitIdentity");
        tenantId = normalizeOptional(tenantId, "tenantId");
        pipelineId = normalizeOptional(pipelineId, "pipelineId");
        expectedHoldId = normalizeStrictOptional(expectedHoldId, "expectedHoldId");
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

    private static Optional<String> normalizeStrictOptional(Optional<String> value, String name) {
        Objects.requireNonNull(value, name + " must not be null");
        if (value.isEmpty()) {
            return Optional.empty();
        }
        String trimmed = value.orElseThrow().trim();
        if (trimmed.isEmpty()) {
            throw new IllegalArgumentException(name + " must not be blank when present");
        }
        return Optional.of(trimmed);
    }
}
