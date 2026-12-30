package org.pipelineframework.orchestrator;

import java.util.Optional;

import org.pipelineframework.runtime.core.resilience.CircuitIdentity;

/**
 * Enforces canonical {@code execution:<tenant>:<pipeline>} syntax and cross-tenant scope isolation
 * when an explicit {@code circuitIdentity} is supplied on maintenance hold commands/queries.
 */
final class MaintenanceHoldScopeValidation {

    private MaintenanceHoldScopeValidation() {
    }

    static void validateScopedIdentity(
        Optional<String> circuitIdentity,
        Optional<String> tenantId,
        Optional<String> pipelineId
    ) {
        if (circuitIdentity.isEmpty()) {
            return;
        }
        CircuitIdentity resolved = new CircuitIdentity(circuitIdentity.orElseThrow());
        Optional<CircuitIdentity.ExecutionScope> parsedScope = CircuitIdentity.parseExecutionScope(resolved);
        if (parsedScope.isEmpty()) {
            return;
        }
        CircuitIdentity.ExecutionScope scope = parsedScope.orElseThrow();
        if (tenantId.isPresent() && !scope.tenantId().equals(tenantId.orElseThrow())) {
            throw new IllegalArgumentException(
                "circuitIdentity execution scope does not match tenantId");
        }
        if (pipelineId.isPresent() && !scope.pipelineId().equals(pipelineId.orElseThrow())) {
            throw new IllegalArgumentException(
                "circuitIdentity execution scope does not match pipelineId");
        }
    }
}
