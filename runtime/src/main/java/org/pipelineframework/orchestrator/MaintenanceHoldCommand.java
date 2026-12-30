package org.pipelineframework.orchestrator;

import java.time.Duration;
import java.util.Objects;
import java.util.Optional;

import org.pipelineframework.runtime.core.resilience.CircuitIdentity;
import org.pipelineframework.runtime.core.resilience.SharedCircuitHoldRequest;

/**
 * Explicit caller command to place or renew a bounded proactive maintenance hold.
 *
 * <p>Proactive holds are always explicitly invoked (by cutover automation or an operator runbook)
 * and never activate automatically on dependency failures. Either {@code circuitIdentity} or both
 * {@code tenantId} and {@code pipelineId} must be specified. {@code ttl} bounds the fail-safe
 * recovery lease if the caller crashes before releasing.</p>
 */
public record MaintenanceHoldCommand(
    Optional<String> circuitIdentity,
    Optional<String> tenantId,
    Optional<String> pipelineId,
    String holdId,
    String owner,
    String reason,
    Duration ttl
) {
    public MaintenanceHoldCommand {
        circuitIdentity = normalizeOptional(circuitIdentity, "circuitIdentity");
        tenantId = normalizeOptional(tenantId, "tenantId");
        pipelineId = normalizeOptional(pipelineId, "pipelineId");
        holdId = requireText(holdId, "holdId");
        owner = requireText(owner, "owner");
        reason = requireText(reason, "reason");
        Objects.requireNonNull(ttl, "ttl must not be null");
        if (ttl.compareTo(Duration.ofMillis(1)) < 0) {
            throw new IllegalArgumentException("ttl must be at least 1ms");
        }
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

    public SharedCircuitHoldRequest toHoldRequest() {
        return new SharedCircuitHoldRequest(holdId, owner, reason, ttl);
    }

    public SharedCircuitHoldRequest toHoldRequest(Duration maxCumulativeDuration) {
        return new SharedCircuitHoldRequest(
            holdId, owner, reason, ttl, Optional.of(Objects.requireNonNull(maxCumulativeDuration, "maxCumulativeDuration")));
    }

    private static Optional<String> normalizeOptional(Optional<String> value, String name) {
        return Objects.requireNonNull(value, name + " must not be null")
            .map(String::trim)
            .filter(trimmed -> !trimmed.isEmpty());
    }

    private static String requireText(String value, String name) {
        Objects.requireNonNull(value, name + " must not be null");
        String trimmed = value.trim();
        if (trimmed.isEmpty()) {
            throw new IllegalArgumentException(name + " must not be blank");
        }
        return trimmed;
    }
}
