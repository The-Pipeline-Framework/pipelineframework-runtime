package org.pipelineframework.aws.durable.model;

import java.time.Instant;
import java.util.Objects;
import java.util.Optional;

/**
 * Wire payload returned in {@link AwsDurableActionResponse#resultJson()} for
 * {@link AwsDurableOperation#PLACE_MAINTENANCE_HOLD},
 * {@link AwsDurableOperation#RELEASE_MAINTENANCE_HOLD}, and
 * {@link AwsDurableOperation#READ_MAINTENANCE_HOLD}.
 */
public record AwsDurableMaintenanceHoldView(
    String circuitIdentity,
    String status,
    Optional<String> holdId,
    Optional<String> owner,
    Optional<String> reason,
    Optional<Instant> heldAt,
    Optional<Instant> expiresAt,
    Instant observedAt,
    Optional<Instant> cacheFenceExpiresAt,
    boolean cacheFenceSatisfied,
    int activeInFlightExecutions,
    int expiredLeaseExecutions,
    boolean drained
) {
    public AwsDurableMaintenanceHoldView {
        circuitIdentity = AwsDurableValidation.required(circuitIdentity, "circuitIdentity");
        status = AwsDurableValidation.required(status, "status");
        holdId = AwsDurableValidation.optional(holdId, "holdId");
        owner = AwsDurableValidation.optional(owner, "owner");
        reason = AwsDurableValidation.optional(reason, "reason");
        heldAt = Objects.requireNonNull(heldAt, "heldAt");
        expiresAt = Objects.requireNonNull(expiresAt, "expiresAt");
        observedAt = Objects.requireNonNull(observedAt, "observedAt");
        cacheFenceExpiresAt = Objects.requireNonNull(cacheFenceExpiresAt, "cacheFenceExpiresAt");
        if (activeInFlightExecutions < 0 || expiredLeaseExecutions < 0) {
            throw new IllegalArgumentException("Execution counts must not be negative");
        }
    }
}
