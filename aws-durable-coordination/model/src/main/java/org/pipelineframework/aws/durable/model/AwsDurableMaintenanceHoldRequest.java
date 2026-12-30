package org.pipelineframework.aws.durable.model;

import java.util.Objects;
import java.util.Optional;

/**
 * Wire payload for {@link AwsDurableOperation#PLACE_MAINTENANCE_HOLD}.
 *
 * <p>Proactive holds are always explicitly caller-initiated around a planned cutover (either by
 * cutover automation or an operator runbook). {@code ttlSeconds} bounds the fail-safe recovery
 * lease; callers normally invoke {@link AwsDurableOperation#RELEASE_MAINTENANCE_HOLD} immediately
 * after cutover finishes.</p>
 */
public record AwsDurableMaintenanceHoldRequest(
    Optional<String> circuitIdentity,
    String holdId,
    String owner,
    String reason,
    long ttlSeconds
) {
    public AwsDurableMaintenanceHoldRequest {
        circuitIdentity = AwsDurableValidation.optional(circuitIdentity, "circuitIdentity");
        holdId = AwsDurableValidation.required(holdId, "holdId");
        owner = AwsDurableValidation.required(owner, "owner");
        reason = AwsDurableValidation.required(reason, "reason");
        if (ttlSeconds <= 0L) {
            throw new IllegalArgumentException("ttlSeconds must be positive");
        }
    }
}
