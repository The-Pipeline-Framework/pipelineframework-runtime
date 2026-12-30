package org.pipelineframework.aws.durable.model;

import java.util.Optional;

/**
 * Wire payload for {@link AwsDurableOperation#RELEASE_MAINTENANCE_HOLD}.
 */
public record AwsDurableMaintenanceHoldReleaseRequest(
    Optional<String> circuitIdentity,
    Optional<String> expectedHoldId
) {
    public AwsDurableMaintenanceHoldReleaseRequest {
        circuitIdentity = AwsDurableValidation.optional(circuitIdentity, "circuitIdentity");
        expectedHoldId = AwsDurableValidation.optional(expectedHoldId, "expectedHoldId");
    }
}
