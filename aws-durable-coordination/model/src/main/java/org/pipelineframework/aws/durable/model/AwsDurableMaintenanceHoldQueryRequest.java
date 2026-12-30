package org.pipelineframework.aws.durable.model;

import java.util.Optional;

/**
 * JSON wire payload for {@link AwsDurableOperation#READ_MAINTENANCE_HOLD}.
 */
public record AwsDurableMaintenanceHoldQueryRequest(
    Optional<String> circuitIdentity
) {
    public AwsDurableMaintenanceHoldQueryRequest {
        circuitIdentity = (circuitIdentity == null ? Optional.<String>empty() : circuitIdentity)
            .map(String::trim)
            .filter(value -> !value.isEmpty());
    }
}
