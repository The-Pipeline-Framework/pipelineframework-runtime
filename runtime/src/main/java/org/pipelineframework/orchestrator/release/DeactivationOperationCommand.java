package org.pipelineframework.orchestrator.release;

/** A caller-keyed conditional deactivation request scoped by tenant and Pipeline. */
public record DeactivationOperationCommand(
    String operationKey,
    String tenantId,
    String pipelineId,
    long deactivatedAtEpochMs) {
    public DeactivationOperationCommand {
        if (operationKey == null || operationKey.isBlank()) {
            throw new IllegalArgumentException("operationKey must not be blank");
        }
        if (tenantId == null || tenantId.isBlank()) {
            throw new IllegalArgumentException("tenantId must not be blank");
        }
        if (pipelineId == null || pipelineId.isBlank()) {
            throw new IllegalArgumentException("pipelineId must not be blank");
        }
        if (deactivatedAtEpochMs <= 0) {
            throw new IllegalArgumentException("deactivatedAtEpochMs must be positive");
        }
    }
}
