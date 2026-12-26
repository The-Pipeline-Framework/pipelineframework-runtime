package org.pipelineframework.orchestrator.release;

import java.util.Objects;

/** Immutable historical authority for one successful conditional deactivation; replay never deactivates again. */
public record DeactivationOperationReceipt(
    int schemaVersion,
    String operationKey,
    String deactivationId,
    String tenantId,
    String pipelineId,
    String deactivatedActivationId,
    String deactivatedContractVersion,
    String deactivatedReleaseVersion,
    PipelineReleaseEvidence deactivatedReleaseIdentity,
    long deactivatedAtEpochMs) {

    public DeactivationOperationReceipt {
        if (schemaVersion != 1) {
            throw new IllegalArgumentException("Unsupported deactivation receipt schemaVersion " + schemaVersion);
        }
        for (String value : new String[] {
            operationKey,
            deactivationId,
            tenantId,
            pipelineId,
            deactivatedActivationId,
            deactivatedContractVersion,
            deactivatedReleaseVersion
        }) {
            if (value == null || value.isBlank()) {
                throw new IllegalArgumentException("Deactivation receipt identity must not be blank");
            }
        }
        Objects.requireNonNull(deactivatedReleaseIdentity, "deactivatedReleaseIdentity");
        PipelineReleaseDescriptor descriptor = deactivatedReleaseIdentity.descriptor();
        if (!pipelineId.equals(descriptor.pipelineId())
            || !deactivatedContractVersion.equals(descriptor.contractVersion())
            || !deactivatedReleaseVersion.equals(descriptor.releaseVersion())) {
            throw new IllegalArgumentException("Deactivation receipt pin differs from immutable Release evidence");
        }
        if (deactivatedAtEpochMs <= 0) {
            throw new IllegalArgumentException("deactivatedAtEpochMs must be positive");
        }
    }

    void requireIntent(DeactivationOperationCommand command, CurrentActivationEvent expected) {
        if (!operationKey.equals(command.operationKey())
            || !tenantId.equals(command.tenantId())
            || !pipelineId.equals(command.pipelineId())
            || !deactivatedActivationId.equals(expected.activationId())
            || !deactivatedContractVersion.equals(expected.contractVersion())
            || !deactivatedReleaseVersion.equals(expected.releaseVersion())
            || !deactivatedReleaseIdentity.equals(expected.immutableReleaseIdentity())) {
            throw new IllegalStateException("Deactivation operation key is already bound to a different expected activation");
        }
    }
}
