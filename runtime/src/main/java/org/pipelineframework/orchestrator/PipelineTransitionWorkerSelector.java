package org.pipelineframework.orchestrator;

import jakarta.annotation.PostConstruct;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.inject.Instance;
import jakarta.inject.Inject;
import java.util.Optional;

/**
 * Selects the transition worker from configured remote targets.
 */
@ApplicationScoped
public class PipelineTransitionWorkerSelector {

    @Inject
    PipelineOrchestratorConfig orchestratorConfig;

    @Inject
    RestPipelineTransitionWorker restWorker;

    @Inject
    Instance<PipelineTransitionWorker> transitionWorkers;

    PipelineTransitionWorker grpcWorker;

    PipelineTransitionWorker sqsWorker;

    @Inject
    RegisteredRestWorkerTargets registeredTargets;

    @PostConstruct
    void validateConfiguredTargets() {
        Optional.ofNullable(registeredTargets).ifPresent(RegisteredRestWorkerTargets::validateConfiguration);
        if (RegisteredRestWorkerTargets.enabled(orchestratorConfig)) return;
        boolean restEnabled = orchestratorConfig.workerRest().isEnabled();
        boolean grpcEnabled = orchestratorConfig.workerGrpc().isEnabled();
        boolean sqsEnabled = orchestratorConfig.workerSqs().isEnabled();
        int remoteTargets = remoteTargetCount(restEnabled, grpcEnabled, sqsEnabled);
        validateRemoteWorkerRequirement(remoteTargets);
        validateStartup(restEnabled, grpcEnabled, sqsEnabled);
    }

    /**
     * Selects a remote worker when exactly one remote target is configured; otherwise uses the local worker.
     *
     * @param localWorker local in-process worker
     * @return selected worker
     */
    public PipelineTransitionWorker select(PipelineTransitionWorker localWorker) {
        if (RegisteredRestWorkerTargets.enabled(orchestratorConfig)) return registeredTargets;
        boolean restEnabled = orchestratorConfig.workerRest().isEnabled();
        boolean grpcEnabled = orchestratorConfig.workerGrpc().isEnabled();
        boolean sqsEnabled = orchestratorConfig.workerSqs().isEnabled();
        int remoteTargets = remoteTargetCount(restEnabled, grpcEnabled, sqsEnabled);
        if (remoteTargets == 0) {
            return localWorker;
        }
        if (restEnabled) {
            return restWorker;
        }
        if (grpcEnabled) {
            return requireGrpcWorker();
        }
        return requireSqsWorker();
    }

    private PipelineTransitionWorker requireGrpcWorker() {
        return requireOptionalWorker(
            grpcWorker,
            "grpc",
            "Multiple gRPC PipelineTransitionWorker beans registered for pipeline.orchestrator.worker.grpc",
            "pipeline.orchestrator.worker.grpc.endpoint requires "
                + "org.pipelineframework:pipelineframework-runtime-grpc on the classpath");
    }

    private PipelineTransitionWorker requireSqsWorker() {
        return requireOptionalWorker(
            sqsWorker,
            "sqs",
            "Multiple SQS PipelineTransitionWorker beans registered for pipeline.orchestrator.worker.sqs",
            "pipeline.orchestrator.worker.sqs.request-queue-url requires "
                + "org.pipelineframework:pipelineframework-runtime-aws on the classpath");
    }

    private PipelineTransitionWorker requireOptionalWorker(
        PipelineTransitionWorker directOverride,
        String providerName,
        String duplicateMessage,
        String missingMessage
    ) {
        if (directOverride != null) {
            return directOverride;
        }
        if (transitionWorkers != null) {
            java.util.List<PipelineTransitionWorker> resolved = transitionWorkers.stream()
                .filter(worker -> providerName.equalsIgnoreCase(worker.providerName()))
                .toList();
            if (resolved.size() > 1) {
                throw new IllegalStateException(duplicateMessage);
            }
            if (resolved.size() == 1) {
                return resolved.getFirst();
            }
        }
        throw new IllegalStateException(missingMessage);
    }

    private int remoteTargetCount(boolean restEnabled, boolean grpcEnabled, boolean sqsEnabled) {
        int remoteTargets = (restEnabled ? 1 : 0) + (grpcEnabled ? 1 : 0) + (sqsEnabled ? 1 : 0);
        if (remoteTargets > 1) {
            throw new IllegalStateException("Ambiguous transition worker target: configure only one of "
                + "pipeline.orchestrator.worker.rest.base-url, pipeline.orchestrator.worker.grpc.endpoint, "
                + "or pipeline.orchestrator.worker.sqs.request-queue-url");
        }
        return remoteTargets;
    }

    private void validateStartup(boolean restEnabled, boolean grpcEnabled, boolean sqsEnabled) {
        validateIfEnabled(restEnabled, restWorker);
        if (grpcEnabled) {
            validateIfEnabled(true, requireGrpcWorker());
        }
        if (sqsEnabled) {
            validateIfEnabled(true, requireSqsWorker());
        }
    }

    private void validateRemoteWorkerRequirement(int remoteTargets) {
        PipelineOrchestratorConfig.ControlPlaneConfig controlPlane = orchestratorConfig.controlPlane();
        if (controlPlane == null || !controlPlane.enabled() || !controlPlane.requireRemoteWorker()) {
            return;
        }
        if (remoteTargets == 0) {
            throw new IllegalStateException("pipeline.orchestrator.control-plane.require-remote-worker=true requires "
                + "one configured transition worker target: pipeline.orchestrator.worker.rest.base-url, "
                + "pipeline.orchestrator.worker.grpc.endpoint, or pipeline.orchestrator.worker.sqs.request-queue-url");
        }
    }

    private void validateIfEnabled(boolean enabled, PipelineTransitionWorker worker) {
        if (!enabled) {
            return;
        }
        worker.startupValidationError(orchestratorConfig).ifPresent(message -> {
            throw new IllegalStateException(message);
        });
    }
}
