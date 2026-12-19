package org.pipelineframework.orchestrator;

import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.inject.Produces;

import org.pipelineframework.orchestrator.release.DynamoPipelineReleaseRegistry;
import org.pipelineframework.orchestrator.release.PipelineReleaseRegistry;
import org.pipelineframework.orchestrator.release.PipelineReleaseRegistryProvider;
import org.pipelineframework.orchestrator.worker.DynamoPipelineWorkerRegistry;
import org.pipelineframework.orchestrator.worker.PipelineWorkerRegistry;
import org.pipelineframework.orchestrator.worker.PipelineWorkerRegistryProvider;

/**
 * Registers S3 and DynamoDB release/worker runtime providers when {@code pipelineframework-runtime-aws} is present.
 */
@ApplicationScoped
public class AwsReleaseRuntimeProviders {

    @Produces
    @ApplicationScoped
    PipelineReleaseArtifactStoreProvider s3ArtifactStoreProvider() {
        return new PipelineReleaseArtifactStoreProvider() {
            @Override
            public String providerName() {
                return "s3";
            }

            @Override
            public PipelineReleaseArtifactStore create(PipelineOrchestratorConfig orchestratorConfig) {
                return new S3PipelineReleaseArtifactStore(
                    S3PipelineReleaseArtifactStore.newClient(orchestratorConfig),
                    S3PipelineReleaseArtifactStore.bucket(orchestratorConfig),
                    S3PipelineReleaseArtifactStore.prefix(orchestratorConfig));
            }
        };
    }

    @Produces
    @ApplicationScoped
    PipelineReleaseRegistryProvider dynamoReleaseRegistryProvider() {
        return new PipelineReleaseRegistryProvider() {
            @Override
            public String providerName() {
                return "dynamo";
            }

            @Override
            public PipelineReleaseRegistry create(PipelineOrchestratorConfig orchestratorConfig) {
                return new DynamoPipelineReleaseRegistry(orchestratorConfig);
            }
        };
    }

    @Produces
    @ApplicationScoped
    PipelineWorkerRegistryProvider dynamoWorkerRegistryProvider() {
        return new PipelineWorkerRegistryProvider() {
            @Override
            public String providerName() {
                return "dynamo";
            }

            @Override
            public PipelineWorkerRegistry create(PipelineOrchestratorConfig orchestratorConfig) {
                return new DynamoPipelineWorkerRegistry(orchestratorConfig);
            }
        };
    }
}
