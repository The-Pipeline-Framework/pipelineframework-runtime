package org.pipelineframework.orchestrator;

/**
 * SPI for optional {@link PipelineReleaseArtifactStore} backends (for example S3 in {@code pipelineframework-runtime-aws}).
 */
public interface PipelineReleaseArtifactStoreProvider {

    /**
     * Returns the configuration provider name handled by this factory (for example {@code "s3"}).
     *
     * @return provider name
     */
    String providerName();

    /**
     * Creates a release artifact store for the supplied orchestrator configuration.
     *
     * @param orchestratorConfig orchestrator configuration
     * @return configured store
     */
    PipelineReleaseArtifactStore create(PipelineOrchestratorConfig orchestratorConfig);
}
