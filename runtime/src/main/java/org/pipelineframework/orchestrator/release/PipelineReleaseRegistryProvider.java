package org.pipelineframework.orchestrator.release;

import org.pipelineframework.orchestrator.PipelineOrchestratorConfig;

/**
 * SPI for optional {@link PipelineReleaseRegistry} backends (for example DynamoDB in {@code pipelineframework-runtime-aws}).
 */
public interface PipelineReleaseRegistryProvider {

    /**
     * Returns the configuration provider name handled by this factory (for example {@code "dynamo"}).
     *
     * @return provider name
     */
    String providerName();

    /**
     * Creates a release registry for the supplied orchestrator configuration.
     *
     * @param orchestratorConfig orchestrator configuration
     * @return configured registry
     */
    PipelineReleaseRegistry create(PipelineOrchestratorConfig orchestratorConfig);
}
