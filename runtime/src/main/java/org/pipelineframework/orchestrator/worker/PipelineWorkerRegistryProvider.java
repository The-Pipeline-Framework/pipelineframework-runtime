package org.pipelineframework.orchestrator.worker;

import org.pipelineframework.orchestrator.PipelineOrchestratorConfig;

/**
 * SPI for optional {@link PipelineWorkerRegistry} backends (for example DynamoDB in {@code pipelineframework-runtime-aws}).
 */
public interface PipelineWorkerRegistryProvider {

    /**
     * Returns the configuration provider name handled by this factory (for example {@code "dynamo"}).
     *
     * @return provider name
     */
    String providerName();

    /**
     * Creates a worker registry for the supplied orchestrator configuration.
     *
     * @param orchestratorConfig orchestrator configuration
     * @return configured registry
     */
    PipelineWorkerRegistry create(PipelineOrchestratorConfig orchestratorConfig);
}
