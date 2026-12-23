package org.pipelineframework.orchestrator;

import java.util.Optional;

import io.smallrye.config.ConfigMapping;

/**
 * Optional generalized remote worker authority settings ({@code pipeline.orchestrator.worker.authority.*})
 * shared by Coordinator-brokered worker boundaries ({@code await-authority-v1} and
 * {@code command-effects-authority-v1}), with fallback to legacy
 * {@code pipeline.orchestrator.worker.await-authority.*}.
 *
 * <p>Kept as a dedicated {@link ConfigMapping} rather than adding an abstract method to
 * {@link PipelineOrchestratorConfig.WorkerConfig} so external implementations of {@code WorkerConfig}
 * (such as CLI local-dev configs) remain source- and binary-compatible.</p>
 */
@ConfigMapping(prefix = "pipeline.orchestrator.worker.authority")
public interface WorkerAuthorityConfig extends PipelineOrchestratorConfig.WorkerAwaitAuthorityConfig {

    /**
     * Trusted Coordinator origin configured by the deployment owner.
     *
     * @return Coordinator origin URL
     */
    @Override
    Optional<String> baseUrl();

    /**
     * Worker identity retained by the selected Release entry binding.
     *
     * @return retained worker identifier
     */
    @Override
    Optional<String> workerId();

    /**
     * Declared immutable Release entry identity.
     *
     * @return declared entry identifier
     */
    @Override
    Optional<String> entryId();
}
