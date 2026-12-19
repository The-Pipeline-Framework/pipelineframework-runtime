package org.pipelineframework.orchestrator;

import java.util.Optional;

import io.quarkus.arc.Unremovable;
import io.smallrye.config.ConfigMapping;
import io.smallrye.config.WithDefault;
import io.smallrye.config.WithName;

/**
 * Worker dispatch mode and asynchronous callback configuration under {@code pipeline.orchestrator.worker}.
 */
@ConfigMapping(prefix = "pipeline.orchestrator.worker")
@Unremovable
public interface PipelineOrchestratorWorkerDispatchConfig {

    /**
     * Synchronous REST wait ({@code SYNC_REST}) or asynchronous Lambda invoke with signed callback
     * ({@code ASYNC_LAMBDA_CALLBACK}).
     *
     * @return configured worker dispatch mode
     */
    @WithName("dispatch-mode")
    @WithDefault("SYNC_REST")
    String dispatchMode();

    /**
     * Coordinator signed callback URL used when {@code dispatch-mode=ASYNC_LAMBDA_CALLBACK}.
     *
     * @return optional callback URL
     */
    @WithName("async-callback-url")
    Optional<String> asyncCallbackUrl();
}
