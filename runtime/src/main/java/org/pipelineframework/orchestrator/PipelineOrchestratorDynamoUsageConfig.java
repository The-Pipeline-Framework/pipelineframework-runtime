package org.pipelineframework.orchestrator;

import io.quarkus.arc.Unremovable;
import io.smallrye.config.ConfigMapping;
import io.smallrye.config.WithDefault;
import io.smallrye.config.WithName;

/**
 * DynamoDB tenant usage table configuration under {@code pipeline.orchestrator.dynamo}.
 */
@ConfigMapping(prefix = "pipeline.orchestrator.dynamo")
@Unremovable
public interface PipelineOrchestratorDynamoUsageConfig {

    /**
     * Tenant usage rollup (and optional step-ledger) table name.
     *
     * @return tenant usage table name
     */
    @WithName("tenant-usage-table")
    @WithDefault("tpf_tenant_usage")
    String tenantUsageTable();
}
