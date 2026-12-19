package org.pipelineframework.orchestrator;

/**
 * Optional runtime identity metadata exposed by durable store implementations.
 */
public interface DurableStoreMetadata {

    /**
     * Returns the stable provider name (for example {@code "dynamo"}).
     *
     * @return provider name
     */
    String providerName();

    /**
     * Returns the backing storage table or resource name.
     *
     * @return table name
     */
    String tableName();
}
