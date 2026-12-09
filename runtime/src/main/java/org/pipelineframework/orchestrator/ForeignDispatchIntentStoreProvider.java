package org.pipelineframework.orchestrator;

/**
 * SPI for optional {@link ForeignDispatchIntentStore} backends (for example DynamoDB in {@code pipelineframework-runtime-aws}).
 */
public interface ForeignDispatchIntentStoreProvider {

    /**
     * Returns the configuration provider name handled by this factory (for example {@code "dynamo"}).
     *
     * @return provider name
     */
    String providerName();

    /**
     * Creates a foreign dispatch intent store for the supplied polyglot runtime configuration.
     *
     * @param runtimeConfig polyglot runtime configuration
     * @return configured store
     */
    ForeignDispatchIntentStore create(PolyglotRuntimeConfig runtimeConfig);
}
