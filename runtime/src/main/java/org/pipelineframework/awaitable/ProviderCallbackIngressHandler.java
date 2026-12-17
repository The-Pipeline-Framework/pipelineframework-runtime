package org.pipelineframework.awaitable;

import io.smallrye.mutiny.Uni;
import org.pipelineframework.connector.ConnectorProviderId;

/**
 * Quarkus runtime CDI adapter hook invoked by the shared runtime {@link ProviderCallbackResource}.
 *
 * <p>Operates on runtime-owned awaitable state ({@link AwaitInteractionRecord}, {@link AwaitCompletionDescriptor},
 * and {@link ConnectorCallbackSelection}) rather than framework-neutral {@code pipelineframework-contracts} types.
 * Each Quarkus runtime Connector module supporting HTTP Command callbacks registers one CDI bean implementing this
 * hook matching its {@link ConnectorProviderId} and major version.</p>
 */
public interface ProviderCallbackIngressHandler {
    ConnectorProviderId providerId();

    int providerMajorVersion();

    Uni<ProviderCallbackIngressResult> handle(ProviderCallbackIngressRequest request);
}
