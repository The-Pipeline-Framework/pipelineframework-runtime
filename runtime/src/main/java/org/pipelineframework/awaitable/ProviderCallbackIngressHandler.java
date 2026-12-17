package org.pipelineframework.awaitable;

import io.smallrye.mutiny.Uni;
import org.pipelineframework.connector.ConnectorProviderId;

/**
 * Provider-owned callback ingress handler invoked by the shared runtime {@link ProviderCallbackResource}.
 *
 * <p>Each Connector family implementing HTTP Command callbacks registers one CDI bean implementing this SPI
 * matching its {@link ConnectorProviderId} and major version.</p>
 */
public interface ProviderCallbackIngressHandler {
    ConnectorProviderId providerId();

    int providerMajorVersion();

    Uni<ProviderCallbackIngressResult> handle(ProviderCallbackIngressRequest request);
}
