package org.pipelineframework.event;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import org.pipelineframework.connector.ConnectorProviderId;

/**
 * Quarkus runtime CDI adapter hook plugged into {@link InboundEventAdmissionService} for validating
 * and mapping release-pinned inbound events (e.g., {@code asyncapi.client} v1 and {@code http.client} v1).
 */
public interface InboundEventIngressProvider {
    ConnectorProviderId providerId();

    int providerMajorVersion();

    Optional<InboundEventPinMetadata> describe(InboundEventSelection selection, ClassLoader loader);

    /**
     * Validates wire format and release-pinned schema (unwrapping CloudEvents when applicable)
     * and maps the event payload to the canonical pipeline entry type.
     */
    Object validateAndMap(
        InboundEventSelection selection,
        String mediaType,
        Map<String, List<String>> headers,
        byte[] body,
        ClassLoader loader
    );

    /** Extracts a release-pinned idempotency key (CloudEvents id, header, or payload pointer) if declared. */
    Optional<String> extractPinnedIdempotencyKey(
        InboundEventSelection selection,
        String mediaType,
        Map<String, List<String>> headers,
        byte[] body,
        ClassLoader loader
    );
}
