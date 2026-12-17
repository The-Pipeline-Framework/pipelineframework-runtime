package org.pipelineframework.event;

import java.util.List;
import java.util.Locale;
import java.util.Objects;
import java.util.Set;
import java.util.stream.Collectors;
import org.pipelineframework.connector.ProviderCallbackAuthenticationRequest;

/** Release-pinned wire metadata for one inbound event exposed by an {@link InboundEventIngressProvider}. */
public record InboundEventPinMetadata(
    List<ProviderCallbackAuthenticationRequest.SecurityRequirement> security,
    Set<String> acceptedMediaTypes,
    int acknowledgementStatus
) {
    public InboundEventPinMetadata {
        security = List.copyOf(Objects.requireNonNull(security, "security"));
        acceptedMediaTypes = Objects.requireNonNull(acceptedMediaTypes, "acceptedMediaTypes").stream()
            .map(value -> Objects.requireNonNull(value, "media type").trim().toLowerCase(Locale.ROOT))
            .collect(Collectors.toUnmodifiableSet());
        if (acknowledgementStatus < 200 || acknowledgementStatus >= 300) {
            throw new IllegalArgumentException("acknowledgementStatus must be 2xx: " + acknowledgementStatus);
        }
    }
}
