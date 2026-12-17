package org.pipelineframework.awaitable;

import java.util.List;
import java.util.Map;
import java.util.Objects;

/** Transport-neutral HTTP callback request passed from shared ProviderCallbackResource to a provider handler. */
public record ProviderCallbackIngressRequest(
    AwaitInteractionRecord record,
    AwaitCompletionDescriptor descriptor,
    ConnectorCallbackSelection selection,
    String token,
    String mediaType,
    Map<String, String> mediaTypeParameters,
    Map<String, List<String>> headers,
    byte[] body,
    ClassLoader loader
) {
    public ProviderCallbackIngressRequest {
        record = Objects.requireNonNull(record, "record");
        descriptor = Objects.requireNonNull(descriptor, "descriptor");
        selection = Objects.requireNonNull(selection, "selection");
        token = Objects.requireNonNull(token, "token");
        mediaType = Objects.requireNonNull(mediaType, "mediaType");
        mediaTypeParameters = Map.copyOf(Objects.requireNonNull(mediaTypeParameters, "mediaTypeParameters"));
        headers = Objects.requireNonNull(headers, "headers");
        body = Objects.requireNonNull(body, "body").clone();
        loader = Objects.requireNonNull(loader, "loader");
    }

    @Override
    public byte[] body() {
        return body.clone();
    }
}
