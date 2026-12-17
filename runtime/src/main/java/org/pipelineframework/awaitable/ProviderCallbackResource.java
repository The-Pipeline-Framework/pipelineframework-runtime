package org.pipelineframework.awaitable;

import java.io.InputStream;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import io.smallrye.common.annotation.Blocking;
import io.smallrye.mutiny.Uni;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.inject.Any;
import jakarta.enterprise.inject.Instance;
import jakarta.inject.Inject;
import jakarta.ws.rs.POST;
import jakarta.ws.rs.Path;
import jakarta.ws.rs.PathParam;
import jakarta.ws.rs.core.Context;
import jakarta.ws.rs.core.HttpHeaders;
import jakarta.ws.rs.core.MediaType;
import jakarta.ws.rs.core.Response;
import org.pipelineframework.connector.ConnectorProviderId;
import org.pipelineframework.connector.ProviderCallbackAuthenticationRequest;

/**
 * The sole HTTP ingress for release-pinned Command completion callbacks across all Connector providers.
 *
 * <p>Validates transport bounds, resolves the signed interaction token, and delegates provider-specific
 * authentication, wire schema validation, and canonical mapping to the matching
 * {@link ProviderCallbackIngressHandler} CDI bean.</p>
 */
@ApplicationScoped
@Path("/" + CommandDeferredCompletionSupport.CALLBACK_PATH + "{token}")
public class ProviderCallbackResource {
    private static final int MAX_BODY = 1_048_576;
    private static final int MAX_TOKEN_LENGTH = 8192;
    private static final System.Logger LOG = System.getLogger(ProviderCallbackResource.class.getName());

    @Inject AwaitCoordinator coordinator;
    @Inject @Any Instance<ProviderCallbackIngressHandler> handlers;

    public ProviderCallbackResource() {
    }

    public ProviderCallbackResource(AwaitCoordinator coordinator, Instance<ProviderCallbackIngressHandler> handlers) {
        this.coordinator = Objects.requireNonNull(coordinator, "coordinator");
        this.handlers = Objects.requireNonNull(handlers, "handlers");
    }

    @POST
    @Blocking
    public Uni<Response> complete(@PathParam("token") String token, @Context HttpHeaders headers, InputStream input) {
        byte[] body;
        MediaType mediaType;
        Map<String, List<String>> boundedHeaders;
        try {
            mediaType = headers.getMediaType();
            if (token == null || token.length() > MAX_TOKEN_LENGTH || mediaType == null
                || !"application".equalsIgnoreCase(mediaType.getType())
                || !(mediaType.getSubtype().equalsIgnoreCase("json")
                    || mediaType.getSubtype().toLowerCase(Locale.ROOT).endsWith("+json"))) {
                return rejected();
            }
            if (mediaType.getParameters().entrySet().stream().anyMatch(parameter ->
                !parameter.getKey().equalsIgnoreCase("charset")
                    || !parameter.getValue().equalsIgnoreCase("utf-8"))) {
                return rejected();
            }
            boundedHeaders = ProviderCallbackAuthenticationRequest.boundedHeaders(headers.getRequestHeaders());
            body = input.readNBytes(MAX_BODY + 1);
            if (body.length > MAX_BODY) {
                return rejected();
            }
        } catch (java.io.IOException | IllegalArgumentException failure) {
            return rejected();
        } catch (RuntimeException failure) {
            LOG.log(System.Logger.Level.WARNING, "Callback request unavailable while reading the body", failure);
            return unavailable();
        }
        ClassLoader loader = Thread.currentThread().getContextClassLoader();
        String normalizedType = (mediaType.getType() + "/" + mediaType.getSubtype()).toLowerCase(Locale.ROOT);
        Map<String, String> mediaParams = Map.copyOf(mediaType.getParameters());
        return Uni.createFrom().deferred(() -> coordinator.resolveCallback(token, System.currentTimeMillis()))
            .emitOn(io.smallrye.mutiny.infrastructure.Infrastructure.getDefaultExecutor())
            .chain(record -> dispatch(record, token, normalizedType, mediaParams, boundedHeaders, body, loader))
            .onFailure().recoverWithItem(this::failureResponse);
    }

    private Uni<Response> dispatch(
        AwaitInteractionRecord record,
        String token,
        String mediaType,
        Map<String, String> mediaTypeParameters,
        Map<String, List<String>> headers,
        byte[] body,
        ClassLoader loader
    ) {
        if (record.status().terminal() && record.status() != AwaitInteractionStatus.COMPLETED) {
            return rejected();
        }
        AwaitCompletionDescriptor descriptor = coordinator.callbackDescriptor(record);
        ConnectorCallbackSelection selection = descriptor.callback().orElseThrow();
        ConnectorProviderId providerId = selection.operation().providerId();
        int majorVersion = selection.providerMajorVersion();

        List<ProviderCallbackIngressHandler> matched = handlers.stream()
            .filter(handler -> Objects.equals(handler.providerId(), providerId)
                && handler.providerMajorVersion() == majorVersion)
            .toList();
        if (matched.size() != 1) {
            LOG.log(System.Logger.Level.WARNING,
                "Callback ingress handler unavailable for provider {0} v{1} (matched={2})",
                providerId.value(), majorVersion, matched.size());
            return unavailable();
        }
        ProviderCallbackIngressRequest request = new ProviderCallbackIngressRequest(
            record, descriptor, selection, token, mediaType, mediaTypeParameters, headers, body, loader);
        return matched.getFirst().handle(request)
            .map(result -> switch (result) {
                case ProviderCallbackIngressResult.Accepted accepted -> Response.status(accepted.status()).build();
                case ProviderCallbackIngressResult.Rejected ignored -> Response.status(400).build();
                case ProviderCallbackIngressResult.Unavailable ignored -> Response.status(503).build();
            });
    }

    private Response failureResponse(Throwable failure) {
        Throwable classified = failure;
        for (int depth = 0; depth < 8 && (classified instanceof java.util.concurrent.CompletionException
            || classified instanceof java.util.concurrent.ExecutionException) && classified.getCause() != null; depth++) {
            classified = classified.getCause();
        }
        if (classified instanceof AwaitCompletionAdmissionFailure) {
            return Response.status(400).build();
        }
        LOG.log(System.Logger.Level.WARNING, "Callback completion is unavailable", classified);
        return Response.status(503).build();
    }

    private static Uni<Response> unavailable() {
        return Uni.createFrom().item(() -> Response.status(503).build());
    }

    private static Uni<Response> rejected() {
        return Uni.createFrom().item(() -> Response.status(400).build());
    }
}
