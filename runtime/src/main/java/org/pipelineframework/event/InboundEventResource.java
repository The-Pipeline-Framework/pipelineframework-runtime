package org.pipelineframework.event;

import java.io.InputStream;
import java.util.Locale;
import java.util.Objects;
import io.smallrye.common.annotation.Blocking;
import io.smallrye.mutiny.Uni;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;
import jakarta.ws.rs.POST;
import jakarta.ws.rs.Path;
import jakarta.ws.rs.PathParam;
import jakarta.ws.rs.core.Context;
import jakarta.ws.rs.core.HttpHeaders;
import jakarta.ws.rs.core.MediaType;
import jakarta.ws.rs.core.Response;
import org.pipelineframework.connector.InboundEventAuthenticationRequest;

/**
 * Scale-to-zero HTTP push ingress endpoint for release-pinned JSON and CloudEvents inbound event triggers
 * (OpenAPI 3.1 webhooks, AsyncAPI 3.0 HTTP/CloudEvents webhooks, and EventBridge API Destinations).
 *
 * <p>Requires {@code application/json} or {@code application/*+json} content types. AWS SNS HTTPS push
 * endpoints using the default {@code text/plain} SNS envelope must verify and classify the SNS envelope first
 * (for example via {@code AwsSnsWebhookVerifier} so {@code SubscriptionConfirmation} handshakes never enter
 * pipeline execution admission) and forward verified {@code Notification} payloads to
 * {@link InboundEventAdmissionService} (or configure SNS subscriptions with
 * {@code headerContentType=application/json} when delivering raw JSON directly).</p>
 */
@ApplicationScoped
@Path(InboundEventResource.DEFAULT_PATH)
public class InboundEventResource {
    public static final String DEFAULT_PATH = "/pipeline/events/{binding}/{eventId}";
    private static final int MAX_PATH_SEGMENT = 256;
    private static final System.Logger LOG = System.getLogger(InboundEventResource.class.getName());

    @Inject InboundEventAdmissionService admissionService;

    public InboundEventResource() {
    }

    public InboundEventResource(InboundEventAdmissionService admissionService) {
        this.admissionService = Objects.requireNonNull(admissionService, "admissionService");
    }

    @POST
    @Blocking
    public Uni<Response> receive(
        @PathParam("binding") String binding,
        @PathParam("eventId") String eventId,
        @Context HttpHeaders headers,
        InputStream input
    ) {
        byte[] body;
        MediaType mediaType;
        try {
            mediaType = headers.getMediaType();
            if (binding == null || binding.isBlank() || binding.length() > MAX_PATH_SEGMENT
                || eventId == null || eventId.isBlank() || eventId.length() > MAX_PATH_SEGMENT
                || mediaType == null
                || !"application".equalsIgnoreCase(mediaType.getType())
                || !(mediaType.getSubtype().equalsIgnoreCase("json")
                    || mediaType.getSubtype().toLowerCase(Locale.ROOT).endsWith("+json"))) {
                return status(400);
            }
            if (mediaType.getParameters().entrySet().stream().anyMatch(parameter ->
                !parameter.getKey().equalsIgnoreCase("charset")
                    || !parameter.getValue().equalsIgnoreCase("utf-8"))) {
                return status(400);
            }
            body = input.readNBytes(InboundEventAuthenticationRequest.MAX_BODY_BYTES + 1);
            if (body.length > InboundEventAuthenticationRequest.MAX_BODY_BYTES) {
                return status(400);
            }
        } catch (java.io.IOException | IllegalArgumentException failure) {
            return status(400);
        } catch (RuntimeException failure) {
            LOG.log(System.Logger.Level.WARNING, "Inbound event request unavailable while reading body", failure);
            return status(503);
        }

        String normalizedMedia = (mediaType.getType() + "/" + mediaType.getSubtype()).toLowerCase(Locale.ROOT);
        ClassLoader loader = Thread.currentThread().getContextClassLoader();
        return admissionService.admit(binding, eventId, "POST", normalizedMedia, headers.getRequestHeaders(), body, loader)
            .map(result -> switch (result.disposition()) {
                case ACCEPTED, DUPLICATE -> Response.status(result.acknowledgementStatus()).build();
                case REJECTED_UNAUTHENTICATED -> Response.status(401).build();
                case REJECTED_INVALID -> Response.status(400).build();
                case TEMPORARILY_UNAVAILABLE -> Response.status(503).build();
            });
    }

    private static Uni<Response> status(int code) {
        return Uni.createFrom().item(() -> Response.status(code).build());
    }
}
