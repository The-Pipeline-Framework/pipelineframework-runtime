package org.pipelineframework.event;

import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import io.smallrye.mutiny.Uni;
import io.smallrye.mutiny.infrastructure.Infrastructure;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.inject.Any;
import jakarta.enterprise.inject.Instance;
import jakarta.inject.Inject;
import org.pipelineframework.connector.AuthenticatedInboundEvent;
import org.pipelineframework.connector.InboundEventAuthenticationRequest;
import org.pipelineframework.connector.InboundEventAuthenticator;
import org.pipelineframework.connector.InboundEventIdempotencyExtractor;
import org.pipelineframework.connector.InboundEventRequest;
import org.pipelineframework.connector.ProviderCallbackAuthenticationRequest;

/**
 * Transport-neutral admission service for inbound event triggers ({@code input.event}).
 *
 * <p>Shared by HTTP push ingress ({@link InboundEventResource}) and broker pull/ESM adapters
 * (e.g., AWS SQS, Kafka, AMQP). Enforces bounded headers/body, application authentication,
 * release-pinned wire validation and canonical mapping, mandatory non-blank idempotency key
 * extraction, and execution admission through the generated {@link InboundEventHandler}.</p>
 */
@ApplicationScoped
public class InboundEventAdmissionService {
    private static final int MAX_IDEMPOTENCY_KEY_LENGTH = 256;
    private static final System.Logger LOG = System.getLogger(InboundEventAdmissionService.class.getName());

    @Inject @Any Instance<InboundEventHandler> handlers;
    @Inject @Any Instance<InboundEventIngressProvider> providers;
    @Inject @Any Instance<InboundEventAuthenticator> authenticators;
    @Inject @Any Instance<InboundEventIdempotencyExtractor> idempotencyExtractors;

    public InboundEventAdmissionService() {
    }

    public InboundEventAdmissionService(
        Instance<InboundEventHandler> handlers,
        Instance<InboundEventIngressProvider> providers,
        Instance<InboundEventAuthenticator> authenticators,
        Instance<InboundEventIdempotencyExtractor> idempotencyExtractors
    ) {
        this.handlers = Objects.requireNonNull(handlers, "handlers");
        this.providers = Objects.requireNonNull(providers, "providers");
        this.authenticators = Objects.requireNonNull(authenticators, "authenticators");
        this.idempotencyExtractors = Objects.requireNonNull(idempotencyExtractors, "idempotencyExtractors");
    }

    public Uni<InboundEventAdmissionResult> admit(
        String bindingName,
        String eventId,
        String method,
        String mediaType,
        Map<String, List<String>> rawHeaders,
        byte[] body,
        ClassLoader loader
    ) {
        Objects.requireNonNull(bindingName, "bindingName");
        Objects.requireNonNull(eventId, "eventId");
        Objects.requireNonNull(method, "method");
        Objects.requireNonNull(mediaType, "mediaType");
        Objects.requireNonNull(rawHeaders, "rawHeaders");
        Objects.requireNonNull(body, "body");
        Objects.requireNonNull(loader, "loader");

        if (body.length > InboundEventAuthenticationRequest.MAX_BODY_BYTES) {
            return Uni.createFrom().item(InboundEventAdmissionResult.invalid());
        }
        Map<String, List<String>> boundedHeaders;
        try {
            boundedHeaders = ProviderCallbackAuthenticationRequest.boundedHeaders(rawHeaders);
        } catch (IllegalArgumentException invalid) {
            return Uni.createFrom().item(InboundEventAdmissionResult.invalid());
        }

        List<InboundEventHandler> matchedHandlers = handlers.stream()
            .filter(candidate -> candidate.selection().binding().value().equals(bindingName)
                && candidate.selection().event().eventId().equals(eventId))
            .toList();
        if (matchedHandlers.size() != 1) {
            return Uni.createFrom().item(InboundEventAdmissionResult.invalid());
        }
        InboundEventHandler handler = matchedHandlers.getFirst();
        InboundEventSelection selection = handler.selection();

        List<InboundEventIngressProvider> matchedProviders = providers.stream()
            .filter(candidate -> candidate.providerId().equals(selection.event().providerId())
                && candidate.providerMajorVersion() == selection.providerMajorVersion())
            .toList();
        if (matchedProviders.size() != 1) {
            LOG.log(System.Logger.Level.WARNING,
                "Inbound event ingress provider unavailable for {0} v{1} (matched={2})",
                selection.event().providerId().value(), selection.providerMajorVersion(), matchedProviders.size());
            return Uni.createFrom().item(InboundEventAdmissionResult.unavailable());
        }
        InboundEventIngressProvider provider = matchedProviders.getFirst();

        Optional<InboundEventPinMetadata> pinOpt;
        try {
            pinOpt = provider.describe(selection, loader);
        } catch (RuntimeException failure) {
            LOG.log(System.Logger.Level.WARNING, "Inbound event pin metadata unavailable", failure);
            return Uni.createFrom().item(InboundEventAdmissionResult.unavailable());
        }
        if (pinOpt.isEmpty()) {
            LOG.log(System.Logger.Level.WARNING, "Pinned inbound event absent for {0}", selection.event());
            return Uni.createFrom().item(InboundEventAdmissionResult.unavailable());
        }
        InboundEventPinMetadata pin = pinOpt.orElseThrow();
        String normalizedMedia = mediaType.trim().toLowerCase(Locale.ROOT);
        if ("POST".equals(method) && !pin.acceptedMediaTypes().contains(normalizedMedia)) {
            return Uni.createFrom().item(InboundEventAdmissionResult.invalid());
        }

        InboundEventRequest eventRequest = new InboundEventRequest(
            selection.binding(), selection.event(), selection.providerMajorVersion());
        InboundEventAuthenticationRequest authRequest;
        try {
            authRequest = new InboundEventAuthenticationRequest(
                eventRequest, method, boundedHeaders, body, pin.security());
        } catch (IllegalArgumentException invalid) {
            return Uni.createFrom().item(InboundEventAdmissionResult.invalid());
        }

        InboundEventAuthenticator authenticator;
        try {
            authenticator = resolveAuthenticator(selection, loader);
        } catch (RuntimeException failure) {
            LOG.log(System.Logger.Level.WARNING, "Inbound event authenticator unavailable", failure);
            return Uni.createFrom().item(InboundEventAdmissionResult.unavailable());
        }

        return Uni.createFrom().completionStage(() -> authenticator.authenticate(authRequest))
            .emitOn(Infrastructure.getDefaultExecutor())
            .chain(authenticated -> authenticated
                .map(identity -> validateMapAndAdmit(
                    handler, provider, selection, pin, eventRequest, normalizedMedia, boundedHeaders, body, identity, loader))
                .orElseGet(() -> Uni.createFrom().item(InboundEventAdmissionResult.unauthenticated())))
            .onFailure().recoverWithItem(this::classifyFailure);
    }

    private Uni<InboundEventAdmissionResult> validateMapAndAdmit(
        InboundEventHandler handler,
        InboundEventIngressProvider provider,
        InboundEventSelection selection,
        InboundEventPinMetadata pin,
        InboundEventRequest eventRequest,
        String mediaType,
        Map<String, List<String>> headers,
        byte[] body,
        AuthenticatedInboundEvent identity,
        ClassLoader loader
    ) {
        Object canonical;
        try {
            canonical = Objects.requireNonNull(
                provider.validateAndMap(selection, mediaType, headers, body, loader),
                "inbound event provider returned null canonical payload");
        } catch (Exception failure) {
            if (failure instanceof IllegalArgumentException
                || failure instanceof tools.jackson.core.JacksonException
                || failure.getCause() instanceof tools.jackson.core.JacksonException) {
                return Uni.createFrom().item(InboundEventAdmissionResult.invalid());
            }
            LOG.log(System.Logger.Level.WARNING, "Inbound event mapping unavailable", failure);
            return Uni.createFrom().item(InboundEventAdmissionResult.unavailable());
        }

        Optional<String> idempotencyKey;
        try {
            if (selection.idempotencyExtractorClass().isPresent()) {
                InboundEventIdempotencyExtractor extractor = resolveExtractor(
                    selection.idempotencyExtractorClass().orElseThrow(), loader);
                idempotencyKey = Objects.requireNonNull(
                    extractor.extract(eventRequest, headers, body, canonical),
                    "idempotency extractor returned null Optional");
            } else {
                idempotencyKey = Objects.requireNonNull(
                    provider.extractPinnedIdempotencyKey(selection, mediaType, headers, body, loader),
                    "pinned idempotency key extractor returned null Optional");
            }
        } catch (IllegalArgumentException invalid) {
            return Uni.createFrom().item(InboundEventAdmissionResult.invalid());
        } catch (RuntimeException failure) {
            LOG.log(System.Logger.Level.WARNING, "Inbound event idempotency extractor unavailable", failure);
            return Uni.createFrom().item(InboundEventAdmissionResult.unavailable());
        }

        Optional<String> validatedKey = idempotencyKey
            .map(String::strip)
            .filter(value -> !value.isBlank() && value.length() <= MAX_IDEMPOTENCY_KEY_LENGTH
                && value.codePoints().noneMatch(Character::isISOControl));
        if (validatedKey.isEmpty()) {
            return Uni.createFrom().item(InboundEventAdmissionResult.invalid());
        }

        return handler.admit(canonical, identity.tenantId(), validatedKey.orElseThrow())
            .map(dto -> dto.duplicate()
                ? InboundEventAdmissionResult.duplicate(pin.acknowledgementStatus(), dto)
                : InboundEventAdmissionResult.accepted(pin.acknowledgementStatus(), dto));
    }

    private InboundEventAuthenticator resolveAuthenticator(InboundEventSelection selection, ClassLoader loader) {
        try {
            Class<? extends InboundEventAuthenticator> type =
                Class.forName(selection.authenticatorClass(), false, loader)
                    .asSubclass(InboundEventAuthenticator.class);
            return authenticators.select(type).get();
        } catch (ReflectiveOperationException failure) {
            throw new IllegalStateException("Inbound event authenticator unavailable", failure);
        }
    }

    private InboundEventIdempotencyExtractor resolveExtractor(String className, ClassLoader loader) {
        try {
            Class<? extends InboundEventIdempotencyExtractor> type =
                Class.forName(className, false, loader)
                    .asSubclass(InboundEventIdempotencyExtractor.class);
            return idempotencyExtractors.select(type).get();
        } catch (ReflectiveOperationException failure) {
            throw new IllegalStateException("Inbound event idempotency extractor unavailable", failure);
        }
    }

    private InboundEventAdmissionResult classifyFailure(Throwable failure) {
        Throwable classified = failure;
        for (int depth = 0; depth < 8 && (classified instanceof java.util.concurrent.CompletionException
            || classified instanceof java.util.concurrent.ExecutionException) && classified.getCause() != null; depth++) {
            classified = classified.getCause();
        }
        if (classified instanceof IllegalArgumentException) {
            return InboundEventAdmissionResult.invalid();
        }
        LOG.log(System.Logger.Level.WARNING, "Inbound event admission is temporarily unavailable", classified);
        return InboundEventAdmissionResult.unavailable();
    }
}
