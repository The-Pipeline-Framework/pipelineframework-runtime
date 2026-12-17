package org.pipelineframework.event;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import java.io.ByteArrayInputStream;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.stream.Stream;

import io.smallrye.mutiny.Uni;
import jakarta.enterprise.inject.Instance;
import jakarta.ws.rs.core.HttpHeaders;
import jakarta.ws.rs.core.MediaType;
import jakarta.ws.rs.core.MultivaluedHashMap;
import org.junit.jupiter.api.Test;
import org.pipelineframework.connector.AuthenticatedInboundEvent;
import org.pipelineframework.connector.ConnectorBindingName;
import org.pipelineframework.connector.ConnectorInboundEventIdentity;
import org.pipelineframework.connector.ConnectorProviderId;
import org.pipelineframework.connector.InboundEventAuthenticationRequest;
import org.pipelineframework.connector.InboundEventAuthenticator;
import org.pipelineframework.connector.InboundEventDisposition;
import org.pipelineframework.connector.InboundEventIdempotencyExtractor;
import org.pipelineframework.orchestrator.dto.RunAsyncAcceptedDto;

class InboundEventAdmissionServiceTest {
    public record OrderEvent(String orderId) {}

    public static class TestAuthenticator implements InboundEventAuthenticator {
        @Override
        public java.util.concurrent.CompletionStage<Optional<AuthenticatedInboundEvent>> authenticate(
            InboundEventAuthenticationRequest request
        ) {
            return CompletableFuture.completedFuture(Optional.of(new AuthenticatedInboundEvent("tenant-a", "webhook")));
        }
    }

    public static class TestExtractor implements InboundEventIdempotencyExtractor {
        @Override
        public Optional<String> extract(
            org.pipelineframework.connector.InboundEventRequest request,
            Map<String, List<String>> headers,
            byte[] rawBody,
            Object canonicalPayload
        ) {
            List<String> values = headers.get("x-key");
            return values == null || values.isEmpty() ? Optional.empty() : Optional.of(values.getFirst());
        }
    }

    @Test
    @SuppressWarnings("unchecked")
    void enforcesAuthMappingMandatoryIdempotencyAndHttpStatusMapping() {
        var selection = new InboundEventSelection(
            ConnectorBindingName.of("orders"),
            new ConnectorInboundEventIdentity(ConnectorProviderId.of("asyncapi.client"), "order.created", 1),
            1, "OrderEvent", OrderEvent.class.getName(), TestAuthenticator.class.getName(), Optional.empty());
        InboundEventHandler handler = mock(InboundEventHandler.class);
        when(handler.selection()).thenReturn(selection);
        when(handler.admit(eq(new OrderEvent("ord-1")), eq("tenant-a"), eq("evt-1")))
            .thenReturn(Uni.createFrom().item(new RunAsyncAcceptedDto("exec-1", false, "/status/exec-1", 100L)));
        when(handler.admit(eq(new OrderEvent("ord-1")), eq("tenant-a"), eq("evt-dup")))
            .thenReturn(Uni.createFrom().item(new RunAsyncAcceptedDto("exec-1", true, "/status/exec-1", 100L)));

        InboundEventIngressProvider provider = new InboundEventIngressProvider() {
            @Override public ConnectorProviderId providerId() { return ConnectorProviderId.of("asyncapi.client"); }
            @Override public int providerMajorVersion() { return 1; }
            @Override public Optional<InboundEventPinMetadata> describe(InboundEventSelection s, ClassLoader l) {
                return Optional.of(new InboundEventPinMetadata(List.of(), Set.of("application/json", "application/cloudevents+json"), 202));
            }
            @Override public Object validateAndMap(InboundEventSelection s, String m, Map<String, List<String>> h, byte[] b, ClassLoader l) {
                return new OrderEvent("ord-1");
            }
            @Override public Optional<String> extractPinnedIdempotencyKey(InboundEventSelection s, String m, Map<String, List<String>> h, byte[] b, ClassLoader l) {
                List<String> ids = h.get("ce-id");
                return ids == null || ids.isEmpty() ? Optional.empty() : Optional.of(ids.getFirst());
            }
        };

        Instance<InboundEventHandler> handlers = mock(Instance.class);
        when(handlers.stream()).thenAnswer(ignored -> Stream.of(handler));
        Instance<InboundEventIngressProvider> providers = mock(Instance.class);
        when(providers.stream()).thenAnswer(ignored -> Stream.of(provider));
        Instance<InboundEventAuthenticator> authenticators = mock(Instance.class);
        Instance<TestAuthenticator> selectedAuth = mock(Instance.class);
        TestAuthenticator authenticator = mock(TestAuthenticator.class);
        when(authenticators.select(TestAuthenticator.class)).thenReturn(selectedAuth);
        when(selectedAuth.get()).thenReturn(authenticator);
        Instance<InboundEventIdempotencyExtractor> extractors = mock(Instance.class);

        var service = new InboundEventAdmissionService(handlers, providers, authenticators, extractors);
        var resource = new InboundEventResource(service);

        HttpHeaders headers = mock(HttpHeaders.class);
        when(headers.getMediaType()).thenReturn(MediaType.APPLICATION_JSON_TYPE);
        var map = new MultivaluedHashMap<String, String>();
        map.putSingle("ce-id", "evt-1");
        when(headers.getRequestHeaders()).thenReturn(map);

        // 1. Unauthenticated -> 401
        when(authenticator.authenticate(any())).thenReturn(CompletableFuture.completedFuture(Optional.empty()));
        var r401 = resource.receive("orders", "order.created", headers,
            new ByteArrayInputStream("{\"orderId\":\"ord-1\"}".getBytes(StandardCharsets.UTF_8)))
            .await().atMost(Duration.ofSeconds(5));
        assertEquals(401, r401.getStatus());

        // 2. Authenticated + valid + idempotency key -> 202 ACCEPTED
        when(authenticator.authenticate(any())).thenReturn(CompletableFuture.completedFuture(
            Optional.of(new AuthenticatedInboundEvent("tenant-a", "webhook"))));
        var r202 = resource.receive("orders", "order.created", headers,
            new ByteArrayInputStream("{\"orderId\":\"ord-1\"}".getBytes(StandardCharsets.UTF_8)))
            .await().atMost(Duration.ofSeconds(5));
        assertEquals(202, r202.getStatus());
        verify(handler).admit(new OrderEvent("ord-1"), "tenant-a", "evt-1");

        // 3. Duplicate -> 202 DUPLICATE
        var dupMap = new MultivaluedHashMap<String, String>();
        dupMap.putSingle("ce-id", "evt-dup");
        when(headers.getRequestHeaders()).thenReturn(dupMap);
        var dupRes = service.admit("orders", "order.created", "POST", "application/json", dupMap,
            "{\"orderId\":\"ord-1\"}".getBytes(StandardCharsets.UTF_8), getClass().getClassLoader())
            .await().atMost(Duration.ofSeconds(5));
        assertEquals(InboundEventDisposition.DUPLICATE, dupRes.disposition());

        // 4. Missing or blank (including Unicode EM SPACE) idempotency key -> 400 REJECTED_INVALID
        when(headers.getRequestHeaders()).thenReturn(new MultivaluedHashMap<>());
        var noKey = resource.receive("orders", "order.created", headers,
            new ByteArrayInputStream("{\"orderId\":\"ord-1\"}".getBytes(StandardCharsets.UTF_8)))
            .await().atMost(Duration.ofSeconds(5));
        assertEquals(400, noKey.getStatus());

        for (String blankKey : List.of("   ", "\u2003")) {
            var blankHeaders = new MultivaluedHashMap<String, String>();
            blankHeaders.putSingle("ce-id", blankKey);
            var blankRes = service.admit("orders", "order.created", "POST", "application/json", blankHeaders,
                "{\"orderId\":\"ord-1\"}".getBytes(StandardCharsets.UTF_8), getClass().getClassLoader())
                .await().atMost(Duration.ofSeconds(5));
            assertEquals(InboundEventDisposition.REJECTED_INVALID, blankRes.disposition());
        }

        // 5. Custom InboundEventIdempotencyExtractor rejects blank/EM SPACE and accepts valid key
        var customSelection = new InboundEventSelection(
            ConnectorBindingName.of("custom"),
            new ConnectorInboundEventIdentity(ConnectorProviderId.of("asyncapi.client"), "order.created", 1),
            1, "OrderEvent", OrderEvent.class.getName(), TestAuthenticator.class.getName(),
            Optional.of(TestExtractor.class.getName()));
        InboundEventHandler customHandler = mock(InboundEventHandler.class);
        when(customHandler.selection()).thenReturn(customSelection);
        when(customHandler.admit(eq(new OrderEvent("ord-1")), eq("tenant-a"), eq("evt-1")))
            .thenReturn(Uni.createFrom().item(new RunAsyncAcceptedDto("exec-c1", false, "/status/exec-c1", 100L)));
        when(handlers.stream()).thenAnswer(ignored -> Stream.of(handler, customHandler));
        Instance<TestExtractor> selectedExt = mock(Instance.class);
        when(extractors.select(TestExtractor.class)).thenReturn(selectedExt);
        when(selectedExt.get()).thenReturn(new TestExtractor());
        for (String blankKey : List.of("   ", "\u2003")) {
            var blankHeaders = new MultivaluedHashMap<String, String>();
            blankHeaders.putSingle("x-key", blankKey);
            var blankRes = service.admit("custom", "order.created", "POST", "application/json", blankHeaders,
                "{\"orderId\":\"ord-1\"}".getBytes(StandardCharsets.UTF_8), getClass().getClassLoader())
                .await().atMost(Duration.ofSeconds(5));
            assertEquals(InboundEventDisposition.REJECTED_INVALID, blankRes.disposition());
        }
        var okCustomHeaders = new MultivaluedHashMap<String, String>();
        okCustomHeaders.putSingle("x-key", "evt-1");
        var okCustomRes = service.admit("custom", "order.created", "POST", "application/json", okCustomHeaders,
            "{\"orderId\":\"ord-1\"}".getBytes(StandardCharsets.UTF_8), getClass().getClassLoader())
            .await().atMost(Duration.ofSeconds(5));
        assertEquals(InboundEventDisposition.ACCEPTED, okCustomRes.disposition());

        // 6. InboundEventSelection rejects Unicode-blank metadata fields
        assertThrows(IllegalArgumentException.class, () -> new InboundEventSelection(
            ConnectorBindingName.of("orders"),
            new ConnectorInboundEventIdentity(ConnectorProviderId.of("asyncapi.client"), "order.created", 1),
            1, "\u2003", OrderEvent.class.getName(), TestAuthenticator.class.getName(), Optional.empty()));
    }
}
