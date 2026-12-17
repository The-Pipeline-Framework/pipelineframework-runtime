package org.pipelineframework.awaitable;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.io.ByteArrayInputStream;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.function.Function;
import java.util.stream.Stream;

import io.smallrye.mutiny.Uni;
import jakarta.enterprise.inject.Instance;
import jakarta.ws.rs.core.HttpHeaders;
import jakarta.ws.rs.core.MediaType;
import jakarta.ws.rs.core.MultivaluedHashMap;
import org.junit.jupiter.api.Test;
import org.pipelineframework.connector.ConnectorBindingName;
import org.pipelineframework.connector.ConnectorOperationCallbackDescriptor;
import org.pipelineframework.connector.ConnectorOperationIdentity;
import org.pipelineframework.connector.ConnectorOperationKind;
import org.pipelineframework.connector.ConnectorOperationTypeContract;
import org.pipelineframework.connector.ConnectorProviderId;

class ProviderCallbackResourceTest {

    @Test
    @SuppressWarnings("unchecked")
    void routesCallbacksToMatchingProviderIngressHandlerAndEnforcesBounds() {
        AwaitCoordinator coordinator = mock(AwaitCoordinator.class);
        var asyncSelection = new ConnectorCallbackSelection(
            ConnectorBindingName.of("events"),
            new ConnectorOperationIdentity(ConnectorProviderId.of("asyncapi.client"), "risk.check",
                ConnectorOperationKind.COMMAND, 1),
            1,
            new ConnectorOperationCallbackDescriptor("risk.reply",
                new ConnectorOperationTypeContract("RiskDecision", Optional.empty()), true),
            Optional.of("com.example.EndpointResolver"),
            "com.example.Authenticator");
        var descriptor = new AwaitCompletionDescriptor("CheckRisk", String.class.getName(), String.class.getName(), "ONE_TO_ONE",
            Duration.ofMinutes(1), "signedResumeToken", "", Map.of(), List.of(), String.class.getName(), String.class.getName(),
            Function.identity(), Function.identity(), "test.Projector", (in, c, m) -> c, true, Optional.of(asyncSelection));
        var record = mock(AwaitInteractionRecord.class);
        when(record.tenantId()).thenReturn("t1");
        when(record.interactionId()).thenReturn("i1");
        when(record.correlationId()).thenReturn("corr-1");
        when(record.status()).thenReturn(AwaitInteractionStatus.DISPATCHED);
        when(coordinator.resolveCallback(any(), anyLong())).thenReturn(Uni.createFrom().item(record));
        when(coordinator.callbackDescriptor(record)).thenReturn(descriptor);

        ProviderCallbackIngressHandler httpHandler = new ProviderCallbackIngressHandler() {
            @Override public ConnectorProviderId providerId() { return ConnectorProviderId.of("http.client"); }
            @Override public int providerMajorVersion() { return 1; }
            @Override public Uni<ProviderCallbackIngressResult> handle(ProviderCallbackIngressRequest req) {
                return Uni.createFrom().item(ProviderCallbackIngressResult.accepted(200));
            }
        };
        ProviderCallbackIngressHandler asyncHandler = new ProviderCallbackIngressHandler() {
            @Override public ConnectorProviderId providerId() { return ConnectorProviderId.of("asyncapi.client"); }
            @Override public int providerMajorVersion() { return 1; }
            @Override public Uni<ProviderCallbackIngressResult> handle(ProviderCallbackIngressRequest req) {
                assertEquals("application/cloudevents+json", req.mediaType());
                return Uni.createFrom().item(ProviderCallbackIngressResult.accepted(202));
            }
        };

        Instance<ProviderCallbackIngressHandler> handlers = mock(Instance.class);
        when(handlers.stream()).thenAnswer(ignored -> Stream.of(httpHandler, asyncHandler));

        var resource = new ProviderCallbackResource();
        resource.coordinator = coordinator;
        resource.handlers = handlers;

        HttpHeaders okHeaders = mock(HttpHeaders.class);
        when(okHeaders.getMediaType()).thenReturn(MediaType.valueOf("application/cloudevents+json; charset=utf-8"));
        var rawHeaders = new MultivaluedHashMap<String, String>();
        rawHeaders.putSingle("X-Sig", "sig");
        when(okHeaders.getRequestHeaders()).thenReturn(rawHeaders);

        var okResponse = resource.complete("signed-token", okHeaders,
            new ByteArrayInputStream("{\"approved\":true}".getBytes(StandardCharsets.UTF_8)))
            .await().atMost(Duration.ofSeconds(5));
        assertEquals(202, okResponse.getStatus());

        // Reject unsupported media type pre-lookup
        HttpHeaders badMedia = mock(HttpHeaders.class);
        when(badMedia.getMediaType()).thenReturn(MediaType.TEXT_PLAIN_TYPE);
        var badResponse = resource.complete("signed-token", badMedia,
            new ByteArrayInputStream("plain".getBytes(StandardCharsets.UTF_8)))
            .await().atMost(Duration.ofSeconds(5));
        assertEquals(400, badResponse.getStatus());

        // Missing handler returns 503
        when(handlers.stream()).thenAnswer(ignored -> Stream.of(httpHandler));
        var missingHandler = resource.complete("signed-token", okHeaders,
            new ByteArrayInputStream("{\"approved\":true}".getBytes(StandardCharsets.UTF_8)))
            .await().atMost(Duration.ofSeconds(5));
        assertEquals(503, missingHandler.getStatus());
    }
}
