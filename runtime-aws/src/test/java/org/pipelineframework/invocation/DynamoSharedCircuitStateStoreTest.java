package org.pipelineframework.invocation;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletionException;
import java.util.concurrent.atomic.AtomicReference;

import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.pipelineframework.config.PipelineResilienceConfig;
import org.pipelineframework.runtime.core.resilience.CircuitIdentity;
import org.pipelineframework.runtime.core.resilience.CircuitPolicy;
import org.pipelineframework.runtime.core.resilience.CircuitScope;
import org.pipelineframework.runtime.core.resilience.SharedCircuitHoldConflictException;
import org.pipelineframework.runtime.core.resilience.SharedCircuitHoldRequest;
import org.pipelineframework.runtime.core.resilience.SharedCircuitProbeDecision;
import org.pipelineframework.runtime.core.resilience.SharedCircuitSnapshot;
import org.pipelineframework.runtime.core.resilience.SharedCircuitStatus;
import software.amazon.awssdk.services.dynamodb.DynamoDbClient;
import software.amazon.awssdk.services.dynamodb.model.AttributeValue;
import software.amazon.awssdk.services.dynamodb.model.GetItemRequest;
import software.amazon.awssdk.services.dynamodb.model.GetItemResponse;
import software.amazon.awssdk.services.dynamodb.model.PutItemRequest;
import software.amazon.awssdk.services.dynamodb.model.PutItemResponse;
import software.amazon.awssdk.services.dynamodb.model.TransactWriteItemsRequest;
import software.amazon.awssdk.services.dynamodb.model.UpdateItemRequest;

class DynamoSharedCircuitStateStoreTest {
    private static final CircuitPolicy POLICY = new CircuitPolicy(
        CircuitScope.SHARED_DEPENDENCY, 2, Duration.ofMinutes(1), Duration.ofSeconds(30), 1,
        Duration.ofSeconds(1), Duration.ofSeconds(30));

    @Test
    void firstClosedStateWriteUsesOnlyTheInitialConditionPlaceholders() {
        DynamoDbClient client = mock(DynamoDbClient.class);
        when(client.getItem(any(GetItemRequest.class))).thenReturn(GetItemResponse.builder().item(Map.of()).build());
        when(client.putItem(any(PutItemRequest.class))).thenReturn(PutItemResponse.builder().build());
        DynamoSharedCircuitStateStore store = new DynamoSharedCircuitStateStore(
            client, sharedConfig(), Clock.fixed(Instant.parse("2026-07-21T20:00:00Z"), ZoneOffset.UTC));

        assertEquals(SharedCircuitStatus.CLOSED, store.recordHealthFailures(
            new CircuitIdentity("pricing"), POLICY, 1, Instant.parse("2026-07-21T20:00:00Z"))
            .toCompletableFuture().join().status());

        ArgumentCaptor<PutItemRequest> request = ArgumentCaptor.forClass(PutItemRequest.class);
        verify(client).putItem(request.capture());
        assertEquals("attribute_not_exists(#pk)", request.getValue().conditionExpression());
        assertEquals(Map.of("#pk", "PK"), request.getValue().expressionAttributeNames());
        assertTrue(request.getValue().expressionAttributeValues().isEmpty());
    }

    @Test
    void maintenanceHoldLifecycleUsesConditionalPutItemSuppressesProbesAndReconcilesExpiry() {
        DynamoDbClient client = mock(DynamoDbClient.class);
        AtomicReference<Map<String, AttributeValue>> storedItem = new AtomicReference<>(Map.of());
        java.util.List<PutItemRequest> capturedPuts = new java.util.ArrayList<>();
        when(client.getItem(any(GetItemRequest.class))).thenAnswer(call ->
            GetItemResponse.builder().item(storedItem.get()).build());
        when(client.putItem(any(PutItemRequest.class))).thenAnswer(call -> {
            PutItemRequest req = call.getArgument(0);
            capturedPuts.add(req);
            storedItem.set(req.item());
            return PutItemResponse.builder().build();
        });

        Instant t0 = Instant.parse("2026-12-30T15:00:00Z");
        DynamoSharedCircuitStateStore store = new DynamoSharedCircuitStateStore(
            client, sharedConfig(), Clock.fixed(t0, ZoneOffset.UTC));
        CircuitIdentity id = new CircuitIdentity("execution:tenant-a:orders");

        // 1. Cold-circuit hold uses conditional PutItem (never UpdateItem) with unbound policy fingerprint
        // and omits empty ExpressionAttributeValues so real AWS DynamoDB never returns ValidationException.
        SharedCircuitSnapshot held = store.placeMaintenanceHold(
            id, new SharedCircuitHoldRequest("hold-1", "automation", "pg-cutover", Duration.ofSeconds(60),
                Optional.of(Duration.ofSeconds(90))), t0)
            .toCompletableFuture().join();
        assertEquals(SharedCircuitStatus.HELD, held.status());
        assertEquals(t0, held.hold().orElseThrow().heldAt());
        assertEquals(t0.plusSeconds(60), held.openUntil());
        assertFalse(capturedPuts.getFirst().hasExpressionAttributeValues(),
            "Initial conditional PutItem must omit empty ExpressionAttributeValues for real AWS DynamoDB");
        verify(client, never()).updateItem(any(UpdateItemRequest.class));

        // 2. Reactive read with any valid policy succeeds on unbound fingerprint; probe acquisition grants 0 probes.
        assertEquals(SharedCircuitStatus.HELD, store.read(id, POLICY, t0.plusSeconds(5)).toCompletableFuture().join().status());
        SharedCircuitProbeDecision probe = store.acquireHalfOpenProbe(id, POLICY, "worker-1", t0.plusSeconds(5))
            .toCompletableFuture().join();
        assertFalse(probe.permitted());
        assertEquals(SharedCircuitStatus.HELD, probe.snapshot().status());
        verify(client, never()).transactWriteItems(any(TransactWriteItemsRequest.class));

        // 3. Conflicting holdId, blank expectedHoldId, and mismatched release fail closed.
        CompletionException holdConflict = assertThrows(CompletionException.class, () ->
            store.placeMaintenanceHold(
                id, new SharedCircuitHoldRequest("hold-2", "other", "other", Duration.ofSeconds(10)), t0.plusSeconds(10))
                .toCompletableFuture().join());
        assertInstanceOf(SharedCircuitHoldConflictException.class, holdConflict.getCause());

        CompletionException blankRelease = assertThrows(CompletionException.class, () ->
            store.releaseMaintenanceHold(id, Optional.of("   "), t0.plusSeconds(10))
                .toCompletableFuture().join());
        assertInstanceOf(IllegalArgumentException.class, blankRelease.getCause());

        CompletionException releaseConflict = assertThrows(CompletionException.class, () ->
            store.releaseMaintenanceHold(id, Optional.of("hold-2"), t0.plusSeconds(10))
                .toCompletableFuture().join());
        assertInstanceOf(SharedCircuitHoldConflictException.class, releaseConflict.getCause());

        // 4. Renewal breaching cumulative ceiling fails closed inside CAS; renewal within ceiling succeeds.
        CompletionException overCap = assertThrows(CompletionException.class, () ->
            store.placeMaintenanceHold(
                id, new SharedCircuitHoldRequest("hold-1", "automation", "too-long", Duration.ofSeconds(80),
                    Optional.of(Duration.ofSeconds(90))), t0.plusSeconds(20))
                .toCompletableFuture().join());
        assertInstanceOf(IllegalArgumentException.class, overCap.getCause());

        SharedCircuitSnapshot renewed = store.placeMaintenanceHold(
            id, new SharedCircuitHoldRequest("hold-1", "automation", "pg-cutover-ext", Duration.ofSeconds(60),
                Optional.of(Duration.ofSeconds(90))), t0.plusSeconds(20))
            .toCompletableFuture().join();
        assertEquals(t0, renewed.hold().orElseThrow().heldAt());
        assertEquals(t0.plusSeconds(80), renewed.openUntil());
        assertTrue(capturedPuts.getLast().hasExpressionAttributeValues(),
            "Version-fenced conditional PutItem must include :expected ExpressionAttributeValues");

        // 4b. Subsequent 4-arg renewal (omitting maxCumulativeDuration) MUST still honour persisted t0+90s ceiling.
        CompletionException uncappedOverCap = assertThrows(CompletionException.class, () ->
            store.placeMaintenanceHold(
                id, new SharedCircuitHoldRequest("hold-1", "automation", "uncapped", Duration.ofSeconds(70)),
                t0.plusSeconds(30))
                .toCompletableFuture().join());
        assertInstanceOf(IllegalArgumentException.class, uncappedOverCap.getCause());

        // 5. After fail-safe TTL expires, readState atomically reconciles HELD -> CLOSED via conditional PutItem.
        SharedCircuitSnapshot expired = store.readState(id, t0.plusSeconds(81)).toCompletableFuture().join();
        assertEquals(SharedCircuitStatus.CLOSED, expired.status());
        assertTrue(expired.hold().isEmpty());
        verify(client, never()).updateItem(any(UpdateItemRequest.class));
    }

    @Test
    void unconfiguredStoreNeverLatchesReadyAfterFailedRead() {
        PipelineResilienceConfig.SharedConfig emptyConfig = new PipelineResilienceConfig.SharedConfig() {
            @Override public Optional<String> dynamoTable() { return Optional.empty(); }
            @Override public Duration maxStateStaleness() { return Duration.ofSeconds(1); }
            @Override public Duration backendRetryDelay() { return Duration.ofSeconds(1); }
            @Override public Optional<String> region() { return Optional.empty(); }
            @Override public Optional<String> endpointOverride() { return Optional.empty(); }
        };
        DynamoSharedCircuitStateStore store = new DynamoSharedCircuitStateStore(
            emptyConfig, Clock.fixed(Instant.parse("2026-12-30T15:00:00Z"), ZoneOffset.UTC));
        assertFalse(store.isSharedCircuitStoreConfigured());
        assertThrows(CompletionException.class, () ->
            store.readState(new CircuitIdentity("orders-db"), Instant.parse("2026-12-30T15:00:00Z"))
                .toCompletableFuture().join());
        assertFalse(store.isSharedCircuitStoreConfigured(),
            "Failed read on unconfigured store must never construct client or latch readiness to true");
    }

    private static PipelineResilienceConfig.SharedConfig sharedConfig() {
        return new PipelineResilienceConfig.SharedConfig() {
            @Override
            public Optional<String> dynamoTable() {
                return Optional.of("shared-circuits");
            }

            @Override
            public Duration maxStateStaleness() {
                return Duration.ofSeconds(1);
            }

            @Override
            public Duration backendRetryDelay() {
                return Duration.ofSeconds(1);
            }

            @Override
            public Optional<String> region() {
                return Optional.empty();
            }

            @Override
            public Optional<String> endpointOverride() {
                return Optional.empty();
            }
        };
    }
}
