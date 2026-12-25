/*
 * Copyright (c) 2023-2026 Mariano Barcia
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.pipelineframework.plugin.persistence.provider;

import java.lang.reflect.Field;
import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;
import jakarta.enterprise.inject.CreationException;
import jakarta.enterprise.inject.Instance;

import org.junit.jupiter.api.Test;
import org.pipelineframework.persistence.document.DocumentCollectionSpec;
import org.pipelineframework.persistence.document.DocumentFieldSpec;
import org.pipelineframework.persistence.document.DocumentSink;
import org.pipelineframework.persistence.document.SnapshotDocumentAdapter;
import org.pipelineframework.plugin.persistence.PartialBatchPersistenceException;
import org.pipelineframework.plugin.persistence.PersistenceConfig;
import software.amazon.awssdk.awscore.exception.AwsErrorDetails;
import software.amazon.awssdk.core.exception.SdkClientException;
import software.amazon.awssdk.services.dynamodb.DynamoDbAsyncClient;
import software.amazon.awssdk.services.dynamodb.model.AttributeValue;
import software.amazon.awssdk.services.dynamodb.model.BatchWriteItemRequest;
import software.amazon.awssdk.services.dynamodb.model.BatchWriteItemResponse;
import software.amazon.awssdk.services.dynamodb.model.ConditionalCheckFailedException;
import software.amazon.awssdk.services.dynamodb.model.CreateTableRequest;
import software.amazon.awssdk.services.dynamodb.model.DescribeTableRequest;
import software.amazon.awssdk.services.dynamodb.model.DescribeTableResponse;
import software.amazon.awssdk.services.dynamodb.model.DescribeTimeToLiveRequest;
import software.amazon.awssdk.services.dynamodb.model.DescribeTimeToLiveResponse;
import software.amazon.awssdk.services.dynamodb.model.DynamoDbException;
import software.amazon.awssdk.services.dynamodb.model.InternalServerErrorException;
import software.amazon.awssdk.services.dynamodb.model.ProvisionedThroughputExceededException;
import software.amazon.awssdk.services.dynamodb.model.PutItemRequest;
import software.amazon.awssdk.services.dynamodb.model.PutItemResponse;
import software.amazon.awssdk.services.dynamodb.model.TableDescription;
import software.amazon.awssdk.services.dynamodb.model.TableStatus;
import software.amazon.awssdk.services.dynamodb.model.TimeToLiveDescription;
import software.amazon.awssdk.services.dynamodb.model.TimeToLiveStatus;
import software.amazon.awssdk.services.dynamodb.model.UpdateTimeToLiveRequest;
import software.amazon.awssdk.services.dynamodb.model.UpdateTimeToLiveResponse;
import software.amazon.awssdk.services.dynamodb.model.WriteRequest;
import software.amazon.awssdk.services.dynamodb.waiters.DynamoDbAsyncWaiter;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * Requirements-first adversarial verification suite for ADR-0105 runtime obligations
 * ({@code RT-01}..{@code RT-09}): single-table key injectivity, cross-adapter TTL deletion guard,
 * {@code ttl-attribute} reserved-key collisions, bootstrapper conflicting TTL & {@code CREATING}
 * wait, {@code BatchWriteItem} chunking & partial {@code unprocessedItems} prefix accounting,
 * {@code duplicate-key=fail} multi-chunk prefix, {@code persistBatchIgnore} bounded concurrency &
 * partial prefix, wire encoding edge cases, and unconfigured client availability.
 */
class DynamoDbPersistenceAdversarialTest {

    record ItemEntity(String id, String payload) {
    }

    record AlternateTableItem(String id, String payload) {
    }

    private static final SnapshotDocumentAdapter<ItemEntity> ITEM_ADAPTER = new SnapshotDocumentAdapter<>() {
        private final DocumentCollectionSpec spec = new DocumentCollectionSpec(
            "items",
            List.of("id"),
            List.of(
                new DocumentFieldSpec("id", true, false),
                new DocumentFieldSpec("payload", false, true)));

        @Override public Class<ItemEntity> type() { return ItemEntity.class; }
        @Override public DocumentCollectionSpec collectionSpec() { return spec; }
        @Override public void bindId(ItemEntity value, DocumentSink sink) { sink.putString("_id", value.id()); }
        @Override public void bindFields(ItemEntity value, DocumentSink sink) { sink.putString("payload", value.payload()); }
    };

    private static final SnapshotDocumentAdapter<AlternateTableItem> ALT_ADAPTER = new SnapshotDocumentAdapter<>() {
        private final DocumentCollectionSpec spec = new DocumentCollectionSpec(
            "alt_items",
            List.of("id"),
            List.of(
                new DocumentFieldSpec("id", true, false),
                new DocumentFieldSpec("payload", false, true)));

        @Override public Class<AlternateTableItem> type() { return AlternateTableItem.class; }
        @Override public DocumentCollectionSpec collectionSpec() { return spec; }
        @Override public void bindId(AlternateTableItem value, DocumentSink sink) { sink.putString("_id", value.id()); }
        @Override public void bindFields(AlternateTableItem value, DocumentSink sink) { sink.putString("payload", value.payload()); }
    };

    @Test
    void rt01KeyCodecGuaranteesInjectivityAcrossDelimiterPercentCrossEntityCompositeAndRejectsEmpty() {
        DocumentCollectionSpec singleOrder = new DocumentCollectionSpec(
            "order", List.of("id"), List.of(new DocumentFieldSpec("id", true, false)));
        DocumentCollectionSpec singleE = new DocumentCollectionSpec(
            "e", List.of("id"), List.of(new DocumentFieldSpec("id", true, false)));
        DocumentCollectionSpec comp2 = new DocumentCollectionSpec(
            "e", List.of("a", "b"), List.of(
                new DocumentFieldSpec("a", true, false),
                new DocumentFieldSpec("b", true, false)));
        DocumentCollectionSpec comp3 = new DocumentCollectionSpec(
            "e", List.of("a", "b", "c"), List.of(
                new DocumentFieldSpec("a", true, false),
                new DocumentFieldSpec("b", true, false),
                new DocumentFieldSpec("c", true, false)));

        // Escaping order: a#b vs a%23b; a%b vs a%25b
        var kHash = DynamoDbKeyCodec.encodeKey(singleOrder, Map.of("_id", AttributeValue.fromS("a#b")));
        var kPct23 = DynamoDbKeyCodec.encodeKey(singleOrder, Map.of("_id", AttributeValue.fromS("a%23b")));
        assertEquals("order#a%23b", kHash.pk());
        assertEquals("order#a%2523b", kPct23.pk());
        assertNotEquals(kHash, kPct23);

        var kPct = DynamoDbKeyCodec.encodeKey(singleOrder, Map.of("_id", AttributeValue.fromS("a%b")));
        var kPct25 = DynamoDbKeyCodec.encodeKey(singleOrder, Map.of("_id", AttributeValue.fromS("a%25b")));
        assertNotEquals(kPct, kPct25);

        // Composite boundaries: (a#b, c) vs (a, b#c)
        var c1 = DynamoDbKeyCodec.encodeKey(comp2, Map.of("_id", AttributeValue.fromM(Map.of(
            "a", AttributeValue.fromS("a#b"), "b", AttributeValue.fromS("c")))));
        var c2 = DynamoDbKeyCodec.encodeKey(comp2, Map.of("_id", AttributeValue.fromM(Map.of(
            "a", AttributeValue.fromS("a"), "b", AttributeValue.fromS("b#c")))));
        assertNotEquals(c1, c2);

        // 3-part composite boundaries: (x, a#b, c) vs (x, a, b#c)
        var t1 = DynamoDbKeyCodec.encodeKey(comp3, Map.of("_id", AttributeValue.fromM(Map.of(
            "a", AttributeValue.fromS("x"), "b", AttributeValue.fromS("a#b"), "c", AttributeValue.fromS("c")))));
        var t2 = DynamoDbKeyCodec.encodeKey(comp3, Map.of("_id", AttributeValue.fromM(Map.of(
            "a", AttributeValue.fromS("x"), "b", AttributeValue.fromS("a"), "c", AttributeValue.fromS("b#c")))));
        assertNotEquals(t1, t2);

        // Single vs composite cross-shape on shared table
        var sShape = DynamoDbKeyCodec.encodeKey(singleE, Map.of("_id", AttributeValue.fromS("1")));
        var cShape = DynamoDbKeyCodec.encodeKey(comp2, Map.of("_id", AttributeValue.fromM(Map.of(
            "a", AttributeValue.fromS("1"), "b", AttributeValue.fromS("e#1")))));
        assertEquals("e#1", sShape.sk());
        assertEquals("e%231", cShape.sk());
        assertNotEquals(sShape, cShape);

        // Empty and null ID segments rejected before DynamoDB call
        assertThrows(IllegalArgumentException.class, () ->
            DynamoDbKeyCodec.encodeKey(singleOrder, Map.of("_id", AttributeValue.fromS(""))));
        assertThrows(IllegalStateException.class, () ->
            DynamoDbKeyCodec.encodeKey(singleOrder, Map.of("_id", AttributeValue.fromNul(true))));
        assertThrows(IllegalArgumentException.class, () ->
            DynamoDbKeyCodec.encodeKey(comp2, Map.of("_id", AttributeValue.fromM(Map.of(
                "a", AttributeValue.fromS("x"), "b", AttributeValue.fromS(""))))));
    }

    @Test
    void rt02AndRt03GuardRejectsCrossAdapterTtlDeletionAndReservedTtlAttributeWhileAllowingSelfMatch() throws Exception {
        record SessionStub(String id) {}
        record OrderStub(String id) {}
        record TokenStub(String id) {}

        SnapshotDocumentAdapter<SessionStub> ttlAdapter = stubAdapter(SessionStub.class, new DocumentCollectionSpec(
            "sessions",
            List.of("id"),
            List.of(
                new DocumentFieldSpec("id", true, false),
                new DocumentFieldSpec("expiresAt", false, true)),
            Optional.of("expiresAt")));
        SnapshotDocumentAdapter<OrderStub> innocentAdapterWithTtlField = stubAdapter(OrderStub.class, new DocumentCollectionSpec(
            "orders",
            List.of("id"),
            List.of(
                new DocumentFieldSpec("id", true, false),
                new DocumentFieldSpec("ttl", false, true))));

        DynamoDbPersistenceConfig sharedConfig = config("shared-tbl", Map.of(), "ttl", false, 4, 3);
        DynamoDbPersistenceConfigurationGuard guard = newGuard(sharedConfig, List.of(ttlAdapter, innocentAdapterWithTtlField));
        IllegalStateException crossErr = assertThrows(IllegalStateException.class, guard::validateAndBootstrap);
        assertTrue(crossErr.getMessage().contains("orders") && crossErr.getMessage().contains("ttl"),
            "Expected cross-adapter TTL collision diagnostic, got: " + crossErr.getMessage());

        // Routing orders to its own dedicated table avoids the TTL collision cleanly
        DynamoDbPersistenceConfig separatedConfig = config("shared-tbl", Map.of("orders", "orders-tbl"), "ttl", false, 4, 3);
        newGuard(separatedConfig, List.of(ttlAdapter, innocentAdapterWithTtlField)).validateAndBootstrap();

        // Legitimate self-match: @SnapshotTtl field also named "ttl" matches ttl-attribute="ttl"
        SnapshotDocumentAdapter<TokenStub> selfMatchTtl = stubAdapter(TokenStub.class, new DocumentCollectionSpec(
            "tokens",
            List.of("id"),
            List.of(
                new DocumentFieldSpec("id", true, false),
                new DocumentFieldSpec("ttl", false, true)),
            Optional.of("ttl")));
        newGuard(sharedConfig, List.of(selfMatchTtl)).validateAndBootstrap();

        // Reserved attribute collisions: ttl-attribute = pk / _id / blank rejected
        assertThrows(IllegalStateException.class,
            () -> newGuard(config("shared-tbl", Map.of(), "pk", false, 4, 3), List.of(ttlAdapter)).validateAndBootstrap());
        assertThrows(IllegalStateException.class,
            () -> newGuard(config("shared-tbl", Map.of(), "_id", false, 4, 3), List.of(ttlAdapter)).validateAndBootstrap());
        assertThrows(IllegalStateException.class,
            () -> newGuard(config("shared-tbl", Map.of(), "   ", false, 4, 3), List.of(ttlAdapter)).validateAndBootstrap());
    }

    @Test
    void rt04BootstrapperFailsOnConflictingExistingTtlAttributeAndWaitsForCreatingTable() {
        SnapshotDocumentAdapter<Object> ttlAdapter = stubAdapter(Object.class, new DocumentCollectionSpec(
            "sessions",
            List.of("id"),
            List.of(
                new DocumentFieldSpec("id", true, false),
                new DocumentFieldSpec("expiresAt", false, true)),
            Optional.of("expiresAt")));
        DynamoDbPersistenceConfig cfg = config("app-tbl", Map.of(), "ttl", true, 4, 3);

        // 1. Conflicting existing TTL attribute "legacy_ttl" vs configured "ttl" -> fails fast
        DynamoDbAsyncClient conflictClient = mock(DynamoDbAsyncClient.class);
        when(conflictClient.describeTable(any(DescribeTableRequest.class))).thenReturn(
            CompletableFuture.completedFuture(DescribeTableResponse.builder()
                .table(TableDescription.builder().tableStatus(TableStatus.ACTIVE).build()).build()));
        when(conflictClient.describeTimeToLive(any(DescribeTimeToLiveRequest.class))).thenReturn(
            CompletableFuture.completedFuture(DescribeTimeToLiveResponse.builder()
                .timeToLiveDescription(TimeToLiveDescription.builder()
                    .timeToLiveStatus(TimeToLiveStatus.ENABLED)
                    .attributeName("legacy_ttl")
                    .build())
                .build()));
        IllegalStateException ttlConflict = assertThrows(IllegalStateException.class,
            () -> DynamoDbTableBootstrapper.ensureTables(conflictClient, cfg, List.of(ttlAdapter)));
        assertTrue(ttlConflict.getMessage().contains("legacy_ttl"));
        verify(conflictClient, never()).updateTimeToLive(any(UpdateTimeToLiveRequest.class));

        // 2. Existing table still CREATING -> waits via waiter before UpdateTimeToLive
        DynamoDbAsyncClient creatingClient = mock(DynamoDbAsyncClient.class);
        DynamoDbAsyncWaiter waiter = mock(DynamoDbAsyncWaiter.class);
        when(creatingClient.waiter()).thenReturn(waiter);
        when(waiter.waitUntilTableExists(any(DescribeTableRequest.class))).thenReturn(CompletableFuture.completedFuture(null));
        when(creatingClient.describeTable(any(DescribeTableRequest.class))).thenReturn(
            CompletableFuture.completedFuture(DescribeTableResponse.builder()
                .table(TableDescription.builder().tableStatus(TableStatus.CREATING).build()).build()));
        when(creatingClient.describeTimeToLive(any(DescribeTimeToLiveRequest.class))).thenReturn(
            CompletableFuture.completedFuture(DescribeTimeToLiveResponse.builder()
                .timeToLiveDescription(TimeToLiveDescription.builder()
                    .timeToLiveStatus(TimeToLiveStatus.DISABLED).build())
                .build()));
        when(creatingClient.updateTimeToLive(any(UpdateTimeToLiveRequest.class))).thenReturn(
            CompletableFuture.completedFuture(UpdateTimeToLiveResponse.builder().build()));

        DynamoDbTableBootstrapper.ensureTables(creatingClient, cfg, List.of(ttlAdapter));
        verify(creatingClient, never()).createTable(any(CreateTableRequest.class));
        verify(waiter).waitUntilTableExists(any(DescribeTableRequest.class));
        verify(creatingClient).updateTimeToLive(any(UpdateTimeToLiveRequest.class));
    }

    @Test
    void rt05UpsertBatchRetriesOnlyUnprocessedSubsetAndReportsAcknowledgedPrefixOnExhaustion() {
        DynamoDbAsyncClient client = mock(DynamoDbAsyncClient.class);
        List<Integer> observedBatchSizes = new CopyOnWriteArrayList<>();

        // Partial unprocessedItems: Attempt 1 returns 2 unprocessed (items 2, 3), Attempt 2 returns 1 (item 3), Attempt 3 succeeds
        AtomicInteger call = new AtomicInteger();
        when(client.batchWriteItem(any(BatchWriteItemRequest.class))).thenAnswer(inv -> {
            BatchWriteItemRequest req = inv.getArgument(0);
            List<WriteRequest> items = req.requestItems().get("tbl-up");
            observedBatchSizes.add(items.size());
            int n = call.incrementAndGet();
            if (n == 1) {
                return CompletableFuture.completedFuture(BatchWriteItemResponse.builder()
                    .unprocessedItems(Map.of("tbl-up", items.subList(2, items.size()))).build());
            }
            if (n == 2) {
                return CompletableFuture.completedFuture(BatchWriteItemResponse.builder()
                    .unprocessedItems(Map.of("tbl-up", items.subList(1, items.size()))).build());
            }
            return CompletableFuture.completedFuture(BatchWriteItemResponse.builder().build());
        });

        DynamoDbPersistenceProvider provider = newProvider(client, config("tbl-up", Map.of(), "ttl", false, 4, 4));
        List<Object> batch = List.of(
            new ItemEntity("1", "a"), new ItemEntity("2", "b"),
            new ItemEntity("3", "c"), new ItemEntity("4", "d"));
        assertEquals(batch, provider.persistOrUpdateBatch(batch).await().indefinitely());
        assertEquals(List.of(4, 2, 1), observedBatchSizes, "Retries must send ONLY unprocessed subset");

        // Exhaustion after acknowledging items 0 and 1 (item 2 stays unprocessed forever):
        // must report PartialBatchPersistenceException with exact confirmed leading prefix [0, 1]!
        DynamoDbAsyncClient exhaustClient = mock(DynamoDbAsyncClient.class);
        when(exhaustClient.batchWriteItem(any(BatchWriteItemRequest.class))).thenAnswer(inv -> {
            BatchWriteItemRequest req = inv.getArgument(0);
            List<WriteRequest> items = req.requestItems().get("tbl-up");
            List<WriteRequest> keep2 = items.stream()
                .filter(wr -> "items#3".equals(wr.putRequest().item().get("pk").s()))
                .toList();
            return CompletableFuture.completedFuture(BatchWriteItemResponse.builder()
                .unprocessedItems(Map.of("tbl-up", keep2)).build());
        });
        DynamoDbPersistenceProvider exhaustProvider = newProvider(
            exhaustClient, config("tbl-up", Map.of(), "ttl", false, 4, 2));
        PartialBatchPersistenceException partial = assertThrows(
            PartialBatchPersistenceException.class,
            () -> exhaustProvider.persistOrUpdateBatch(batch).await().indefinitely());
        assertEquals(batch.subList(0, 2), partial.committedEntities());
        assertEquals(2, partial.failedIndex());
        assertInstanceOf(ProvisionedThroughputExceededException.class, partial.getCause());
    }

    @Test
    void rt06FailBatchStopsAtExactFailureIndexAcross30ItemMultiChunkBoundary() {
        DynamoDbAsyncClient client = mock(DynamoDbAsyncClient.class);
        List<String> writtenPks = new CopyOnWriteArrayList<>();
        when(client.putItem(any(PutItemRequest.class))).thenAnswer(inv -> {
            PutItemRequest req = inv.getArgument(0);
            String pk = req.item().get("pk").s();
            if ("items#27".equals(pk)) {
                return CompletableFuture.failedFuture(ConditionalCheckFailedException.builder().message("dup").build());
            }
            if ("items#fail-mid".equals(pk)) {
                return CompletableFuture.failedFuture(InternalServerErrorException.builder().message("500").build());
            }
            writtenPks.add(pk);
            return CompletableFuture.completedFuture(PutItemResponse.builder().build());
        });

        DynamoDbPersistenceProvider provider = newProvider(client, config("tbl-fail", Map.of(), "ttl", false, 4, 3));
        List<Object> thirty = new ArrayList<>();
        for (int i = 0; i < 30; i++) {
            thirty.add(new ItemEntity(Integer.toString(i), "v" + i));
        }
        PartialBatchPersistenceException partial = assertThrows(
            PartialBatchPersistenceException.class,
            () -> provider.persistBatch(thirty).await().indefinitely());
        assertEquals(27, partial.committedEntities().size());
        assertEquals(27, partial.failedIndex());
        assertEquals(27, writtenPks.size(), "Items 28..29 must never be sent after failure at index 27");

        // Index 0 failure -> direct failure, NOT PartialBatchPersistenceException
        assertThrows(ConditionalCheckFailedException.class,
            () -> provider.persistBatch(List.of(new ItemEntity("27", "dup"), new ItemEntity("99", "x")))
                .await().indefinitely());

        // Non-duplicate failure at index 2 -> exact prefix [0, 1]
        List<Object> serverErrBatch = List.of(
            new ItemEntity("a", "1"), new ItemEntity("b", "2"),
            new ItemEntity("fail-mid", "3"), new ItemEntity("d", "4"));
        PartialBatchPersistenceException serverPartial = assertThrows(
            PartialBatchPersistenceException.class,
            () -> provider.persistBatch(serverErrBatch).await().indefinitely());
        assertEquals(serverErrBatch.subList(0, 2), serverPartial.committedEntities());
        assertEquals(2, serverPartial.failedIndex());
    }

    @Test
    void rt07IgnoreBatchEnforcesBoundedConcurrencyMultiTableNonDedupAndAccurateLeadingPrefix() {
        DynamoDbAsyncClient client = mock(DynamoDbAsyncClient.class);
        AtomicInteger inFlight = new AtomicInteger();
        AtomicInteger peakInFlight = new AtomicInteger();
        Set<String> seenTablePks = Collections.newSetFromMap(new ConcurrentHashMap<>());
        List<PutItemRequest> recordedPuts = new CopyOnWriteArrayList<>();

        when(client.putItem(any(PutItemRequest.class))).thenAnswer(inv -> {
            PutItemRequest req = inv.getArgument(0);
            int cur = inFlight.incrementAndGet();
            peakInFlight.accumulateAndGet(cur, Math::max);
            recordedPuts.add(req);
            String tablePk = req.tableName() + "|" + req.item().get("pk").s();
            seenTablePks.add(tablePk);
            return CompletableFuture.supplyAsync(() -> {
                try {
                    Thread.sleep(15);
                } catch (InterruptedException ignored) {
                    Thread.currentThread().interrupt();
                } finally {
                    inFlight.decrementAndGet();
                }
                if ("items#denied".equals(req.item().get("pk").s())) {
                    throw DynamoDbException.builder()
                        .statusCode(400)
                        .awsErrorDetails(AwsErrorDetails.builder().errorCode("AccessDeniedException").build())
                        .build();
                }
                return PutItemResponse.builder().build();
            });
        });

        DynamoDbPersistenceConfig cfg = config("tbl-main", Map.of("alt_items", "tbl-alt"), "ttl", false, 2, 3);
        DynamoDbPersistenceProvider provider = newProvider(client, cfg);

        // 1. Peak concurrency <= 2 across 10 items + intra-batch dedup keeps first-write-wins + multi-table distinct
        List<Object> mixed = new ArrayList<>();
        mixed.add(new ItemEntity("k1", "first"));
        mixed.add(new AlternateTableItem("k1", "other-table"));
        mixed.add(new ItemEntity("k1", "second-ignored"));
        for (int i = 2; i <= 9; i++) {
            mixed.add(new ItemEntity("k" + i, "v" + i));
        }
        assertEquals(mixed, provider.persistBatchIgnore(mixed).await().indefinitely());
        assertTrue(peakInFlight.get() <= 2, "Peak concurrency exceeded maxConcurrency=2: " + peakInFlight.get());
        long k1MainPuts = recordedPuts.stream()
            .filter(r -> "tbl-main".equals(r.tableName()) && "items#k1".equals(r.item().get("pk").s()))
            .count();
        assertEquals(1L, k1MainPuts, "Duplicate intra-batch key must issue only 1 PutItem");
        assertTrue(seenTablePks.contains("tbl-alt|alt_items#k1"), "Different table with same ID must NOT be deduped");

        // 2. Partial failure at index 2 reports confirmed leading prefix [0, 1]
        List<Object> partialFail = List.of(
            new ItemEntity("ok-0", "0"),
            new ItemEntity("ok-1", "1"),
            new ItemEntity("denied", "2"),
            new ItemEntity("ok-3", "3"));
        PartialBatchPersistenceException partial = assertThrows(
            PartialBatchPersistenceException.class,
            () -> provider.persistBatchIgnore(partialFail).await().indefinitely());
        assertEquals(partialFail.subList(0, 2), partial.committedEntities());
        assertEquals(2, partial.failedIndex());

        // 3. Failure at index 0 does NOT fabricate a leading prefix from succeeded index 1
        List<Object> headFail = List.of(new ItemEntity("denied", "0"), new ItemEntity("ok-after", "1"));
        DynamoDbException direct = assertThrows(
            DynamoDbException.class,
            () -> provider.persistBatchIgnore(headFail).await().indefinitely());
        assertEquals("AccessDeniedException", direct.awsErrorDetails().errorCode());
    }

    @Test
    void rt08AndRt09SinkWireEdgeCasesAndUnconfiguredClientAvailability() {
        DynamoAttributeValueSink sink = new DynamoAttributeValueSink(Optional.of("ttl"));
        assertThrows(IllegalArgumentException.class, () -> sink.putDouble("nan", Double.NaN));
        assertThrows(IllegalArgumentException.class, () -> sink.putDouble("inf", Double.POSITIVE_INFINITY));
        assertThrows(IllegalArgumentException.class, () -> sink.putDouble("ninf", Double.NEGATIVE_INFINITY));
        assertThrows(IllegalArgumentException.class, () -> sink.putValue("fnan", Float.NaN));
        assertThrows(IllegalArgumentException.class, () -> sink.putValue("finf", Float.POSITIVE_INFINITY));

        sink.putValue("exactFloat", 0.1f);
        sink.putString("emptyNonKey", "");
        sink.putBytes("emptyBytes", new byte[0]);
        sink.putNull("explicitNull");
        sink.putDecimal("dec", new BigDecimal("10.50"));

        Map<String, AttributeValue> attrs = sink.toAttributeMap();
        assertEquals("0.1", attrs.get("exactFloat").n());
        assertEquals("", attrs.get("emptyNonKey").s());
        assertArrayEquals(new byte[0], attrs.get("emptyBytes").b().asByteArray());
        assertTrue(Boolean.TRUE.equals(attrs.get("explicitNull").nul()));
        assertEquals("10.50", attrs.get("dec").n());

        // RT-09: CreationException / SdkClientException in CDI producer -> isClientAvailable() returns false cleanly
        @SuppressWarnings("unchecked")
        Instance<DynamoDbAsyncClient> creationFail = mock(Instance.class);
        when(creationFail.isResolvable()).thenReturn(true);
        when(creationFail.get()).thenThrow(new CreationException("missing region"));
        DynamoDbPersistenceProvider p1 = new DynamoDbPersistenceProvider(
            creationFail, new SnapshotDocumentAdapterRegistry(List.of(ITEM_ADAPTER)),
            config("tbl", Map.of(), "ttl", false, 4, 3));
        assertFalse(p1.isClientAvailable());
        assertFalse(p1.supports(new ItemEntity("1", "a")));

        @SuppressWarnings("unchecked")
        Instance<DynamoDbAsyncClient> sdkFail = mock(Instance.class);
        when(sdkFail.isResolvable()).thenReturn(true);
        when(sdkFail.get()).thenThrow(SdkClientException.create("Unable to load region"));
        DynamoDbPersistenceProvider p2 = new DynamoDbPersistenceProvider(
            sdkFail, new SnapshotDocumentAdapterRegistry(List.of(ITEM_ADAPTER)),
            config("tbl", Map.of(), "ttl", false, 4, 3));
        assertFalse(p2.isClientAvailable());
    }

    @SuppressWarnings("unchecked")
    private static DynamoDbPersistenceProvider newProvider(
        DynamoDbAsyncClient client,
        DynamoDbPersistenceConfig config
    ) {
        Instance<DynamoDbAsyncClient> inst = mock(Instance.class);
        when(inst.isResolvable()).thenReturn(true);
        when(inst.get()).thenReturn(client);
        return new DynamoDbPersistenceProvider(
            inst,
            new SnapshotDocumentAdapterRegistry(List.of(ITEM_ADAPTER, ALT_ADAPTER)),
            config);
    }

    @SuppressWarnings("unchecked")
    private static DynamoDbPersistenceConfigurationGuard newGuard(
        DynamoDbPersistenceConfig config,
        List<SnapshotDocumentAdapter<?>> adapters
    ) throws Exception {
        DynamoDbAsyncClient client = mock(DynamoDbAsyncClient.class);
        Instance<DynamoDbAsyncClient> inst = mock(Instance.class);
        when(inst.isResolvable()).thenReturn(true);
        when(inst.get()).thenReturn(client);

        SnapshotDocumentAdapterRegistry registry = new SnapshotDocumentAdapterRegistry(adapters);
        DynamoDbPersistenceProvider provider = new DynamoDbPersistenceProvider(inst, registry, config);
        PersistenceConfig pCfg = new PersistenceConfig() {
            @Override public String duplicateKey() { return "ignore"; }
            @Override public Optional<String> providerClass() { return Optional.of(DynamoDbPersistenceProvider.class.getName()); }
            @Override public int vertxContextTimeoutSeconds() { return 30; }
            @Override public boolean batchEnabled() { return true; }
            @Override public int batchMaxSize() { return 64; }
            @Override public Optional<String> ordering() { return Optional.empty(); }
        };
        DynamoDbPersistenceConfigurationGuard guard = new DynamoDbPersistenceConfigurationGuard();
        setField(guard, "persistenceConfig", pCfg);
        setField(guard, "dynamoProvider", provider);
        setField(guard, "adapterRegistry", registry);
        return guard;
    }

    private static <T> SnapshotDocumentAdapter<T> stubAdapter(Class<T> type, DocumentCollectionSpec spec) {
        return new SnapshotDocumentAdapter<>() {
            @Override public Class<T> type() { return type; }
            @Override public DocumentCollectionSpec collectionSpec() { return spec; }
            @Override public void bindId(T value, DocumentSink sink) {}
            @Override public void bindFields(T value, DocumentSink sink) {}
        };
    }

    private static DynamoDbPersistenceConfig config(
        String table,
        Map<String, String> entityTables,
        String ttlAttribute,
        boolean autoCreate,
        int maxConcurrency,
        int batchRetryMaxAttempts
    ) {
        return new DynamoDbPersistenceConfig() {
            @Override public Optional<String> table() { return Optional.ofNullable(table); }
            @Override public Optional<String> tablePrefix() { return Optional.empty(); }
            @Override public Map<String, String> entityTables() { return entityTables; }
            @Override public String pkAttribute() { return "pk"; }
            @Override public String skAttribute() { return "sk"; }
            @Override public String entityTypeAttribute() { return "_entityType"; }
            @Override public String ttlAttribute() { return ttlAttribute; }
            @Override public boolean autoCreateTable() { return autoCreate; }
            @Override public int maxConcurrency() { return maxConcurrency; }
            @Override public int batchRetryMaxAttempts() { return batchRetryMaxAttempts; }
        };
    }

    private static void setField(Object target, String fieldName, Object value) throws Exception {
        Field f = target.getClass().getDeclaredField(fieldName);
        f.setAccessible(true);
        f.set(target, value);
    }
}
