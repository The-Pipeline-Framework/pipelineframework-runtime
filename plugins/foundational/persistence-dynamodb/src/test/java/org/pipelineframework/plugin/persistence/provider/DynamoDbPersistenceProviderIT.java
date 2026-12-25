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
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.stream.Stream;
import jakarta.enterprise.inject.Instance;

import io.smallrye.mutiny.Multi;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.pipelineframework.persistence.PersistenceProvider;
import org.pipelineframework.persistence.document.DocumentCollectionSpec;
import org.pipelineframework.persistence.document.DocumentFieldSpec;
import org.pipelineframework.persistence.document.DocumentSink;
import org.pipelineframework.persistence.document.SnapshotDocumentAdapter;
import org.pipelineframework.plugin.persistence.PartialBatchPersistenceException;
import org.pipelineframework.plugin.persistence.PersistenceConfig;
import org.pipelineframework.plugin.persistence.PersistenceManager;
import org.pipelineframework.plugin.persistence.PersistenceService;
import org.testcontainers.localstack.LocalStackContainer;
import org.testcontainers.utility.DockerImageName;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.dynamodb.DynamoDbAsyncClient;
import software.amazon.awssdk.services.dynamodb.model.AttributeValue;
import software.amazon.awssdk.services.dynamodb.model.DescribeTimeToLiveRequest;
import software.amazon.awssdk.services.dynamodb.model.GetItemRequest;
import software.amazon.awssdk.services.dynamodb.model.TimeToLiveStatus;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * Real Testcontainers LocalStack DynamoDB integration test verifying
 * {@link DynamoDbPersistenceProvider}, {@link DynamoDbTableBootstrapper}, {@code @SnapshotTtl},
 * single-table self-describing keys, per-entity table overrides, and {@link PersistenceService}
 * end-to-end (ADR-0105).
 */
class DynamoDbPersistenceProviderIT {

    private static LocalStackContainer localstack;
    private static DynamoDbAsyncClient dynamoClient;

    record Address(String city, String country) {
    }

    record OrderSnapshot(
        UUID id,
        String customerEmail,
        BigDecimal amount,
        Instant createdAt,
        Optional<String> memo,
        String nullableNote,
        Address shippingAddress,
        List<String> tags,
        Map<String, String> metadata
    ) {
    }

    record SessionSnapshot(UUID id, String userId, Optional<Instant> expiresAt) {
    }

    record CompositeLedger(String tenantId, UUID entryId, BigDecimal amount) {
    }

    private static final SnapshotDocumentAdapter<OrderSnapshot> ORDER_ADAPTER = new SnapshotDocumentAdapter<>() {
        private final DocumentCollectionSpec spec = new DocumentCollectionSpec(
            "order_snapshots",
            List.of("id"),
            List.of(
                new DocumentFieldSpec("id", true, false),
                new DocumentFieldSpec("customerEmail", false, true),
                new DocumentFieldSpec("amount", false, true),
                new DocumentFieldSpec("createdAt", false, true),
                new DocumentFieldSpec("memo", false, true),
                new DocumentFieldSpec("nullableNote", false, true),
                new DocumentFieldSpec("shippingAddress", false, true),
                new DocumentFieldSpec("tags", false, true),
                new DocumentFieldSpec("metadata", false, true)));

        @Override public Class<OrderSnapshot> type() { return OrderSnapshot.class; }
        @Override public DocumentCollectionSpec collectionSpec() { return spec; }

        @Override
        public void bindId(OrderSnapshot value, DocumentSink sink) {
            sink.putUuid("_id", value.id());
        }

        @Override
        public void bindFields(OrderSnapshot value, DocumentSink sink) {
            sink.putString("customerEmail", value.customerEmail());
            sink.putDecimal("amount", value.amount());
            sink.putInstant("createdAt", value.createdAt());
            if (value.memo() != null && value.memo().isPresent()) {
                sink.putString("memo", value.memo().get());
            }
            sink.putString("nullableNote", value.nullableNote());
            sink.putDocument("shippingAddress", nested -> {
                nested.putString("city", value.shippingAddress().city());
                nested.putString("country", value.shippingAddress().country());
            });
            sink.putArray("tags", arr -> value.tags().forEach(arr::addString));
            sink.putDocument("metadata", m -> value.metadata().forEach(m::putString));
        }
    };

    private static final SnapshotDocumentAdapter<SessionSnapshot> SESSION_ADAPTER = new SnapshotDocumentAdapter<>() {
        private final DocumentCollectionSpec spec = new DocumentCollectionSpec(
            "session_snapshots",
            List.of("id"),
            List.of(
                new DocumentFieldSpec("id", true, false),
                new DocumentFieldSpec("userId", false, false),
                new DocumentFieldSpec("expiresAt", false, true)),
            Optional.of("expiresAt"));

        @Override public Class<SessionSnapshot> type() { return SessionSnapshot.class; }
        @Override public DocumentCollectionSpec collectionSpec() { return spec; }

        @Override
        public void bindId(SessionSnapshot value, DocumentSink sink) {
            sink.putUuid("_id", value.id());
        }

        @Override
        public void bindFields(SessionSnapshot value, DocumentSink sink) {
            sink.putString("userId", value.userId());
            if (value.expiresAt() != null && value.expiresAt().isPresent()) {
                sink.putTtlEpochSeconds("expiresAt", value.expiresAt().get().getEpochSecond());
            }
        }
    };

    private static final SnapshotDocumentAdapter<CompositeLedger> COMPOSITE_ADAPTER = new SnapshotDocumentAdapter<>() {
        private final DocumentCollectionSpec spec = new DocumentCollectionSpec(
            "composite_ledger",
            List.of("tenantId", "entryId"),
            List.of(
                new DocumentFieldSpec("tenantId", true, false),
                new DocumentFieldSpec("entryId", true, false),
                new DocumentFieldSpec("amount", false, false)));

        @Override public Class<CompositeLedger> type() { return CompositeLedger.class; }
        @Override public DocumentCollectionSpec collectionSpec() { return spec; }

        @Override
        public void bindId(CompositeLedger value, DocumentSink sink) {
            sink.putDocument("_id", idSink -> {
                idSink.putString("tenantId", value.tenantId());
                idSink.putUuid("entryId", value.entryId());
            });
        }

        @Override
        public void bindFields(CompositeLedger value, DocumentSink sink) {
            sink.putString("tenantId", value.tenantId());
            sink.putUuid("entryId", value.entryId());
            sink.putDecimal("amount", value.amount());
        }
    };

    @BeforeAll
    static void startLocalStack() {
        localstack = new LocalStackContainer(DockerImageName.parse("localstack/localstack:3.8"))
            .withServices("dynamodb");
        localstack.start();
        dynamoClient = DynamoDbAsyncClient.builder()
            .endpointOverride(localstack.getEndpoint())
            .region(Region.of(localstack.getRegion()))
            .credentialsProvider(StaticCredentialsProvider.create(AwsBasicCredentials.create(
                localstack.getAccessKey(), localstack.getSecretKey())))
            .build();
    }

    @AfterAll
    static void stopLocalStack() {
        if (dynamoClient != null) {
            dynamoClient.close();
        }
        if (localstack != null) {
            localstack.stop();
        }
    }

    @Test
    void persistsSingleTableMultiEntityWithTtlBootstrapPerEntityOverrideIgnoreAndUpsert() throws Exception {
        String suffix = UUID.randomUUID().toString().substring(0, 8);
        String sharedTable = "tpf-shared-" + suffix;
        String ledgerTable = "tpf-ledger-" + suffix;

        DynamoDbPersistenceConfig config = newConfig(
            Optional.of(sharedTable),
            Optional.empty(),
            Map.of("composite_ledger", ledgerTable),
            true);
        List<SnapshotDocumentAdapter<?>> adapters = List.of(ORDER_ADAPTER, SESSION_ADAPTER, COMPOSITE_ADAPTER);
        DynamoDbTableBootstrapper.ensureTables(dynamoClient, config, adapters);

        // Verify TTL was enabled on sharedTable (which hosts SESSION_ADAPTER)
        var ttlDesc = dynamoClient.describeTimeToLive(
            DescribeTimeToLiveRequest.builder().tableName(sharedTable).build()).join().timeToLiveDescription();
        assertTrue(ttlDesc.timeToLiveStatus() == TimeToLiveStatus.ENABLED
            || ttlDesc.timeToLiveStatus() == TimeToLiveStatus.ENABLING);
        assertEquals("ttl", ttlDesc.attributeName());

        DynamoDbPersistenceProvider provider = newProvider(config, adapters);
        PersistenceService<OrderSnapshot> ignoreOrders = persistenceService(provider, "ignore", 64);

        UUID orderId = UUID.randomUUID();
        Instant ts = Instant.parse("2026-12-25T10:00:00Z");
        OrderSnapshot initial = new OrderSnapshot(
            orderId, "alice@example.com", new BigDecimal("49.99"), ts,
            Optional.empty(), null, new Address("Madrid", "ES"),
            List.of("priority", "eu"), Map.of("channel", "web"));

        assertEquals(initial, ignoreOrders.process(initial).await().indefinitely());

        Map<String, AttributeValue> stored = getItem(sharedTable,
            "order_snapshots#" + orderId, "order_snapshots#" + orderId);
        assertEquals("order_snapshots", stored.get("_entityType").s());
        assertEquals(orderId.toString(), stored.get("id").s());
        assertEquals("alice@example.com", stored.get("customerEmail").s());
        assertEquals("49.99", stored.get("amount").n());
        assertEquals(ts.toString(), stored.get("createdAt").s());
        assertFalse(stored.containsKey("memo"), "Optional.empty() must omit attribute (ADR-0016)");
        assertTrue(stored.containsKey("nullableNote"), "Explicit null must be stored as NUL");
        assertTrue(Boolean.TRUE.equals(stored.get("nullableNote").nul()));
        assertEquals("Madrid", stored.get("shippingAddress").m().get("city").s());
        assertEquals(2, stored.get("tags").l().size());

        // Duplicate PK under IGNORE must not overwrite existing item
        OrderSnapshot dupAttempt = new OrderSnapshot(
            orderId, "alice@example.com", new BigDecimal("999.00"), ts,
            Optional.of("should-not-write"), "changed", new Address("Paris", "FR"),
            List.of("other"), Map.of());
        assertEquals(dupAttempt, ignoreOrders.process(dupAttempt).await().indefinitely());
        Map<String, AttributeValue> afterIgnore = getItem(sharedTable,
            "order_snapshots#" + orderId, "order_snapshots#" + orderId);
        assertEquals("49.99", afterIgnore.get("amount").n());
        assertFalse(afterIgnore.containsKey("memo"));

        // UPSERT overwrites existing item atomically
        PersistenceService<OrderSnapshot> upsertOrders = persistenceService(provider, "upsert", 64);
        OrderSnapshot updated = new OrderSnapshot(
            orderId, "alice@example.com", new BigDecimal("75.25"), ts,
            Optional.of("upgraded"), "note-2", new Address("Lisbon", "PT"),
            List.of("vip"), Map.of("tier", "gold"));
        assertEquals(updated, upsertOrders.process(updated).await().indefinitely());
        Map<String, AttributeValue> afterUpsert = getItem(sharedTable,
            "order_snapshots#" + orderId, "order_snapshots#" + orderId);
        assertEquals("75.25", afterUpsert.get("amount").n());
        assertEquals("upgraded", afterUpsert.get("memo").s());

        // Session with @SnapshotTtl present vs omitted in the same shared table
        UUID expiringId = UUID.randomUUID();
        UUID permanentId = UUID.randomUUID();
        Instant expiry = Instant.parse("2030-01-01T00:00:00Z");
        provider.persist(new SessionSnapshot(expiringId, "u-1", Optional.of(expiry))).await().indefinitely();
        provider.persist(new SessionSnapshot(permanentId, "u-2", Optional.empty())).await().indefinitely();

        Map<String, AttributeValue> expiringItem = getItem(sharedTable,
            "session_snapshots#" + expiringId, "session_snapshots#" + expiringId);
        assertEquals(Long.toString(expiry.getEpochSecond()), expiringItem.get("expiresAt").n());
        assertEquals(Long.toString(expiry.getEpochSecond()), expiringItem.get("ttl").n());

        Map<String, AttributeValue> permanentItem = getItem(sharedTable,
            "session_snapshots#" + permanentId, "session_snapshots#" + permanentId);
        assertFalse(permanentItem.containsKey("expiresAt"));
        assertFalse(permanentItem.containsKey("ttl"));

        // Composite ledger routes to its dedicated table via entity-tables override with self-describing pk
        UUID entryId = UUID.randomUUID();
        CompositeLedger ledger = new CompositeLedger("tenant-a", entryId, new BigDecimal("10.50"));
        provider.persist(ledger).await().indefinitely();
        Map<String, AttributeValue> storedLedger = getItem(ledgerTable,
            "composite_ledger#tenant-a", entryId.toString());
        assertEquals("composite_ledger", storedLedger.get("_entityType").s());
        assertEquals(0, new BigDecimal("10.50").compareTo(new BigDecimal(storedLedger.get("amount").n())));
    }

    @Test
    void executesMultiChunkBatchUpsertWithSameKeyDedupBatchIgnoreAndPartialPrefixFail() throws Exception {
        String table = "tpf-batch-" + UUID.randomUUID().toString().substring(0, 8);
        DynamoDbPersistenceConfig config = newConfig(Optional.of(table), Optional.empty(), Map.of(), true);
        List<SnapshotDocumentAdapter<?>> adapters = List.of(COMPOSITE_ADAPTER);
        DynamoDbTableBootstrapper.ensureTables(dynamoClient, config, adapters);
        DynamoDbPersistenceProvider provider = newProvider(config, adapters);

        // 1. BatchWriteItem > 25 items (32 items) including duplicate key in the first 25-item chunk
        List<Object> upsertBatch = new ArrayList<>();
        UUID dupEntryId = UUID.randomUUID();
        upsertBatch.add(new CompositeLedger("tenant-b", dupEntryId, new BigDecimal("1.00")));
        for (int i = 0; i < 30; i++) {
            upsertBatch.add(new CompositeLedger("tenant-b", UUID.randomUUID(), BigDecimal.valueOf(10 + i)));
        }
        // Duplicate of item 0 within the same chunk (insert at index 5 to stay inside chunk 0..24)
        upsertBatch.add(5, new CompositeLedger("tenant-b", dupEntryId, new BigDecimal("99.99")));

        List<Object> upserted = provider.persistOrUpdateBatch(upsertBatch).await().indefinitely();
        assertEquals(upsertBatch.size(), upserted.size());
        Map<String, AttributeValue> dedupedItem = getItem(table, "composite_ledger#tenant-b", dupEntryId.toString());
        assertEquals("99.99", dedupedItem.get("amount").n(), "Last-write-wins within BatchWriteItem chunk");

        // 2. Stream ignore via PersistenceService preserves input order and ignores duplicates
        UUID c1Id = UUID.randomUUID();
        UUID c2Id = UUID.randomUUID();
        CompositeLedger c1 = new CompositeLedger("tenant-c", c1Id, new BigDecimal("10.00"));
        CompositeLedger c2 = new CompositeLedger("tenant-c", c2Id, new BigDecimal("20.00"));
        CompositeLedger c1Dup = new CompositeLedger("tenant-c", c1Id, new BigDecimal("999.00"));
        PersistenceService<CompositeLedger> ignoreStream = persistenceService(provider, "ignore", 16);
        List<CompositeLedger> emitted = ignoreStream.process(Multi.createFrom().items(c1, c2, c1Dup))
            .collect().asList().await().indefinitely();
        assertEquals(List.of(c1, c2, c1Dup), emitted);
        assertEquals(0, new BigDecimal("10.00").compareTo(
            new BigDecimal(getItem(table, "composite_ledger#tenant-c", c1Id.toString()).get("amount").n())));

        // 3. Ordered persistBatch reports exact committed prefix on mid-batch duplicate
        CompositeLedger c3 = new CompositeLedger("tenant-c", UUID.randomUUID(), new BigDecimal("30.00"));
        PartialBatchPersistenceException partial = assertThrows(
            PartialBatchPersistenceException.class,
            () -> provider.persistBatch(List.of(c3, c1)).await().indefinitely());
        assertEquals(List.of(c3), partial.committedEntities());
        assertEquals(1, partial.failedIndex());
    }

    private static Map<String, AttributeValue> getItem(String table, String pk, String sk) {
        return dynamoClient.getItem(GetItemRequest.builder()
            .tableName(table)
            .key(Map.of("pk", AttributeValue.fromS(pk), "sk", AttributeValue.fromS(sk)))
            .consistentRead(true)
            .build()).join().item();
    }

    private static DynamoDbPersistenceConfig newConfig(
        Optional<String> table,
        Optional<String> tablePrefix,
        Map<String, String> entityTables,
        boolean autoCreateTable
    ) {
        return new DynamoDbPersistenceConfig() {
            @Override public Optional<String> table() { return table; }
            @Override public Optional<String> tablePrefix() { return tablePrefix; }
            @Override public Map<String, String> entityTables() { return entityTables; }
            @Override public String pkAttribute() { return "pk"; }
            @Override public String skAttribute() { return "sk"; }
            @Override public String entityTypeAttribute() { return "_entityType"; }
            @Override public String ttlAttribute() { return "ttl"; }
            @Override public boolean autoCreateTable() { return autoCreateTable; }
            @Override public int maxConcurrency() { return 8; }
            @Override public int batchRetryMaxAttempts() { return 5; }
        };
    }

    @SuppressWarnings("unchecked")
    private static DynamoDbPersistenceProvider newProvider(
        DynamoDbPersistenceConfig config,
        List<SnapshotDocumentAdapter<?>> adapters
    ) {
        Instance<DynamoDbAsyncClient> clientInstance = mock(Instance.class);
        when(clientInstance.isResolvable()).thenReturn(true);
        when(clientInstance.get()).thenReturn(dynamoClient);
        return new DynamoDbPersistenceProvider(
            clientInstance,
            new SnapshotDocumentAdapterRegistry(adapters),
            config);
    }

    @SuppressWarnings("unchecked")
    private static <T> PersistenceService<T> persistenceService(
        DynamoDbPersistenceProvider provider,
        String duplicateKeyPolicy,
        int batchMaxSize
    ) throws Exception {
        PersistenceConfig cfg = new PersistenceConfig() {
            @Override public String duplicateKey() { return duplicateKeyPolicy; }
            @Override public Optional<String> providerClass() { return Optional.of(DynamoDbPersistenceProvider.class.getName()); }
            @Override public int vertxContextTimeoutSeconds() { return 30; }
            @Override public boolean batchEnabled() { return true; }
            @Override public int batchMaxSize() { return batchMaxSize; }
            @Override public Optional<String> ordering() { return Optional.empty(); }
        };

        Instance<PersistenceProvider<?>> providers = mock(Instance.class);
        when(providers.stream()).thenAnswer(ignored -> Stream.of((PersistenceProvider<?>) provider));
        PersistenceManager manager = new PersistenceManager();
        setField(manager, "providerInstance", providers);
        setField(manager, "persistenceConfig", cfg);
        var init = PersistenceManager.class.getDeclaredMethod("init");
        init.setAccessible(true);
        init.invoke(manager);

        PersistenceService<T> service = new PersistenceService<>();
        setField(service, "persistenceManager", manager);
        setField(service, "config", cfg);
        return service;
    }

    private static void setField(Object target, String fieldName, Object value) throws Exception {
        Field field = target.getClass().getDeclaredField(fieldName);
        field.setAccessible(true);
        field.set(target, value);
    }
}
