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
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.stream.Stream;
import jakarta.enterprise.inject.Instance;

import com.mongodb.client.model.Filters;
import com.mongodb.client.model.IndexOptions;
import com.mongodb.client.model.Indexes;
import com.mongodb.reactivestreams.client.MongoClient;
import com.mongodb.reactivestreams.client.MongoClients;
import io.quarkus.mongodb.impl.ReactiveMongoClientImpl;
import io.quarkus.mongodb.reactive.ReactiveMongoClient;
import io.quarkus.mongodb.reactive.ReactiveMongoCollection;
import io.smallrye.mutiny.Multi;
import org.bson.Document;
import org.bson.types.Decimal128;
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
import org.pipelineframework.step.NonRetryableException;
import org.testcontainers.mongodb.MongoDBContainer;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * Real Testcontainers MongoDB integration test verifying {@link MongoPersistenceProvider} and
 * {@link PersistenceService} end-to-end (ADR-0104).
 */
class MongoPersistenceProviderIT {

    private static final String TEST_DB = "tpf_persistence_it";
    private static MongoDBContainer mongoContainer;
    private static MongoClient rawClient;
    private static ReactiveMongoClient reactiveClient;

    record Address(String city, String country) {
    }

    record OrderSnapshot(
        UUID id,
        String email,
        BigDecimal amount,
        Instant createdAt,
        Optional<String> memo,
        String nullableNote,
        Address shippingAddress,
        List<String> tags,
        Map<String, String> metadata
    ) {
    }

    record MarkerSnapshot(UUID id) {
    }

    record CompositeLedger(String tenantId, UUID entryId, BigDecimal amount) {
    }

    private static final SnapshotDocumentAdapter<OrderSnapshot> ORDER_ADAPTER = new SnapshotDocumentAdapter<>() {
        private final DocumentCollectionSpec spec = new DocumentCollectionSpec(
            "order_snapshots",
            List.of("id"),
            List.of(
                new DocumentFieldSpec("id", true, false),
                new DocumentFieldSpec("email", false, true),
                new DocumentFieldSpec("amount", false, true),
                new DocumentFieldSpec("createdAt", false, true),
                new DocumentFieldSpec("memo", false, true),
                new DocumentFieldSpec("nullableNote", false, true),
                new DocumentFieldSpec("shippingAddress", false, true),
                new DocumentFieldSpec("tags", false, true),
                new DocumentFieldSpec("metadata", false, true)));

        @Override
        public Class<OrderSnapshot> type() {
            return OrderSnapshot.class;
        }

        @Override
        public DocumentCollectionSpec collectionSpec() {
            return spec;
        }

        @Override
        public void bindId(OrderSnapshot value, DocumentSink sink) {
            sink.putUuid("_id", value.id());
        }

        @Override
        public void bindFields(OrderSnapshot value, DocumentSink sink) {
            sink.putString("email", value.email());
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

    private static final SnapshotDocumentAdapter<MarkerSnapshot> MARKER_ADAPTER = new SnapshotDocumentAdapter<>() {
        private final DocumentCollectionSpec spec = new DocumentCollectionSpec(
            "marker_snapshots",
            List.of("id"),
            List.of(new DocumentFieldSpec("id", true, false)));

        @Override
        public Class<MarkerSnapshot> type() {
            return MarkerSnapshot.class;
        }

        @Override
        public DocumentCollectionSpec collectionSpec() {
            return spec;
        }

        @Override
        public void bindId(MarkerSnapshot value, DocumentSink sink) {
            sink.putUuid("_id", value.id());
        }

        @Override
        public void bindFields(MarkerSnapshot value, DocumentSink sink) {
            // Intentionally empty: exercises all-ID $setOnInsert edge case.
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

        @Override
        public Class<CompositeLedger> type() {
            return CompositeLedger.class;
        }

        @Override
        public DocumentCollectionSpec collectionSpec() {
            return spec;
        }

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
    static void startMongo() {
        mongoContainer = new MongoDBContainer("mongo:7.0");
        mongoContainer.start();
        rawClient = MongoClients.create(mongoContainer.getConnectionString());
        reactiveClient = new ReactiveMongoClientImpl(rawClient);
    }

    @AfterAll
    static void stopMongo() {
        if (rawClient != null) {
            rawClient.close();
        }
        if (mongoContainer != null) {
            mongoContainer.stop();
        }
    }

    @Test
    void persistsRichDocumentsWithPresenceNullabilityIgnoreUpsertAndSecondaryUniqueFailClosed() throws Exception {
        String prefix = "t1_" + UUID.randomUUID().toString().substring(0, 8) + "_";
        MongoPersistenceProvider provider = newProvider(prefix);
        ReactiveMongoCollection<Document> orders = reactiveClient.getDatabase(TEST_DB)
            .getCollection(prefix + "order_snapshots");
        orders.createIndex(Indexes.ascending("email"), new IndexOptions().unique(true)).await().indefinitely();

        UUID id1 = UUID.randomUUID();
        Instant ts = Instant.parse("2026-12-23T18:30:00Z");
        OrderSnapshot initial = new OrderSnapshot(
            id1, "alice@example.com", new BigDecimal("49.99"), ts,
            Optional.empty(), null, new Address("Madrid", "ES"),
            List.of("priority", "eu"), Map.of("channel", "web"));

        PersistenceService<OrderSnapshot> ignoreSvc = persistenceService(provider, "ignore", 64);
        assertEquals(initial, ignoreSvc.process(initial).await().indefinitely());

        Document stored = orders.find(Filters.eq("_id", id1.toString())).collect().first().await().indefinitely();
        assertEquals("alice@example.com", stored.getString("email"));
        assertEquals(new Decimal128(new BigDecimal("49.99")), stored.get("amount"));
        assertEquals(ts, stored.getDate("createdAt").toInstant());
        // ADR-0016: Optional.empty() omitted; explicit null retained
        assertFalse(stored.containsKey("memo"), "Optional.empty() must omit field");
        assertTrue(stored.containsKey("nullableNote"), "Explicit null must retain key");
        assertNull(stored.get("nullableNote"));
        assertEquals("Madrid", stored.get("shippingAddress", Document.class).getString("city"));
        assertEquals(List.of("priority", "eu"), stored.getList("tags", String.class));

        // Duplicate _id under IGNORE must NOT overwrite existing document
        OrderSnapshot dupPkAttempt = new OrderSnapshot(
            id1, "alice@example.com", new BigDecimal("999.00"), ts,
            Optional.of("should-not-write"), "changed", new Address("Paris", "FR"),
            List.of("other"), Map.of());
        assertEquals(dupPkAttempt, ignoreSvc.process(dupPkAttempt).await().indefinitely());
        Document afterIgnore = orders.find(Filters.eq("_id", id1.toString())).collect().first().await().indefinitely();
        assertEquals(new Decimal128(new BigDecimal("49.99")), afterIgnore.get("amount"));
        assertFalse(afterIgnore.containsKey("memo"));

        // Secondary unique index violation (new _id, duplicate email) MUST fail closed even under IGNORE
        OrderSnapshot secondaryDup = new OrderSnapshot(
            UUID.randomUUID(), "alice@example.com", new BigDecimal("10.00"), ts,
            Optional.empty(), null, new Address("Berlin", "DE"), List.of(), Map.of());
        Throwable secFailure = assertThrows(
            NonRetryableException.class,
            () -> ignoreSvc.process(secondaryDup).await().indefinitely());
        assertInstanceOf(NonRetryableException.class, secFailure);

        // UPSERT overwrites existing _id atomically
        PersistenceService<OrderSnapshot> upsertSvc = persistenceService(provider, "upsert", 64);
        OrderSnapshot updated = new OrderSnapshot(
            id1, "alice@example.com", new BigDecimal("75.25"), ts,
            Optional.of("upgraded"), "note-2", new Address("Lisbon", "PT"),
            List.of("vip"), Map.of("tier", "gold"));
        assertEquals(updated, upsertSvc.process(updated).await().indefinitely());
        Document afterUpsert = orders.find(Filters.eq("_id", id1.toString())).collect().first().await().indefinitely();
        assertEquals(new Decimal128(new BigDecimal("75.25")), afterUpsert.get("amount"));
        assertEquals("upgraded", afterUpsert.getString("memo"));
        assertEquals("Lisbon", afterUpsert.get("shippingAddress", Document.class).getString("city"));
    }

    @Test
    void executesStreamBatchesCompositeIdsAllIdMarkersAndPartialBatchPrefix() throws Exception {
        String prefix = "t2_" + UUID.randomUUID().toString().substring(0, 8) + "_";
        MongoPersistenceProvider provider = newProvider(prefix);

        // 1. All-ID marker record with empty fieldsDocument works under persistIgnore + batch ignore
        MarkerSnapshot m1 = new MarkerSnapshot(UUID.randomUUID());
        MarkerSnapshot m2 = new MarkerSnapshot(UUID.randomUUID());
        provider.persistBatchIgnore(List.of(m1, m2, m1)).await().indefinitely();
        long markerCount = reactiveClient.getDatabase(TEST_DB)
            .getCollection(prefix + "marker_snapshots")
            .countDocuments().await().indefinitely();
        assertEquals(2L, markerCount);

        // 2. Composite _id batch insert, ignore, and upsert through PersistenceService Multi stream
        CompositeLedger c1 = new CompositeLedger("tenant-a", UUID.randomUUID(), new BigDecimal("10.00"));
        CompositeLedger c2 = new CompositeLedger("tenant-a", UUID.randomUUID(), new BigDecimal("20.00"));
        PersistenceService<CompositeLedger> ignoreStreamSvc = persistenceService(provider, "ignore", 16);
        List<CompositeLedger> emitted = ignoreStreamSvc
            .process(Multi.createFrom().items(c1, c2, new CompositeLedger(c1.tenantId(), c1.entryId(), new BigDecimal("99.00"))))
            .collect().asList().await().indefinitely();
        assertEquals(3, emitted.size());

        ReactiveMongoCollection<Document> ledgerColl = reactiveClient.getDatabase(TEST_DB)
            .getCollection(prefix + "composite_ledger");
        assertEquals(2L, ledgerColl.countDocuments().await().indefinitely());
        Document c1Doc = ledgerColl.find(Filters.eq("_id", new Document("tenantId", "tenant-a")
            .append("entryId", c1.entryId().toString()))).collect().first().await().indefinitely();
        assertEquals(new Decimal128(new BigDecimal("10.00")), c1Doc.get("amount"));

        // 3. Direct persistBatch reports exact PartialBatchPersistenceException prefix on mid-batch _id duplicate
        CompositeLedger c3 = new CompositeLedger("tenant-b", UUID.randomUUID(), new BigDecimal("30.00"));
        PartialBatchPersistenceException partial = assertThrows(
            PartialBatchPersistenceException.class,
            () -> provider.persistBatch(List.of(c3, c1)).await().indefinitely());
        assertEquals(1, partial.committedEntities().size());
        assertEquals(c3, partial.committedEntities().getFirst());
        assertEquals(1, partial.failedIndex());
    }

    @SuppressWarnings("unchecked")
    private static MongoPersistenceProvider newProvider(String collectionPrefix) {
        Instance<ReactiveMongoClient> clientInstance = mock(Instance.class);
        when(clientInstance.isResolvable()).thenReturn(true);
        when(clientInstance.get()).thenReturn(reactiveClient);

        SnapshotDocumentAdapterRegistry registry = new SnapshotDocumentAdapterRegistry(
            List.of(ORDER_ADAPTER, MARKER_ADAPTER, COMPOSITE_ADAPTER));
        MongoPersistenceConfig cfg = new MongoPersistenceConfig() {
            @Override
            public Optional<String> database() {
                return Optional.of(TEST_DB);
            }

            @Override
            public Optional<String> collectionPrefix() {
                return Optional.of(collectionPrefix);
            }
        };
        return new MongoPersistenceProvider(clientInstance, registry, cfg);
    }

    @SuppressWarnings("unchecked")
    private static <T> PersistenceService<T> persistenceService(
        MongoPersistenceProvider provider,
        String duplicateKeyPolicy,
        int batchMaxSize
    ) throws Exception {
        PersistenceConfig cfg = new PersistenceConfig() {
            @Override public String duplicateKey() { return duplicateKeyPolicy; }
            @Override public Optional<String> providerClass() { return Optional.of(MongoPersistenceProvider.class.getName()); }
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
