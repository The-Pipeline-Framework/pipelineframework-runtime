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

package org.pipelineframework.plugin.persistence;

import java.lang.reflect.Field;
import java.sql.SQLException;
import java.sql.SQLTransientException;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.Function;
import java.util.stream.Stream;
import jakarta.enterprise.inject.Instance;
import jakarta.persistence.Entity;

import io.smallrye.mutiny.Multi;
import io.smallrye.mutiny.Uni;
import io.vertx.core.Vertx;
import org.hibernate.reactive.mutiny.Mutiny;
import org.junit.jupiter.api.Test;
import org.pipelineframework.parallelism.OrderingRequirement;
import org.pipelineframework.persistence.PersistenceProvider;
import org.pipelineframework.plugin.persistence.provider.StatelessReactivePersistenceProvider;
import org.pipelineframework.step.NonRetryableException;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class PersistenceServiceBatchTest {

    record CanonicalItem(String id) {
    }

    @Entity
    static class SnapshotEntity {
        final String id;

        SnapshotEntity(String id) {
            this.id = id;
        }
    }

    static class MappedPersistenceService extends PersistenceService<CanonicalItem> {
        @Override
        protected Object toPersistenceRepresentation(CanonicalItem item) {
            return new SnapshotEntity(item.id());
        }
    }

    @Test
    @SuppressWarnings("unchecked")
    void batchesMappedSnapshotsInSingleStatelessTransactionAndEmitsCanonicalItems() throws Exception {
        Vertx vertx = Vertx.vertx();
        try {
            Mutiny.SessionFactory sessionFactory = mock(Mutiny.SessionFactory.class);
            Mutiny.StatelessSession session = mock(Mutiny.StatelessSession.class);
            List<List<?>> insertedBatches = new CopyOnWriteArrayList<>();

            when(session.insertMultiple(any(List.class))).thenAnswer(inv -> {
                List<?> batch = inv.getArgument(0);
                insertedBatches.add(batch);
                return Uni.createFrom().voidItem();
            });
            when(sessionFactory.withStatelessTransaction(any(Function.class))).thenAnswer(inv -> {
                Function<Mutiny.StatelessSession, Uni<Object>> work = inv.getArgument(0);
                return work.apply(session);
            });

            StatelessReactivePersistenceProvider provider =
                newStatelessProvider(() -> Optional.of(sessionFactory));
            PersistenceConfig cfg = config("fail",
                Optional.of(PersistenceConstants.STATELESS_REACTIVE_PROVIDER_CLASS), true, 4, Optional.empty());
            PersistenceManager manager = managerWithProviders(List.of(provider), cfg);

            MappedPersistenceService service = new MappedPersistenceService();
            service.persistenceManager = manager;
            service.config = cfg;
            service.vertx = vertx;

            assertTrue(service.supportsStreamExecution());
            assertEquals(OrderingRequirement.RELAXED, service.orderingRequirement());

            List<CanonicalItem> input = List.of(
                new CanonicalItem("1"), new CanonicalItem("2"), new CanonicalItem("3"),
                new CanonicalItem("4"), new CanonicalItem("5"), new CanonicalItem("6"));

            List<CanonicalItem> output = service.process(Multi.createFrom().iterable(input))
                .collect().asList()
                .await().indefinitely();

            assertEquals(input, output);
            assertFalse(insertedBatches.isEmpty());
            List<String> persistedIds = new ArrayList<>();
            for (List<?> batch : insertedBatches) {
                assertTrue(batch.size() <= 4);
                for (Object elem : batch) {
                    SnapshotEntity entity = assertInstanceOf(SnapshotEntity.class, elem);
                    persistedIds.add(entity.id);
                }
            }
            assertEquals(List.of("1", "2", "3", "4", "5", "6"), persistedIds);
            // 6 items with maxBatchSize=4 requires at most 2 stateless transactions.
            verify(sessionFactory, times(insertedBatches.size())).withStatelessTransaction(any(Function.class));
        } finally {
            vertx.close().toCompletionStage().toCompletableFuture().join();
        }
    }

    @Test
    @SuppressWarnings("unchecked")
    void duplicateKeyUnderUpsertRetriesBatchWithUpsertMultiple() throws Exception {
        Vertx vertx = Vertx.vertx();
        try {
            Mutiny.SessionFactory sessionFactory = mock(Mutiny.SessionFactory.class);
            Mutiny.StatelessSession session = mock(Mutiny.StatelessSession.class);
            SQLException dup = new SQLException("duplicate key value violates unique constraint", "23505");

            when(session.insertMultiple(any(List.class))).thenReturn(Uni.createFrom().failure(dup));
            when(session.getIdentifier(any())).thenAnswer(inv -> ((SnapshotEntity) inv.getArgument(0)).id);
            when(session.upsertMultiple(any(List.class))).thenReturn(Uni.createFrom().voidItem());
            when(sessionFactory.withStatelessTransaction(any(Function.class))).thenAnswer(inv -> {
                Function<Mutiny.StatelessSession, Uni<Object>> work = inv.getArgument(0);
                return work.apply(session);
            });

            StatelessReactivePersistenceProvider provider =
                newStatelessProvider(() -> Optional.of(sessionFactory));
            PersistenceConfig cfg = config("upsert",
                Optional.of(PersistenceConstants.STATELESS_REACTIVE_PROVIDER_CLASS), true, 10, Optional.empty());

            MappedPersistenceService service = new MappedPersistenceService();
            service.persistenceManager = managerWithProviders(List.of(provider), cfg);
            service.config = cfg;
            service.vertx = vertx;

            List<CanonicalItem> items = List.of(new CanonicalItem("a"), new CanonicalItem("b"), new CanonicalItem("c"));
            List<CanonicalItem> out = service.process(Multi.createFrom().iterable(items))
                .collect().asList()
                .await().indefinitely();

            assertEquals(items, out);
            verify(session).insertMultiple(any(List.class));
            verify(session).upsertMultiple(any(List.class));
        } finally {
            vertx.close().toCompletionStage().toCompletableFuture().join();
        }
    }

    @Test
    @SuppressWarnings("unchecked")
    void duplicateKeyUnderIgnoreFallsBackPerItemSoValidRowsStillPersist() throws Exception {
        Vertx vertx = Vertx.vertx();
        try {
            Mutiny.SessionFactory sessionFactory = mock(Mutiny.SessionFactory.class);
            Mutiny.StatelessSession session = mock(Mutiny.StatelessSession.class);
            SQLException dup = new SQLException("duplicate key value violates unique constraint", "23505");
            List<String> individuallyInserted = new CopyOnWriteArrayList<>();

            when(session.insertMultiple(any(List.class))).thenReturn(Uni.createFrom().failure(dup));
            when(session.insert(any())).thenAnswer(inv -> {
                SnapshotEntity entity = inv.getArgument(0);
                if ("dup".equals(entity.id)) {
                    return Uni.createFrom().failure(dup);
                }
                individuallyInserted.add(entity.id);
                return Uni.createFrom().voidItem();
            });
            when(sessionFactory.withStatelessTransaction(any(Function.class))).thenAnswer(inv -> {
                Function<Mutiny.StatelessSession, Uni<Object>> work = inv.getArgument(0);
                return work.apply(session);
            });

            StatelessReactivePersistenceProvider provider =
                newStatelessProvider(() -> Optional.of(sessionFactory));
            PersistenceConfig cfg = config("ignore",
                Optional.of(PersistenceConstants.STATELESS_REACTIVE_PROVIDER_CLASS), true, 10, Optional.empty());

            MappedPersistenceService service = new MappedPersistenceService();
            service.persistenceManager = managerWithProviders(List.of(provider), cfg);
            service.config = cfg;
            service.vertx = vertx;

            List<CanonicalItem> items = List.of(new CanonicalItem("ok-1"), new CanonicalItem("dup"), new CanonicalItem("ok-2"));
            List<CanonicalItem> out = service.process(Multi.createFrom().iterable(items))
                .collect().asList()
                .await().indefinitely();

            assertEquals(items, out);
            assertEquals(List.of("ok-1", "ok-2"), individuallyInserted);
        } finally {
            vertx.close().toCompletionStage().toCompletableFuture().join();
        }
    }

    @Test
    @SuppressWarnings("unchecked")
    void transientDbFailurePropagatesWithoutPerItemFallback() throws Exception {
        Vertx vertx = Vertx.vertx();
        try {
            Mutiny.SessionFactory sessionFactory = mock(Mutiny.SessionFactory.class);
            Mutiny.StatelessSession session = mock(Mutiny.StatelessSession.class);
            SQLTransientException transientErr = new SQLTransientException("connection reset");

            when(session.insertMultiple(any(List.class))).thenReturn(Uni.createFrom().failure(transientErr));
            when(sessionFactory.withStatelessTransaction(any(Function.class))).thenAnswer(inv -> {
                Function<Mutiny.StatelessSession, Uni<Object>> work = inv.getArgument(0);
                return work.apply(session);
            });

            StatelessReactivePersistenceProvider provider =
                newStatelessProvider(() -> Optional.of(sessionFactory));
            PersistenceConfig cfg = config("ignore",
                Optional.of(PersistenceConstants.STATELESS_REACTIVE_PROVIDER_CLASS), true, 10, Optional.empty());

            MappedPersistenceService service = new MappedPersistenceService();
            service.persistenceManager = managerWithProviders(List.of(provider), cfg);
            service.config = cfg;
            service.vertx = vertx;

            Throwable thrown = assertThrows(Throwable.class, () ->
                service.process(Multi.createFrom().items(new CanonicalItem("1"), new CanonicalItem("2")))
                    .collect().asList()
                    .await().indefinitely());
            assertFalse(thrown instanceof NonRetryableException, "Transient error must remain retryable");
        } finally {
            vertx.close().toCompletionStage().toCompletableFuture().join();
        }
    }

    @Test
    void respectsBatchOptOutAndOrderingOverride() throws Exception {
        StatelessReactivePersistenceProvider provider = newStatelessProvider(Optional::empty);

        PersistenceConfig disabledCfg = config("fail",
            Optional.of(PersistenceConstants.STATELESS_REACTIVE_PROVIDER_CLASS), false, 64, Optional.of("STRICT_REQUIRED"));
        PersistenceManager disabledManager = managerWithProviders(List.of(provider), disabledCfg);
        PersistenceService<SnapshotEntity> disabledService = new PersistenceService<>();
        disabledService.persistenceManager = disabledManager;
        disabledService.config = disabledCfg;

        assertFalse(disabledService.supportsStreamExecution());
        assertEquals(OrderingRequirement.STRICT_REQUIRED, disabledService.orderingRequirement());

        PersistenceConfig sizeOneCfg = config("fail",
            Optional.of(PersistenceConstants.STATELESS_REACTIVE_PROVIDER_CLASS), true, 1, Optional.of("STRICT_ADVISED"));
        PersistenceManager sizeOneManager = managerWithProviders(List.of(provider), sizeOneCfg);
        PersistenceService<SnapshotEntity> sizeOneService = new PersistenceService<>();
        sizeOneService.persistenceManager = sizeOneManager;
        sizeOneService.config = sizeOneCfg;

        assertFalse(sizeOneService.supportsStreamExecution());
        assertEquals(OrderingRequirement.STRICT_ADVISED, sizeOneService.orderingRequirement());

        PersistenceConfig invalidOrdering = config("fail",
            Optional.of(PersistenceConstants.STATELESS_REACTIVE_PROVIDER_CLASS), true, 64, Optional.of("BOGUS"));
        PersistenceManager invalidManager = managerWithProviders(List.of(provider), invalidOrdering);
        assertThrows(IllegalStateException.class, invalidManager::orderingRequirement);
    }

    @Test
    void isolatesUnsafeReactiveProviderWhenVertxIsAvailableWhileKeepingStrictAdvisedOrdering() throws Exception {
        Vertx vertx = Vertx.vertx();
        try {
            org.pipelineframework.plugin.persistence.provider.ReactivePanachePersistenceProvider panacheProvider =
                new org.pipelineframework.plugin.persistence.provider.ReactivePanachePersistenceProvider();
            PersistenceConfig panacheCfg = config("fail",
                Optional.of(PersistenceConstants.REACTIVE_PROVIDER_CLASS), true, 64, Optional.empty());
            PersistenceManager manager = managerWithProviders(List.of(panacheProvider), panacheCfg);

            assertEquals(org.pipelineframework.parallelism.ThreadSafety.UNSAFE, manager.threadSafety());
            assertEquals(OrderingRequirement.STRICT_ADVISED, manager.orderingRequirement());

            PersistenceService<SnapshotEntity> isolatedService = new PersistenceService<>();
            isolatedService.persistenceManager = manager;
            isolatedService.config = panacheCfg;
            isolatedService.vertx = vertx;
            assertEquals(org.pipelineframework.parallelism.ThreadSafety.SAFE, isolatedService.threadSafety());
            assertEquals(OrderingRequirement.STRICT_ADVISED, isolatedService.orderingRequirement());
            assertFalse(isolatedService.supportsStreamExecution());

            PersistenceService<SnapshotEntity> unisolatedService = new PersistenceService<>();
            unisolatedService.persistenceManager = manager;
            unisolatedService.config = panacheCfg;
            unisolatedService.vertx = null;
            assertEquals(org.pipelineframework.parallelism.ThreadSafety.UNSAFE, unisolatedService.threadSafety());

            // Subclass / CDI proxy wrapping an annotated provider must still resolve @ParallelismHint.
            org.pipelineframework.plugin.persistence.provider.ReactivePanachePersistenceProvider proxiedSubclass =
                new org.pipelineframework.plugin.persistence.provider.ReactivePanachePersistenceProvider() {};
            PersistenceManager proxiedManager = managerWithProviders(
                List.of(proxiedSubclass),
                config("fail", Optional.empty(), true, 64, Optional.empty()));
            assertEquals(OrderingRequirement.STRICT_ADVISED, proxiedManager.orderingRequirement());
        } finally {
            vertx.close().toCompletionStage().toCompletableFuture().join();
        }
    }

    @Test
    @SuppressWarnings("unchecked")
    void batchFallbackUnderFailPolicyEmitsCommittedPrefixBeforeTerminalFailure() throws Exception {
        Vertx vertx = Vertx.vertx();
        try {
            Mutiny.SessionFactory sessionFactory = mock(Mutiny.SessionFactory.class);
            Mutiny.StatelessSession statelessSession = mock(Mutiny.StatelessSession.class);
            List<String> insertedIndividually = new ArrayList<>();

            when(statelessSession.insertMultiple(any(List.class)))
                .thenReturn(Uni.createFrom().failure(new RuntimeException("duplicate key value violates unique constraint")));
            when(statelessSession.insert(any())).thenAnswer(invocation -> {
                SnapshotEntity entity = invocation.getArgument(0);
                if ("dup".equals(entity.id)) {
                    return Uni.createFrom().failure(new RuntimeException("duplicate key value violates unique constraint"));
                }
                insertedIndividually.add(entity.id);
                return Uni.createFrom().voidItem();
            });
            when(sessionFactory.withStatelessTransaction(any(Function.class))).thenAnswer(invocation -> {
                Function<Mutiny.StatelessSession, Uni<Object>> work = invocation.getArgument(0);
                return work.apply(statelessSession);
            });

            StatelessReactivePersistenceProvider provider = newStatelessProvider(() -> Optional.of(sessionFactory));
            PersistenceConfig cfg = config("fail",
                Optional.of(PersistenceConstants.STATELESS_REACTIVE_PROVIDER_CLASS), true, 8, Optional.empty());
            MappedPersistenceService service = new MappedPersistenceService();
            service.persistenceManager = managerWithProviders(List.of(provider), cfg);
            service.config = cfg;
            service.vertx = vertx;

            io.smallrye.mutiny.helpers.test.AssertSubscriber<CanonicalItem> sub = service
                .process(Multi.createFrom().items(
                    new CanonicalItem("ok"),
                    new CanonicalItem("dup"),
                    new CanonicalItem("after")))
                .subscribe().withSubscriber(io.smallrye.mutiny.helpers.test.AssertSubscriber.create(10));

            sub.awaitFailure();
            assertEquals(List.of(new CanonicalItem("ok")), sub.getItems(),
                "Committed prefix item must reach downstream before fallback failure terminates stream");
            assertEquals(List.of("ok"), insertedIndividually);
            assertTrue(sub.getFailure() instanceof NonRetryableException);
        } finally {
            vertx.close().toCompletionStage().toCompletableFuture().join();
        }
    }

    @Test
    void heterogeneousBatchDoesNotReplayCommittedEntityAndReportsPartialProgress() throws Exception {
        record EntityA(String id) {}
        record EntityB(String id) {}

        List<String> persistedA = new ArrayList<>();
        PersistenceProvider<Object> providerA = new PersistenceProvider<>() {
            @Override
            public Class<Object> type() {
                return Object.class;
            }

            @Override
            public Uni<Object> persist(Object entity) {
                EntityA a = (EntityA) entity;
                persistedA.add(a.id());
                return Uni.createFrom().item(entity);
            }

            @Override
            public boolean supports(Object entity) {
                return entity instanceof EntityA;
            }

            @Override
            public boolean supportsBatch() {
                return true;
            }
        };
        PersistenceProvider<Object> providerB = new PersistenceProvider<>() {
            @Override
            public Class<Object> type() {
                return Object.class;
            }

            @Override
            public Uni<Object> persist(Object entity) {
                return Uni.createFrom().failure(new RuntimeException("duplicate key value violates unique constraint"));
            }

            @Override
            public boolean supports(Object entity) {
                return entity instanceof EntityB;
            }

            @Override
            public boolean supportsBatch() {
                return true;
            }
        };

        PersistenceConfig cfg = config("fail", Optional.empty(), true, 8, Optional.empty());
        PersistenceManager manager = managerWithProviders(List.of(providerA, providerB), cfg);

        // 1) Direct PersistenceManager.persistBatch reports partial progress when fallback fails mid-batch.
        PartialBatchPersistenceException partial = assertThrows(PartialBatchPersistenceException.class,
            () -> manager.persistBatch(List.of(new EntityA("a-direct"), new EntityB("b-direct"))).await().indefinitely());
        assertEquals(List.of(new EntityA("a-direct")), partial.committedEntities());
        assertEquals(1, partial.failedIndex());

        // 2) PersistenceService skips single-provider batch for heterogeneous items so EntityA commits once.
        persistedA.clear();
        PersistenceService<Object> service = new PersistenceService<>();
        service.persistenceManager = manager;
        service.config = cfg;

        io.smallrye.mutiny.helpers.test.AssertSubscriber<Object> sub = service
            .process(Multi.createFrom().items(new EntityA("a1"), new EntityB("b1")))
            .subscribe().withSubscriber(io.smallrye.mutiny.helpers.test.AssertSubscriber.create(10));

        sub.awaitFailure();
        assertEquals(List.of("a1"), persistedA, "EntityA must be persisted exactly once without duplicate replay");
        assertEquals(List.of(new EntityA("a1")), sub.getItems(),
            "Committed EntityA must be emitted downstream before EntityB failure");
        assertTrue(sub.getFailure() instanceof NonRetryableException);
    }

    @Test
    void sequentialFallbackAllocatesProgressPerSubscription() throws Exception {
        record EntityA(String id) {}
        record EntityB(String id) {}

        PersistenceProvider<Object> providerA = new PersistenceProvider<>() {
            @Override
            public Class<Object> type() {
                return Object.class;
            }

            @Override
            public Uni<Object> persist(Object entity) {
                return Uni.createFrom().item(entity);
            }

            @Override
            public Uni<Object> persistOrUpdate(Object entity) {
                return Uni.createFrom().item(entity);
            }

            @Override
            public boolean supports(Object entity) {
                return entity instanceof EntityA;
            }

            @Override
            public boolean supportsBatch() {
                return true;
            }
        };
        PersistenceProvider<Object> providerB = new PersistenceProvider<>() {
            @Override
            public Class<Object> type() {
                return Object.class;
            }

            @Override
            public Uni<Object> persist(Object entity) {
                return Uni.createFrom().item(entity);
            }

            @Override
            public Uni<Object> persistOrUpdate(Object entity) {
                return Uni.createFrom().item(entity);
            }

            @Override
            public boolean supports(Object entity) {
                return entity instanceof EntityB;
            }

            @Override
            public boolean supportsBatch() {
                return true;
            }
        };

        PersistenceConfig cfg = config("fail", Optional.empty(), true, 8, Optional.empty());
        PersistenceManager manager = managerWithProviders(List.of(providerA, providerB), cfg);

        EntityA a = new EntityA("a");
        EntityB b = new EntityB("b");
        Uni<List<Object>> reusable = manager.persistOrUpdateBatch(List.of(a, b));

        assertEquals(List.of(a, b), reusable.await().indefinitely());
        assertEquals(List.of(a, b), reusable.await().indefinitely(),
            "Re-subscribing to sequential fallback Uni must not accumulate previous subscription entries");
    }

    @Test
    void configuredProviderUnsupportedSecondEntityReportsPartialProgress() throws Exception {
        record SupportedEntity(String id) {}
        record UnsupportedEntity(String id) {}

        class SelectiveBatchProvider implements PersistenceProvider<Object> {
            @Override
            public Class<Object> type() {
                return Object.class;
            }

            @Override
            public Uni<Object> persist(Object entity) {
                return Uni.createFrom().item(entity);
            }

            @Override
            public boolean supports(Object entity) {
                return entity instanceof SupportedEntity;
            }

            @Override
            public boolean supportsBatch() {
                return true;
            }
        }

        SelectiveBatchProvider provider = new SelectiveBatchProvider();
        PersistenceConfig cfg = config("fail", Optional.of(SelectiveBatchProvider.class.getName()), true, 8, Optional.empty());
        PersistenceManager manager = managerWithProviders(List.of(provider), cfg);

        SupportedEntity first = new SupportedEntity("ok");
        UnsupportedEntity second = new UnsupportedEntity("bad");

        PartialBatchPersistenceException partial = assertThrows(PartialBatchPersistenceException.class,
            () -> manager.persistBatch(List.of(first, second)).await().indefinitely());
        assertEquals(List.of(first), partial.committedEntities());
        assertEquals(1, partial.failedIndex());
        assertInstanceOf(IllegalStateException.class, partial.getCause());

        // First-item unsupported failure reports original IllegalStateException directly without a prefix.
        assertThrows(IllegalStateException.class,
            () -> manager.persistBatch(List.of(second)).await().indefinitely());
    }

    @Test
    void batchSelectionRespectsProviderPriorityOrder() throws Exception {
        record EntityA(String id) {}
        record EntityB(String id) {}

        List<String> provider1Writes = new CopyOnWriteArrayList<>();
        List<String> provider2Writes = new CopyOnWriteArrayList<>();
        List<List<?>> provider2Batches = new CopyOnWriteArrayList<>();

        PersistenceProvider<Object> p1 = new PersistenceProvider<>() {
            @Override
            public Class<Object> type() {
                return Object.class;
            }

            @Override
            public Uni<Object> persist(Object entity) {
                provider1Writes.add(((EntityB) entity).id());
                return Uni.createFrom().item(entity);
            }

            @Override
            public boolean supports(Object entity) {
                return entity instanceof EntityB;
            }

            @Override
            public boolean supportsBatch() {
                return true;
            }
        };
        PersistenceProvider<Object> p2 = new PersistenceProvider<>() {
            @Override
            public Class<Object> type() {
                return Object.class;
            }

            @Override
            public Uni<Object> persist(Object entity) {
                provider2Writes.add(entity.toString());
                return Uni.createFrom().item(entity);
            }

            @Override
            public Uni<List<Object>> persistBatch(List<Object> entities) {
                provider2Batches.add(entities);
                return Uni.createFrom().item(entities);
            }

            @Override
            public boolean supports(Object entity) {
                return entity instanceof EntityA || entity instanceof EntityB;
            }

            @Override
            public boolean supportsBatch() {
                return true;
            }
        };

        PersistenceConfig cfg = config("fail", Optional.empty(), true, 8, Optional.empty());
        PersistenceManager manager = managerWithProviders(List.of(p1, p2), cfg);

        EntityA a = new EntityA("a");
        EntityB b = new EntityB("b");
        assertFalse(manager.supportsBatchForAll(List.of(a, b)),
            "Batching must be disabled when entities resolve to different providers in priority order");

        List<Object> persisted = manager.persistBatch(List.<Object>of(a, b)).await().indefinitely();
        assertEquals(List.<Object>of(a, b), persisted);
        assertTrue(provider2Batches.isEmpty(), "P2 must not swallow EntityB via batch when higher-priority P1 owns EntityB");
        assertEquals(List.of("b"), provider1Writes);
        assertEquals(List.of(a.toString()), provider2Writes);
    }

    @Test
    @SuppressWarnings("unchecked")
    void singletonChunkAndUncommittedBatchHonourConfiguredStepRetry() throws Exception {
        Vertx vertx = Vertx.vertx();
        try {
            Mutiny.SessionFactory sessionFactory = mock(Mutiny.SessionFactory.class);
            Mutiny.StatelessSession session = mock(Mutiny.StatelessSession.class);
            java.util.concurrent.atomic.AtomicInteger singleAttempts = new java.util.concurrent.atomic.AtomicInteger();
            java.util.concurrent.atomic.AtomicInteger batchAttempts = new java.util.concurrent.atomic.AtomicInteger();

            when(session.insert(any())).thenAnswer(inv -> {
                if (singleAttempts.incrementAndGet() == 1) {
                    return Uni.createFrom().failure(new SQLTransientException("connection reset"));
                }
                return Uni.createFrom().voidItem();
            });
            when(session.insertMultiple(any(List.class))).thenAnswer(inv -> {
                if (batchAttempts.incrementAndGet() == 1) {
                    return Uni.createFrom().failure(new SQLTransientException("connection reset"));
                }
                return Uni.createFrom().voidItem();
            });
            when(sessionFactory.withStatelessTransaction(any(Function.class))).thenAnswer(inv -> {
                Function<Mutiny.StatelessSession, Uni<Object>> work = inv.getArgument(0);
                return work.apply(session);
            });

            StatelessReactivePersistenceProvider provider = newStatelessProvider(() -> Optional.of(sessionFactory));
            PersistenceConfig cfg = config("fail",
                Optional.of(PersistenceConstants.STATELESS_REACTIVE_PROVIDER_CLASS), true, 8, Optional.empty());
            MappedPersistenceService service = new MappedPersistenceService();
            service.persistenceManager = managerWithProviders(List.of(provider), cfg);
            service.config = cfg;
            service.vertx = vertx;

            org.pipelineframework.config.StepConfig retryCfg = new org.pipelineframework.config.StepConfig()
                .retryLimit(2)
                .retryWait(java.time.Duration.ofMillis(1));
            org.pipelineframework.step.Configurable stepPolicy = new org.pipelineframework.step.Configurable() {
                @Override
                public org.pipelineframework.config.StepConfig effectiveConfig() {
                    return retryCfg;
                }

                @Override
                public void initialiseWithConfig(org.pipelineframework.config.StepConfig config) {
                }
            };

            List<CanonicalItem> singleOut = org.pipelineframework.step.StreamStepConfigHolder.call(
                stepPolicy,
                () -> service.process(Multi.createFrom().items(new CanonicalItem("solo"))))
                .collect().asList().await().indefinitely();
            assertEquals(List.of(new CanonicalItem("solo")), singleOut);
            assertEquals(2, singleAttempts.get(), "Singleton chunk must retry transient failure under configured step policy");

            List<CanonicalItem> batchOut = org.pipelineframework.step.StreamStepConfigHolder.call(
                stepPolicy,
                () -> service.process(Multi.createFrom().items(
                    new CanonicalItem("b1"), new CanonicalItem("b2"), new CanonicalItem("b3"))))
                .collect().asList().await().indefinitely();
            assertEquals(
                List.of(new CanonicalItem("b1"), new CanonicalItem("b2"), new CanonicalItem("b3")),
                batchOut);
            assertEquals(2, batchAttempts.get(), "Uncommitted batch write must retry transient failure under configured step policy");
        } finally {
            vertx.close().toCompletionStage().toCompletableFuture().join();
        }
    }

    @Test
    void unsafeBatchCapableProviderGetsFreshDuplicatedContextForBatchAndUpsert() throws Exception {
        Vertx vertx = Vertx.vertx();
        try {
            List<io.vertx.core.Context> observedBatchContexts = new CopyOnWriteArrayList<>();
            List<io.vertx.core.Context> observedUpsertContexts = new CopyOnWriteArrayList<>();

            PersistenceProvider<SnapshotEntity> unsafeBatchProvider = new PersistenceProvider<>() {
                @Override
                public Class<SnapshotEntity> type() {
                    return SnapshotEntity.class;
                }

                @Override
                public Uni<SnapshotEntity> persist(SnapshotEntity entity) {
                    return Uni.createFrom().item(entity);
                }

                @Override
                public boolean supports(Object entity) {
                    return entity instanceof SnapshotEntity;
                }

                @Override
                public boolean supportsBatch() {
                    return true;
                }

                @Override
                public org.pipelineframework.parallelism.ThreadSafety threadSafety() {
                    return org.pipelineframework.parallelism.ThreadSafety.UNSAFE;
                }

                @Override
                public Uni<List<SnapshotEntity>> persistBatch(List<SnapshotEntity> entities) {
                    observedBatchContexts.add(Vertx.currentContext());
                    return Uni.createFrom().failure(new SQLException("duplicate key value violates unique constraint", "23505"));
                }

                @Override
                public Uni<List<SnapshotEntity>> persistOrUpdateBatch(List<SnapshotEntity> entities) {
                    observedUpsertContexts.add(Vertx.currentContext());
                    return Uni.createFrom().item(entities);
                }
            };

            PersistenceConfig cfg = config("upsert", Optional.empty(), true, 8, Optional.empty());
            PersistenceService<SnapshotEntity> service = new PersistenceService<>();
            service.persistenceManager = managerWithProviders(List.of(unsafeBatchProvider), cfg);
            service.config = cfg;
            service.vertx = vertx;

            io.vertx.core.Context callerDuplicated = io.smallrye.common.vertx.VertxContext.createNewDuplicatedContext(
                vertx.getOrCreateContext());
            io.quarkus.vertx.core.runtime.context.VertxContextSafetyToggle.setContextSafe(callerDuplicated, true);

            java.util.concurrent.CompletableFuture<List<SnapshotEntity>> done = new java.util.concurrent.CompletableFuture<>();
            callerDuplicated.runOnContext(ignored -> {
                io.smallrye.common.vertx.ContextLocals.put(
                    callerDuplicated, PersistenceConstants.SESSION_ON_DEMAND_KEY, Boolean.TRUE);
                service.process(Multi.createFrom().items(new SnapshotEntity("1"), new SnapshotEntity("2")))
                    .collect().asList()
                    .subscribe().with(done::complete, done::completeExceptionally);
            });

            List<SnapshotEntity> out = done.get(10, java.util.concurrent.TimeUnit.SECONDS);
            assertEquals(2, out.size());
            assertEquals(1, observedBatchContexts.size());
            assertEquals(1, observedUpsertContexts.size());
            assertTrue(observedBatchContexts.getFirst() != callerDuplicated,
                "UNSAFE batch provider must receive a fresh duplicated Vert.x context for persistBatch");
            assertTrue(observedUpsertContexts.getFirst() != callerDuplicated,
                "UNSAFE batch provider must receive a fresh duplicated Vert.x context for persistOrUpdateBatch");
            assertTrue(observedBatchContexts.getFirst() != observedUpsertContexts.getFirst(),
                "Batch upsert must also isolate onto a fresh duplicated context");
        } finally {
            vertx.close().toCompletionStage().toCompletableFuture().join();
        }
    }

    @Test
    @SuppressWarnings("unchecked")
    void synchronousThrowFromProcessOverrideDuringFallbackPreservesCommittedPrefix() throws Exception {
        Vertx vertx = Vertx.vertx();
        try {
            Mutiny.SessionFactory sessionFactory = mock(Mutiny.SessionFactory.class);
            Mutiny.StatelessSession session = mock(Mutiny.StatelessSession.class);

            when(session.insertMultiple(any(List.class)))
                .thenReturn(Uni.createFrom().failure(new RuntimeException("duplicate key value violates unique constraint")));
            when(sessionFactory.withStatelessTransaction(any(Function.class))).thenAnswer(inv -> {
                Function<Mutiny.StatelessSession, Uni<Object>> work = inv.getArgument(0);
                return work.apply(session);
            });

            StatelessReactivePersistenceProvider provider = newStatelessProvider(() -> Optional.of(sessionFactory));
            PersistenceConfig cfg = config("fail",
                Optional.of(PersistenceConstants.STATELESS_REACTIVE_PROVIDER_CLASS), true, 8, Optional.empty());

            PersistenceService<CanonicalItem> throwingOverrideService = new MappedPersistenceService() {
                @Override
                public Uni<CanonicalItem> process(CanonicalItem item) {
                    if ("boom".equals(item.id())) {
                        throw new IllegalStateException("sync throw on second item");
                    }
                    return Uni.createFrom().item(item);
                }
            };
            throwingOverrideService.persistenceManager = managerWithProviders(List.of(provider), cfg);
            throwingOverrideService.config = cfg;
            throwingOverrideService.vertx = vertx;

            io.smallrye.mutiny.helpers.test.AssertSubscriber<CanonicalItem> sub = throwingOverrideService
                .process(Multi.createFrom().items(new CanonicalItem("ok"), new CanonicalItem("boom")))
                .subscribe().withSubscriber(io.smallrye.mutiny.helpers.test.AssertSubscriber.create(10));

            sub.awaitFailure();
            assertEquals(List.of(new CanonicalItem("ok")), sub.getItems(),
                "Committed first item must reach downstream when second item's process(T) throws synchronously");
            assertInstanceOf(IllegalStateException.class, sub.getFailure());
        } finally {
            vertx.close().toCompletionStage().toCompletableFuture().join();
        }
    }

    @SuppressWarnings("unchecked")
    private static PersistenceManager managerWithProviders(
        List<PersistenceProvider<?>> providers,
        PersistenceConfig config
    ) throws Exception {
        Instance<PersistenceProvider<?>> instance = mock(Instance.class);
        when(instance.stream()).thenAnswer(ignored -> Stream.of(providers.toArray(PersistenceProvider[]::new)));
        PersistenceManager manager = new PersistenceManager();
        setField(manager, "providerInstance", instance);
        setField(manager, "persistenceConfig", config);
        var init = PersistenceManager.class.getDeclaredMethod("init");
        init.setAccessible(true);
        init.invoke(manager);
        return manager;
    }

    private static PersistenceConfig config(
        String duplicateKey,
        Optional<String> providerClass,
        boolean batchEnabled,
        int batchMaxSize,
        Optional<String> ordering
    ) {
        return new PersistenceConfig() {
            @Override
            public String duplicateKey() {
                return duplicateKey;
            }

            @Override
            public Optional<String> providerClass() {
                return providerClass;
            }

            @Override
            public int vertxContextTimeoutSeconds() {
                return 10;
            }

            @Override
            public boolean batchEnabled() {
                return batchEnabled;
            }

            @Override
            public int batchMaxSize() {
                return batchMaxSize;
            }

            @Override
            public Optional<String> ordering() {
                return ordering;
            }
        };
    }

    private static StatelessReactivePersistenceProvider newStatelessProvider(
        java.util.function.Supplier<Optional<Mutiny.SessionFactory>> supplier
    ) throws Exception {
        var ctor = StatelessReactivePersistenceProvider.class.getDeclaredConstructor(java.util.function.Supplier.class);
        ctor.setAccessible(true);
        return ctor.newInstance(supplier);
    }

    private static void setField(Object target, String fieldName, Object value) throws Exception {
        Field field = target.getClass().getDeclaredField(fieldName);
        field.setAccessible(true);
        field.set(target, value);
    }
}
