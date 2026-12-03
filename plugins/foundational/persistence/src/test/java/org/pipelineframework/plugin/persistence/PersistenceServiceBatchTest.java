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
