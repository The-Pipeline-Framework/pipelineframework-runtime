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
import java.sql.SQLException;
import java.util.List;
import java.util.Optional;
import java.util.function.Function;
import java.util.stream.Stream;
import jakarta.enterprise.inject.Instance;
import jakarta.persistence.Entity;
import jakarta.persistence.PersistenceException;

import io.smallrye.common.vertx.VertxContext;
import io.smallrye.mutiny.Uni;
import io.smallrye.mutiny.helpers.test.UniAssertSubscriber;
import io.vertx.core.Context;
import io.vertx.core.Vertx;
import org.hibernate.reactive.mutiny.Mutiny;
import org.junit.jupiter.api.Test;
import org.pipelineframework.parallelism.ThreadSafety;
import org.pipelineframework.persistence.PersistenceProvider;
import org.pipelineframework.plugin.persistence.PersistenceConfig;
import org.pipelineframework.plugin.persistence.PersistenceConstants;
import org.pipelineframework.plugin.persistence.PersistenceManager;
import org.pipelineframework.plugin.persistence.PersistenceService;
import org.pipelineframework.step.NonRetryableException;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * Verifies ADR-0095 / VO-06: opt-in stateless reactive persistence provider using Hibernate Reactive
 * {@link Mutiny.StatelessSession} alongside the retained managed {@link ReactivePanachePersistenceProvider}.
 */
class StatelessReactivePersistenceProviderTest {

    @Entity
    static class StreamRecordEntity {
        final String id;

        StreamRecordEntity(String id) {
            this.id = id;
        }
    }

    static class NonEntityPojo {
    }

    @Test
    @SuppressWarnings("unchecked")
    void persistUsesStatelessSessionInsertAndReturnsOriginalEntity() {
        Mutiny.SessionFactory sessionFactory = mock(Mutiny.SessionFactory.class);
        Mutiny.StatelessSession statelessSession = mock(Mutiny.StatelessSession.class);
        StreamRecordEntity entity = new StreamRecordEntity("rec-1");

        when(statelessSession.insert(entity)).thenReturn(Uni.createFrom().voidItem());
        when(sessionFactory.withStatelessTransaction(any(Function.class))).thenAnswer(invocation -> {
            Function<Mutiny.StatelessSession, Uni<Object>> work = invocation.getArgument(0);
            return work.apply(statelessSession);
        });

        StatelessReactivePersistenceProvider provider =
            new StatelessReactivePersistenceProvider(() -> Optional.of(sessionFactory));

        Object result = provider.persist(entity)
            .subscribe().withSubscriber(UniAssertSubscriber.create())
            .awaitItem()
            .getItem();

        assertSame(entity, result);
        assertEquals(ThreadSafety.SAFE, provider.threadSafety());
        verify(statelessSession).insert(entity);
        verify(statelessSession, never()).upsert(any());
    }

    @Test
    @SuppressWarnings("unchecked")
    void persistOrUpdateUsesStatelessSessionUpsertForAssignedIdentifier() {
        Mutiny.SessionFactory sessionFactory = mock(Mutiny.SessionFactory.class);
        Mutiny.StatelessSession statelessSession = mock(Mutiny.StatelessSession.class);
        StreamRecordEntity entity = new StreamRecordEntity("rec-2");

        when(statelessSession.getIdentifier(entity)).thenReturn("rec-2");
        when(statelessSession.upsert(entity)).thenReturn(Uni.createFrom().voidItem());
        when(sessionFactory.withStatelessTransaction(any(Function.class))).thenAnswer(invocation -> {
            Function<Mutiny.StatelessSession, Uni<Object>> work = invocation.getArgument(0);
            return work.apply(statelessSession);
        });

        StatelessReactivePersistenceProvider provider =
            new StatelessReactivePersistenceProvider(() -> Optional.of(sessionFactory));

        Object result = provider.persistOrUpdate(entity)
            .subscribe().withSubscriber(UniAssertSubscriber.create())
            .awaitItem()
            .getItem();

        assertSame(entity, result);
        verify(statelessSession).upsert(entity);
        verify(statelessSession, never()).insert(any());
    }

    @Test
    @SuppressWarnings("unchecked")
    void persistOrUpdateInsertsNewEntityWhenIdentifierIsNull() {
        Mutiny.SessionFactory sessionFactory = mock(Mutiny.SessionFactory.class);
        Mutiny.StatelessSession statelessSession = mock(Mutiny.StatelessSession.class);
        StreamRecordEntity entity = new StreamRecordEntity(null);

        when(statelessSession.getIdentifier(entity)).thenReturn(null);
        when(statelessSession.insert(entity)).thenReturn(Uni.createFrom().voidItem());
        when(sessionFactory.withStatelessTransaction(any(Function.class))).thenAnswer(invocation -> {
            Function<Mutiny.StatelessSession, Uni<Object>> work = invocation.getArgument(0);
            return work.apply(statelessSession);
        });

        StatelessReactivePersistenceProvider provider =
            new StatelessReactivePersistenceProvider(() -> Optional.of(sessionFactory));

        Object result = provider.persistOrUpdate(entity)
            .subscribe().withSubscriber(UniAssertSubscriber.create())
            .awaitItem()
            .getItem();

        assertSame(entity, result);
        verify(statelessSession).insert(entity);
        verify(statelessSession, never()).upsert(any());
    }

    @Test
    @SuppressWarnings("unchecked")
    void persistWrapsTransactionRollbackFailureInPersistenceException() {
        Mutiny.SessionFactory sessionFactory = mock(Mutiny.SessionFactory.class);
        Mutiny.StatelessSession statelessSession = mock(Mutiny.StatelessSession.class);
        StreamRecordEntity entity = new StreamRecordEntity("rec-dup");
        SQLException duplicateKey = new SQLException("duplicate key value violates unique constraint", "23505");

        when(statelessSession.insert(entity)).thenReturn(Uni.createFrom().failure(duplicateKey));
        when(sessionFactory.withStatelessTransaction(any(Function.class))).thenAnswer(invocation -> {
            Function<Mutiny.StatelessSession, Uni<Object>> work = invocation.getArgument(0);
            return work.apply(statelessSession);
        });

        StatelessReactivePersistenceProvider provider =
            new StatelessReactivePersistenceProvider(() -> Optional.of(sessionFactory));

        Throwable failure = provider.persist(entity)
            .subscribe().withSubscriber(UniAssertSubscriber.create())
            .awaitFailure()
            .getFailure();

        assertInstanceOf(PersistenceException.class, failure);
        assertSame(duplicateKey, failure.getCause());
    }

    @Test
    void supportsChecksEntityAnnotationAndNullSafety() {
        StatelessReactivePersistenceProvider provider =
            new StatelessReactivePersistenceProvider(Optional::empty);

        assertTrue(provider.supports(new StreamRecordEntity("rec-3")));
        assertFalse(provider.supports(new NonEntityPojo()));
        assertFalse(provider.supports(null));

        Throwable failure = provider.persist(null)
            .subscribe().withSubscriber(UniAssertSubscriber.create())
            .awaitFailure()
            .getFailure();
        assertInstanceOf(IllegalArgumentException.class, failure);
    }

    @Test
    @SuppressWarnings("unchecked")
    void persistenceServiceAndManagerRespectOptInStatelessToggleAndDuplicateKeyUpsert() throws Exception {
        Vertx vertx = Vertx.vertx();
        try {
            Mutiny.SessionFactory sessionFactory = mock(Mutiny.SessionFactory.class);
            Mutiny.StatelessSession statelessSession = mock(Mutiny.StatelessSession.class);
            StreamRecordEntity entity = new StreamRecordEntity("rec-upsert");
            SQLException duplicate = new SQLException("duplicate key", "23505");

            when(statelessSession.getIdentifier(entity)).thenReturn("rec-upsert");
            when(statelessSession.insert(entity)).thenReturn(Uni.createFrom().failure(duplicate));
            when(statelessSession.upsert(entity)).thenReturn(Uni.createFrom().voidItem());
            when(sessionFactory.withStatelessTransaction(any(Function.class))).thenAnswer(invocation -> {
                Function<Mutiny.StatelessSession, Uni<Object>> work = invocation.getArgument(0);
                return work.apply(statelessSession);
            });

            StatelessReactivePersistenceProvider statelessProvider =
                new StatelessReactivePersistenceProvider(() -> Optional.of(sessionFactory));
            ReactivePanachePersistenceProvider managedProvider = new ReactivePanachePersistenceProvider();

            // 1) Default (unconfigured) selects StatelessReactivePersistenceProvider even if Panache is discovered first.
            PersistenceConfig defaultUpsertConfig = config("upsert", Optional.empty());
            PersistenceManager defaultManager = managerWithProviders(
                List.of(managedProvider, statelessProvider),
                defaultUpsertConfig);
            assertEquals(ThreadSafety.SAFE, defaultManager.threadSafety());
            assertTrue(defaultManager.supportsBatch());

            PersistenceService<StreamRecordEntity> service = new PersistenceService<>();
            setField(service, "persistenceManager", defaultManager);
            setField(service, "config", defaultUpsertConfig);
            setField(service, "vertx", vertx);

            StreamRecordEntity persisted = service.process(entity)
                .subscribe().withSubscriber(UniAssertSubscriber.create())
                .awaitItem()
                .getItem();

            assertSame(entity, persisted);
            verify(statelessSession).insert(entity);
            verify(statelessSession).upsert(entity);

            // 2) Explicit opt-in selects ReactivePanachePersistenceProvider (UNSAFE, non-batching).
            PersistenceConfig panacheConfig = config(
                "fail",
                Optional.of(PersistenceConstants.REACTIVE_PROVIDER_CLASS));
            PersistenceManager panacheManager = managerWithProviders(
                List.of(statelessProvider, managedProvider),
                panacheConfig);
            assertEquals(ThreadSafety.UNSAFE, panacheManager.threadSafety());
            assertFalse(panacheManager.supportsBatch());

            // 3) Duplicate-key FAIL policy wraps non-transient constraint conflict as NonRetryableException.
            PersistenceConfig statelessFailConfig = config(
                "fail",
                Optional.of(PersistenceConstants.STATELESS_REACTIVE_PROVIDER_SIMPLE));
            PersistenceService<StreamRecordEntity> failService = new PersistenceService<>();
            setField(failService, "persistenceManager",
                managerWithProviders(List.of(managedProvider, statelessProvider), statelessFailConfig));
            setField(failService, "config", statelessFailConfig);
            setField(failService, "vertx", vertx);

            Throwable failed = failService.process(entity)
                .subscribe().withSubscriber(UniAssertSubscriber.create())
                .awaitFailure()
                .getFailure();
            assertInstanceOf(NonRetryableException.class, failed);
        } finally {
            vertx.close().toCompletionStage().toCompletableFuture().join();
        }
    }

    @Test
    void defaultSelectionExcludesManagedPanacheProviderUnlessExplicitlyConfigured() throws Exception {
        Vertx vertx = Vertx.vertx();
        try {
            ReactivePanachePersistenceProvider managedProvider = new ReactivePanachePersistenceProvider();
            StreamRecordEntity entity = new StreamRecordEntity("rec-only");

            PersistenceManager defaultManager = managerWithProviders(
                List.of(managedProvider),
                config("fail", Optional.empty()));
            assertFalse(defaultManager.supportsBatch());

            Context duplicated = VertxContext.createNewDuplicatedContext(vertx.getOrCreateContext());
            StreamRecordEntity passthrough = Uni.createFrom().<StreamRecordEntity>emitter(emitter ->
                    duplicated.runOnContext(ignored -> defaultManager.persist(entity)
                        .subscribe().with(emitter::complete, emitter::fail)))
                .await().indefinitely();

            assertSame(entity, passthrough);

            PersistenceManager explicitManager = managerWithProviders(
                List.of(managedProvider),
                config("fail", Optional.of(PersistenceConstants.REACTIVE_PROVIDER_SIMPLE)));
            assertEquals(ThreadSafety.UNSAFE, explicitManager.threadSafety());
            assertEquals(
                org.pipelineframework.parallelism.OrderingRequirement.STRICT_ADVISED,
                explicitManager.orderingRequirement());
        } finally {
            vertx.close().toCompletionStage().toCompletableFuture().join();
        }
    }

    @Test
    void supportsThreadContextRequiresDuplicatedVertxContext() {
        Vertx vertx = Vertx.vertx();
        try {
            StatelessReactivePersistenceProvider provider =
                new StatelessReactivePersistenceProvider(Optional::empty);
            assertFalse(provider.supportsThreadContext());

            Context duplicated = VertxContext.createNewDuplicatedContext(vertx.getOrCreateContext());
            Boolean supported = Uni.createFrom().<Boolean>emitter(emitter ->
                    duplicated.runOnContext(ignored -> emitter.complete(provider.supportsThreadContext())))
                .await().indefinitely();
            assertTrue(supported);
        } finally {
            vertx.close().toCompletionStage().toCompletableFuture().join();
        }
    }

    @Test
    @SuppressWarnings("unchecked")
    void statelessProviderSupportsBatchInsertAndUpsertAndDeclaresRelaxedOrdering() throws Exception {
        Mutiny.SessionFactory sessionFactory = mock(Mutiny.SessionFactory.class);
        Mutiny.StatelessSession statelessSession = mock(Mutiny.StatelessSession.class);
        StreamRecordEntity first = new StreamRecordEntity(null);
        StreamRecordEntity second = new StreamRecordEntity("rec-2");
        List<Object> batch = List.of(first, second);

        when(statelessSession.insertMultiple(any(List.class))).thenReturn(Uni.createFrom().voidItem());
        when(statelessSession.upsertMultiple(any(List.class))).thenReturn(Uni.createFrom().voidItem());
        when(statelessSession.getIdentifier(first)).thenReturn(null);
        when(statelessSession.getIdentifier(second)).thenReturn("rec-2");
        when(sessionFactory.withStatelessTransaction(any(Function.class))).thenAnswer(invocation -> {
            Function<Mutiny.StatelessSession, Uni<Object>> work = invocation.getArgument(0);
            return work.apply(statelessSession);
        });

        StatelessReactivePersistenceProvider provider =
            new StatelessReactivePersistenceProvider(() -> Optional.of(sessionFactory));

        assertTrue(provider.supportsBatch());
        assertEquals(
            org.pipelineframework.parallelism.OrderingRequirement.RELAXED,
            managerWithProviders(
                List.of(provider),
                config("fail", Optional.of(PersistenceConstants.STATELESS_REACTIVE_PROVIDER_CLASS)))
                .orderingRequirement());

        List<Object> inserted = provider.persistBatch(batch)
            .subscribe().withSubscriber(UniAssertSubscriber.create())
            .awaitItem()
            .getItem();
        assertEquals(batch, inserted);
        verify(statelessSession).insertMultiple(batch);

        List<Object> upserted = provider.persistOrUpdateBatch(batch)
            .subscribe().withSubscriber(UniAssertSubscriber.create())
            .awaitItem()
            .getItem();
        assertEquals(batch, upserted);
        verify(statelessSession).insertMultiple(List.of(first));
        verify(statelessSession).upsertMultiple(List.of(second));
    }

    static abstract class BaseLifecycleEntity {
        String id;
        final List<String> events = new java.util.ArrayList<>();

        @jakarta.persistence.PrePersist
        protected void basePrePersist() {
            events.add("base:prePersist");
            if (id == null) {
                id = "base-id";
            }
        }

        @jakarta.persistence.PrePersist
        protected void overriddenHook() {
            events.add("base:overridden");
        }

        @jakarta.persistence.PreUpdate
        protected void basePreUpdate() {
            events.add("base:preUpdate");
        }
    }

    @Entity
    static class ChildLifecycleEntity extends BaseLifecycleEntity {
        boolean failValidation;

        @jakarta.persistence.PrePersist
        protected void childPrePersist() {
            if (failValidation) {
                throw new IllegalStateException("validation failed");
            }
            events.add("child:prePersist");
            id = "stable-id";
        }

        @Override
        @jakarta.persistence.PrePersist
        protected void overriddenHook() {
            events.add("child:overridden");
        }

        @jakarta.persistence.PreUpdate
        protected void childPreUpdate() {
            events.add("child:preUpdate");
        }
    }

    @Test
    @SuppressWarnings("unchecked")
    void invokesJpaPrePersistAndPreUpdateCallbacksInHierarchyOrderForUnaryAndBatchWrites() {
        Mutiny.SessionFactory sessionFactory = mock(Mutiny.SessionFactory.class);
        Mutiny.StatelessSession statelessSession = mock(Mutiny.StatelessSession.class);

        when(statelessSession.insert(any())).thenReturn(Uni.createFrom().voidItem());
        when(statelessSession.upsert(any())).thenReturn(Uni.createFrom().voidItem());
        when(statelessSession.insertMultiple(any(List.class))).thenReturn(Uni.createFrom().voidItem());
        when(statelessSession.upsertMultiple(any(List.class))).thenReturn(Uni.createFrom().voidItem());
        when(sessionFactory.withStatelessTransaction(any(Function.class))).thenAnswer(invocation -> {
            Function<Mutiny.StatelessSession, Uni<Object>> work = invocation.getArgument(0);
            return work.apply(statelessSession);
        });

        StatelessReactivePersistenceProvider provider =
            new StatelessReactivePersistenceProvider(() -> Optional.of(sessionFactory));

        // 1) Unary persist invokes superclass @PrePersist before subclass, deduplicating overrides.
        ChildLifecycleEntity unary = new ChildLifecycleEntity();
        provider.persist(unary).subscribe().withSubscriber(UniAssertSubscriber.create()).awaitItem();
        assertEquals("stable-id", unary.id);
        assertEquals(List.of("base:prePersist", "child:prePersist", "child:overridden"), unary.events);

        // 2) Batch persist invokes @PrePersist for every entity before insertMultiple.
        ChildLifecycleEntity b1 = new ChildLifecycleEntity();
        ChildLifecycleEntity b2 = new ChildLifecycleEntity();
        provider.persistBatch(List.of(b1, b2)).subscribe().withSubscriber(UniAssertSubscriber.create()).awaitItem();
        assertEquals("stable-id", b1.id);
        assertEquals("stable-id", b2.id);
        assertEquals(List.of("base:prePersist", "child:prePersist", "child:overridden"), b1.events);
        assertEquals(List.of("base:prePersist", "child:prePersist", "child:overridden"), b2.events);

        // 3) Batch persistOrUpdate invokes @PrePersist for null-ID inserts and @PreUpdate for assigned-ID upserts.
        ChildLifecycleEntity toInsert = new ChildLifecycleEntity();
        ChildLifecycleEntity toUpsert = new ChildLifecycleEntity();
        toUpsert.id = "existing-id";
        when(statelessSession.getIdentifier(toInsert)).thenReturn(null);
        when(statelessSession.getIdentifier(toUpsert)).thenReturn("existing-id");

        provider.persistOrUpdateBatch(List.of(toInsert, toUpsert))
            .subscribe().withSubscriber(UniAssertSubscriber.create())
            .awaitItem();
        assertEquals("stable-id", toInsert.id);
        assertEquals(List.of("base:prePersist", "child:prePersist", "child:overridden"), toInsert.events);
        assertEquals(List.of("base:preUpdate", "child:preUpdate"), toUpsert.events);

        // 4) Failing @PrePersist validation fails fast without opening a stateless transaction.
        Mutiny.SessionFactory untouchedFactory = mock(Mutiny.SessionFactory.class);
        StatelessReactivePersistenceProvider validatingProvider =
            new StatelessReactivePersistenceProvider(() -> Optional.of(untouchedFactory));
        ChildLifecycleEntity invalid = new ChildLifecycleEntity();
        invalid.failValidation = true;

        Throwable failure = validatingProvider.persist(invalid)
            .subscribe().withSubscriber(UniAssertSubscriber.create())
            .awaitFailure()
            .getFailure();
        assertInstanceOf(PersistenceException.class, failure);
        assertInstanceOf(IllegalStateException.class, failure.getCause());
        verify(untouchedFactory, never()).withStatelessTransaction(any(Function.class));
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

    private static PersistenceConfig config(String duplicateKey, Optional<String> providerClass) {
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
                return true;
            }

            @Override
            public int batchMaxSize() {
                return 64;
            }

            @Override
            public Optional<String> ordering() {
                return Optional.empty();
            }
        };
    }

    private static void setField(Object target, String fieldName, Object value) throws Exception {
        Field field = target.getClass().getDeclaredField(fieldName);
        field.setAccessible(true);
        field.set(target, value);
    }
}
