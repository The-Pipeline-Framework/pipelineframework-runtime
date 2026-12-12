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
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;
import java.util.stream.Stream;
import jakarta.enterprise.inject.Instance;

import io.smallrye.common.vertx.VertxContext;
import io.smallrye.mutiny.Multi;
import io.smallrye.mutiny.Uni;
import io.vertx.core.Context;
import io.vertx.core.Vertx;
import org.junit.jupiter.api.Test;
import org.pipelineframework.annotation.ParallelismHint;
import org.pipelineframework.config.StepConfig;
import org.pipelineframework.parallelism.OrderingRequirement;
import org.pipelineframework.parallelism.ThreadSafety;
import org.pipelineframework.persistence.PersistenceProvider;
import org.pipelineframework.plugin.persistence.provider.ReactiveSqlPersistenceProvider;
import org.pipelineframework.step.Configurable;
import org.pipelineframework.step.NonRetryableException;
import org.pipelineframework.step.StreamStepConfigHolder;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class PersistenceServiceBatchTest {

    record CanonicalPayment(String id) {
    }

    record MappedPaymentSnapshot(String id) {
    }

    @ParallelismHint(ordering = OrderingRequirement.RELAXED, threadSafety = ThreadSafety.SAFE)
    private static class StubBatchProvider implements PersistenceProvider<Object> {
        private final boolean nativeIgnore;
        private final boolean nativeUpsert;
        private final Function<List<Object>, Uni<List<Object>>> batchHandler;
        private final Function<List<Object>, Uni<List<Object>>> batchIgnoreHandler;
        private final Function<List<Object>, Uni<List<Object>>> batchUpsertHandler;
        private final Function<Object, Uni<Object>> singleHandler;
        private final Function<Object, Uni<Object>> singleUpsertHandler;

        StubBatchProvider(
            boolean nativeIgnore,
            boolean nativeUpsert,
            Function<List<Object>, Uni<List<Object>>> batchHandler,
            Function<List<Object>, Uni<List<Object>>> batchIgnoreHandler,
            Function<List<Object>, Uni<List<Object>>> batchUpsertHandler,
            Function<Object, Uni<Object>> singleHandler,
            Function<Object, Uni<Object>> singleUpsertHandler
        ) {
            this.nativeIgnore = nativeIgnore;
            this.nativeUpsert = nativeUpsert;
            this.batchHandler = batchHandler;
            this.batchIgnoreHandler = batchIgnoreHandler;
            this.batchUpsertHandler = batchUpsertHandler;
            this.singleHandler = singleHandler;
            this.singleUpsertHandler = singleUpsertHandler;
        }

        @Override
        public Class<Object> type() {
            return Object.class;
        }

        @Override
        public boolean supports(Object entity) {
            return entity instanceof MappedPaymentSnapshot || entity instanceof CanonicalPayment;
        }

        @Override
        public boolean supportsBatch() {
            return true;
        }

        @Override
        public boolean supportsNativeIgnore() {
            return nativeIgnore;
        }

        @Override
        public boolean supportsNativeUpsert() {
            return nativeUpsert;
        }

        @Override
        public Uni<Object> persist(Object entity) {
            return singleHandler.apply(entity);
        }

        @Override
        public Uni<Object> persistOrUpdate(Object entity) {
            return singleUpsertHandler.apply(entity);
        }

        @Override
        public Uni<List<Object>> persistBatch(List<Object> entities) {
            return batchHandler.apply(entities);
        }

        @Override
        public Uni<List<Object>> persistBatchIgnore(List<Object> entities) {
            return batchIgnoreHandler.apply(entities);
        }

        @Override
        public Uni<List<Object>> persistOrUpdateBatch(List<Object> entities) {
            return batchUpsertHandler.apply(entities);
        }
    }

    @Test
    void batchesMappedSnapshotsInSingleTransactionAndEmitsCanonicalItems() throws Exception {
        List<List<Object>> insertedBatches = new CopyOnWriteArrayList<>();
        StubBatchProvider provider = new StubBatchProvider(
            false,
            false,
            batch -> {
                insertedBatches.add(List.copyOf(batch));
                return Uni.createFrom().item(batch);
            },
            batch -> Uni.createFrom().item(batch),
            batch -> Uni.createFrom().item(batch),
            item -> {
                insertedBatches.add(List.of(item));
                return Uni.createFrom().item(item);
            },
            item -> Uni.createFrom().item(item));

        PersistenceConfig cfg = config("fail", Optional.empty(), true, 4, Optional.empty());
        PersistenceService<CanonicalPayment> service = mappedService(List.of(provider), cfg, null);

        assertTrue(service.supportsStreamExecution());
        assertEquals(OrderingRequirement.RELAXED, service.orderingRequirement());
        assertEquals(ThreadSafety.SAFE, service.threadSafety());

        List<CanonicalPayment> inputs = List.of(
            new CanonicalPayment("p1"),
            new CanonicalPayment("p2"),
            new CanonicalPayment("p3"),
            new CanonicalPayment("p4"),
            new CanonicalPayment("p5"));

        List<CanonicalPayment> emitted = service.process(Multi.createFrom().iterable(inputs))
            .collect().asList()
            .await().atMost(Duration.ofSeconds(10));

        assertEquals(inputs, emitted);
        assertTrue(insertedBatches.stream().flatMap(List::stream).allMatch(MappedPaymentSnapshot.class::isInstance));
        assertEquals(5, insertedBatches.stream().mapToInt(List::size).sum());
    }

    @Test
    void nativeIgnoreProviderUsesPersistBatchIgnoreDirectlyWithoutFallback() throws Exception {
        AtomicInteger plainBatchCalls = new AtomicInteger();
        AtomicInteger ignoreBatchCalls = new AtomicInteger();
        AtomicInteger singleCalls = new AtomicInteger();

        StubBatchProvider provider = new StubBatchProvider(
            true,
            true,
            batch -> {
                plainBatchCalls.incrementAndGet();
                return Uni.createFrom().item(batch);
            },
            batch -> {
                ignoreBatchCalls.incrementAndGet();
                return Uni.createFrom().item(batch);
            },
            batch -> Uni.createFrom().item(batch),
            item -> {
                singleCalls.incrementAndGet();
                return Uni.createFrom().item(item);
            },
            item -> Uni.createFrom().item(item));

        PersistenceConfig cfg = config("ignore", Optional.empty(), true, 10, Optional.empty());
        PersistenceService<CanonicalPayment> service = mappedService(List.of(provider), cfg, null);

        List<CanonicalPayment> inputs = List.of(
            new CanonicalPayment("p1"),
            new CanonicalPayment("p2"),
            new CanonicalPayment("p3"),
            new CanonicalPayment("p4"));

        // Delay the first single call slightly so p2..p4 coalesce into a batch.
        List<CanonicalPayment> emitted = service.process(Multi.createFrom().iterable(inputs))
            .collect().asList()
            .await().atMost(Duration.ofSeconds(10));

        assertEquals(inputs, emitted);
        assertEquals(0, plainBatchCalls.get(), "Native ignore provider should not fall back to plain persistBatch");
        assertTrue(ignoreBatchCalls.get() >= 1, "Expected native persistBatchIgnore to be invoked");
    }

    @Test
    void nativeUpsertProviderUsesPersistOrUpdateBatchDirectlyWithoutInitialInsert() throws Exception {
        AtomicInteger plainBatchCalls = new AtomicInteger();
        AtomicInteger upsertBatchCalls = new AtomicInteger();
        AtomicInteger singleUpsertCalls = new AtomicInteger();

        StubBatchProvider provider = new StubBatchProvider(
            true,
            true,
            batch -> {
                plainBatchCalls.incrementAndGet();
                return Uni.createFrom().failure(new AssertionError("Should not call plain persistBatch"));
            },
            batch -> Uni.createFrom().item(batch),
            batch -> {
                upsertBatchCalls.incrementAndGet();
                return Uni.createFrom().item(batch);
            },
            item -> Uni.createFrom().failure(new AssertionError("Should not call plain persist")),
            item -> {
                singleUpsertCalls.incrementAndGet();
                return Uni.createFrom().item(item).onItem().delayIt().by(Duration.ofMillis(20));
            });

        PersistenceConfig cfg = config("upsert", Optional.empty(), true, 10, Optional.empty());
        PersistenceService<CanonicalPayment> service = mappedService(List.of(provider), cfg, null);

        List<CanonicalPayment> inputs = List.of(
            new CanonicalPayment("p1"),
            new CanonicalPayment("p2"),
            new CanonicalPayment("p3"),
            new CanonicalPayment("p4"));

        List<CanonicalPayment> emitted = service.process(Multi.createFrom().iterable(inputs))
            .collect().asList()
            .await().atMost(Duration.ofSeconds(10));

        assertEquals(inputs, emitted);
        assertEquals(0, plainBatchCalls.get());
        assertTrue(upsertBatchCalls.get() >= 1, "Expected native persistOrUpdateBatch to be invoked directly");
        assertTrue(singleUpsertCalls.get() + upsertBatchCalls.get() >= 1);
    }

    @Test
    void duplicateKeyUnderNonNativeUpsertFallsBackPerItemAndOnlyUpsertsPrimaryKeyConflicts() throws Exception {
        AtomicInteger upsertBatchCalls = new AtomicInteger();
        List<String> upsertedSingle = new CopyOnWriteArrayList<>();
        StubBatchProvider provider = new StubBatchProvider(
            false,
            false,
            batch -> Uni.createFrom().failure(
                new SQLException("Duplicate entry 'p2' for key 'orders.PRIMARY'", "23000", 1062)),
            batch -> Uni.createFrom().item(batch),
            batch -> {
                upsertBatchCalls.incrementAndGet();
                return Uni.createFrom().item(batch);
            },
            item -> {
                MappedPaymentSnapshot snap = (MappedPaymentSnapshot) item;
                if ("p2".equals(snap.id())) {
                    return Uni.createFrom().failure(
                        new SQLException("Duplicate entry 'p2' for key 'orders.PRIMARY'", "23000", 1062));
                }
                return Uni.createFrom().item(item).onItem().delayIt().by(Duration.ofMillis(20));
            },
            item -> {
                upsertedSingle.add(((MappedPaymentSnapshot) item).id());
                return Uni.createFrom().item(item);
            });

        PersistenceConfig cfg = config("upsert", Optional.empty(), true, 10, Optional.empty());
        PersistenceService<CanonicalPayment> service = mappedService(List.of(provider), cfg, null);

        List<CanonicalPayment> inputs = List.of(
            new CanonicalPayment("p1"),
            new CanonicalPayment("p2"),
            new CanonicalPayment("p3"));

        List<CanonicalPayment> emitted = service.process(Multi.createFrom().iterable(inputs))
            .collect().asList()
            .await().atMost(Duration.ofSeconds(10));

        assertEquals(inputs, emitted);
        assertEquals(0, upsertBatchCalls.get(),
            "Non-native upsert must not blindly retry entire batch via persistOrUpdateBatch");
        assertEquals(List.of("p2"), upsertedSingle);
    }

    @Test
    void secondaryUniqueConflictUnderNonNativeUpsertFailsWithoutOverwritingExistingRow() throws Exception {
        AtomicInteger upsertBatchCalls = new AtomicInteger();
        AtomicInteger singleUpsertCalls = new AtomicInteger();
        List<String> insertedSingle = new CopyOnWriteArrayList<>();
        StubBatchProvider provider = new StubBatchProvider(
            false,
            false,
            batch -> Uni.createFrom().failure(
                new SQLException("Duplicate entry 'a@example.com' for key 'orders.uk_email'", "23000", 1062)),
            batch -> Uni.createFrom().item(batch),
            batch -> {
                upsertBatchCalls.incrementAndGet();
                return Uni.createFrom().item(batch);
            },
            item -> {
                MappedPaymentSnapshot snap = (MappedPaymentSnapshot) item;
                if ("p3".equals(snap.id())) {
                    return Uni.createFrom().failure(
                        new SQLException("Duplicate entry 'a@example.com' for key 'orders.uk_email'", "23000", 1062));
                }
                insertedSingle.add(snap.id());
                return Uni.createFrom().item(item).onItem().delayIt().by(Duration.ofMillis(20));
            },
            item -> {
                singleUpsertCalls.incrementAndGet();
                return Uni.createFrom().item(item);
            });

        PersistenceConfig cfg = config("upsert", Optional.empty(), true, 10, Optional.empty());
        PersistenceService<CanonicalPayment> service = mappedService(List.of(provider), cfg, null);

        List<CanonicalPayment> inputs = List.of(
            new CanonicalPayment("p1"),
            new CanonicalPayment("p2"),
            new CanonicalPayment("p3"),
            new CanonicalPayment("p4"));

        List<CanonicalPayment> emittedBeforeFailure = new CopyOnWriteArrayList<>();
        assertThrows(NonRetryableException.class, () -> service
            .process(Multi.createFrom().iterable(inputs))
            .onItem().invoke(emittedBeforeFailure::add)
            .collect().asList()
            .await().atMost(Duration.ofSeconds(10)));

        assertEquals(0, upsertBatchCalls.get());
        assertEquals(0, singleUpsertCalls.get());
        assertEquals(List.of("p1", "p2"), insertedSingle);
        assertEquals(List.of(new CanonicalPayment("p1"), new CanonicalPayment("p2")), emittedBeforeFailure);
    }

    @Test
    void nativeIgnoreSecondaryUniqueViolationEmitsValidPrefixAndFailsAtOffendingRow() throws Exception {
        List<String> persistedSingle = new CopyOnWriteArrayList<>();
        StubBatchProvider provider = new StubBatchProvider(
            true,
            true,
            batch -> Uni.createFrom().failure(new AssertionError("Should not call plain persistBatch")),
            batch -> Uni.createFrom().failure(
                new SQLException("duplicate key value violates unique constraint \"orders_email_key\"", "23505")),
            batch -> Uni.createFrom().item(batch),
            item -> {
                MappedPaymentSnapshot snap = (MappedPaymentSnapshot) item;
                if ("p3".equals(snap.id())) {
                    return Uni.createFrom().failure(
                        new SQLException("duplicate key value violates unique constraint \"orders_email_key\"", "23505"));
                }
                persistedSingle.add(snap.id());
                return Uni.createFrom().item(item).onItem().delayIt().by(Duration.ofMillis(20));
            },
            item -> Uni.createFrom().item(item));

        PersistenceConfig cfg = config("ignore", Optional.empty(), true, 10, Optional.empty());
        PersistenceService<CanonicalPayment> service = mappedService(List.of(provider), cfg, null);

        List<CanonicalPayment> inputs = List.of(
            new CanonicalPayment("p1"),
            new CanonicalPayment("p2"),
            new CanonicalPayment("p3"),
            new CanonicalPayment("p4"));

        List<CanonicalPayment> emittedBeforeFailure = new CopyOnWriteArrayList<>();
        assertThrows(NonRetryableException.class, () -> service
            .process(Multi.createFrom().iterable(inputs))
            .onItem().invoke(emittedBeforeFailure::add)
            .collect().asList()
            .await().atMost(Duration.ofSeconds(10)));

        assertEquals(List.of("p1", "p2"), persistedSingle);
        assertEquals(List.of(new CanonicalPayment("p1"), new CanonicalPayment("p2")), emittedBeforeFailure);
    }

    @Test
    void duplicateKeyUnderNonNativeIgnoreFallsBackPerItemSoValidRowsStillPersist() throws Exception {
        List<String> persistedSingle = new CopyOnWriteArrayList<>();
        StubBatchProvider provider = new StubBatchProvider(
            false,
            false,
            batch -> Uni.createFrom().failure(new SQLException("duplicate key", "23505")),
            batch -> Uni.createFrom().item(batch),
            batch -> Uni.createFrom().item(batch),
            item -> {
                MappedPaymentSnapshot snap = (MappedPaymentSnapshot) item;
                if ("dup".equals(snap.id())) {
                    return Uni.createFrom().failure(new SQLException("duplicate key", "23505"));
                }
                persistedSingle.add(snap.id());
                return Uni.createFrom().item(item).onItem().delayIt().by(Duration.ofMillis(10));
            },
            item -> Uni.createFrom().item(item));

        PersistenceConfig cfg = config("ignore", Optional.empty(), true, 10, Optional.empty());
        PersistenceService<CanonicalPayment> service = mappedService(List.of(provider), cfg, null);

        List<CanonicalPayment> inputs = List.of(
            new CanonicalPayment("p1"),
            new CanonicalPayment("dup"),
            new CanonicalPayment("p3"));

        List<CanonicalPayment> emitted = service.process(Multi.createFrom().iterable(inputs))
            .collect().asList()
            .await().atMost(Duration.ofSeconds(10));

        assertEquals(inputs, emitted);
        assertEquals(List.of("p1", "p3"), persistedSingle);
    }

    @Test
    void transientDbFailurePropagatesWithoutPerItemFallback() throws Exception {
        AtomicInteger singleCallsAfterFirst = new AtomicInteger();
        StubBatchProvider provider = new StubBatchProvider(
            false,
            false,
            batch -> Uni.createFrom().failure(new SQLException("connection reset by peer", "08006")),
            batch -> Uni.createFrom().item(batch),
            batch -> Uni.createFrom().item(batch),
            item -> {
                if (!"p1".equals(((MappedPaymentSnapshot) item).id())) {
                    singleCallsAfterFirst.incrementAndGet();
                }
                return Uni.createFrom().item(item).onItem().delayIt().by(Duration.ofMillis(20));
            },
            item -> Uni.createFrom().item(item));

        PersistenceConfig cfg = config("ignore", Optional.empty(), true, 10, Optional.empty());
        PersistenceService<CanonicalPayment> service = mappedService(List.of(provider), cfg, null);

        List<CanonicalPayment> inputs = List.of(
            new CanonicalPayment("p1"),
            new CanonicalPayment("p2"),
            new CanonicalPayment("p3"));

        CompletionException thrown = assertThrows(CompletionException.class, () -> service.process(Multi.createFrom().iterable(inputs))
            .collect().asList()
            .await().atMost(Duration.ofSeconds(10)));
        assertInstanceOf(SQLException.class, thrown.getCause());
        assertEquals(0, singleCallsAfterFirst.get());
    }

    @Test
    void mutinyTimeoutExceptionIsClassifiedAsTransientNotNonRetryable() throws Exception {
        StubBatchProvider provider = new StubBatchProvider(
            false,
            false,
            batch -> Uni.createFrom().failure(new io.smallrye.mutiny.TimeoutException()),
            batch -> Uni.createFrom().item(batch),
            batch -> Uni.createFrom().item(batch),
            item -> Uni.createFrom().failure(new io.smallrye.mutiny.TimeoutException()),
            item -> Uni.createFrom().item(item));

        PersistenceConfig cfg = config("ignore", Optional.empty(), true, 10, Optional.empty());
        PersistenceService<CanonicalPayment> service = mappedService(List.of(provider), cfg, null);

        io.smallrye.mutiny.TimeoutException thrown = assertThrows(
            io.smallrye.mutiny.TimeoutException.class,
            () -> service.process(new CanonicalPayment("p1")).await().atMost(Duration.ofSeconds(10)));
        assertInstanceOf(io.smallrye.mutiny.TimeoutException.class, thrown);
    }

    @Test
    void respectsBatchOptOutAndOrderingOverride() throws Exception {
        ReactiveSqlPersistenceProvider provider = new ReactiveSqlPersistenceProvider();

        PersistenceConfig disabled = config("ignore", Optional.empty(), false, 64, Optional.of("STRICT_REQUIRED"));
        PersistenceService<CanonicalPayment> disabledService = mappedService(List.of(provider), disabled, null);
        assertFalse(disabledService.supportsStreamExecution());
        assertEquals(OrderingRequirement.STRICT_REQUIRED, disabledService.orderingRequirement());

        PersistenceConfig sizeOne = config("ignore", Optional.empty(), true, 1, Optional.of("STRICT_ADVISED"));
        PersistenceService<CanonicalPayment> sizeOneService = mappedService(List.of(provider), sizeOne, null);
        assertFalse(sizeOneService.supportsStreamExecution());
        assertEquals(OrderingRequirement.STRICT_ADVISED, sizeOneService.orderingRequirement());

        PersistenceConfig bogus = config("ignore", Optional.empty(), true, 64, Optional.of("BOGUS"));
        PersistenceService<CanonicalPayment> bogusService = mappedService(List.of(provider), bogus, null);
        assertThrows(IllegalStateException.class, bogusService::orderingRequirement);
    }

    @Test
    void batchFallbackUnderFailPolicyEmitsCommittedPrefixBeforeTerminalFailure() throws Exception {
        List<String> emittedBeforeError = new CopyOnWriteArrayList<>();
        StubBatchProvider provider = new StubBatchProvider(
            false,
            false,
            batch -> Uni.createFrom().failure(new SQLException("duplicate key", "23505")),
            batch -> Uni.createFrom().item(batch),
            batch -> Uni.createFrom().item(batch),
            item -> {
                MappedPaymentSnapshot snap = (MappedPaymentSnapshot) item;
                if ("poison".equals(snap.id())) {
                    return Uni.createFrom().failure(new SQLException("duplicate key", "23505"));
                }
                return Uni.createFrom().item(item).onItem().delayIt().by(Duration.ofMillis(15));
            },
            item -> Uni.createFrom().item(item));

        PersistenceConfig cfg = config("fail", Optional.empty(), true, 8, Optional.empty());
        PersistenceService<CanonicalPayment> service = mappedService(List.of(provider), cfg, null);

        List<CanonicalPayment> inputs = List.of(
            new CanonicalPayment("p1"),
            new CanonicalPayment("p2"),
            new CanonicalPayment("poison"),
            new CanonicalPayment("p4"));

        Throwable failure = assertThrows(NonRetryableException.class, () ->
            service.process(Multi.createFrom().iterable(inputs))
                .onItem().invoke(item -> emittedBeforeError.add(item.id()))
                .collect().asList()
                .await().atMost(Duration.ofSeconds(10)));

        assertTrue(failure.getCause() instanceof SQLException);
        assertEquals(List.of("p1", "p2"), emittedBeforeError);
    }

    @Test
    void singletonChunkAndUncommittedBatchHonourConfiguredStepRetry() throws Exception {
        AtomicInteger batchAttempts = new AtomicInteger();
        StubBatchProvider provider = new StubBatchProvider(
            false,
            false,
            batch -> {
                if (batchAttempts.incrementAndGet() == 1) {
                    return Uni.createFrom().failure(new SQLException("connection reset", "08006"));
                }
                return Uni.createFrom().item(batch);
            },
            batch -> Uni.createFrom().item(batch),
            batch -> Uni.createFrom().item(batch),
            item -> Uni.createFrom().item(item).onItem().delayIt().by(Duration.ofMillis(15)),
            item -> Uni.createFrom().item(item));

        PersistenceConfig cfg = config("ignore", Optional.empty(), true, 8, Optional.empty());
        PersistenceService<CanonicalPayment> service = mappedService(List.of(provider), cfg, null);

        StepConfig stepConfig = new StepConfig()
            .retryLimit(2)
            .retryWait(Duration.ofMillis(5))
            .maxBackoff(Duration.ofMillis(20))
            .jitter(false);
        Configurable step = new Configurable() {
            @Override
            public StepConfig effectiveConfig() {
                return stepConfig;
            }

            @Override
            public void initialiseWithConfig(StepConfig config) {
            }
        };

        List<CanonicalPayment> inputs = List.of(
            new CanonicalPayment("p1"),
            new CanonicalPayment("p2"),
            new CanonicalPayment("p3"));

        List<CanonicalPayment> emitted = StreamStepConfigHolder.call(step, () ->
            service.process(Multi.createFrom().iterable(inputs))
                .collect().asList()
                .await().atMost(Duration.ofSeconds(10)));

        assertEquals(inputs, emitted);
        assertEquals(2, batchAttempts.get());
    }

    @Test
    void unsafeBatchCapableProviderGetsFreshDuplicatedContextForBatch() throws Exception {
        List<Context> contexts = new CopyOnWriteArrayList<>();
        PersistenceProvider<Object> unsafeProvider = new PersistenceProvider<>() {
            @Override
            public Class<Object> type() {
                return Object.class;
            }

            @Override
            public boolean supports(Object entity) {
                return entity != null;
            }

            @Override
            public boolean supportsBatch() {
                return true;
            }

            @Override
            public ThreadSafety threadSafety() {
                return ThreadSafety.UNSAFE;
            }

            @Override
            public Uni<Object> persist(Object entity) {
                Context current = Vertx.currentContext();
                if (current != null) {
                    contexts.add(current);
                }
                return Uni.createFrom().item(entity).onItem().delayIt().by(Duration.ofMillis(15));
            }

            @Override
            public Uni<List<Object>> persistBatch(List<Object> entities) {
                Context current = Vertx.currentContext();
                if (current != null) {
                    contexts.add(current);
                }
                return Uni.createFrom().item(entities);
            }
        };

        Vertx vertx = Vertx.vertx();
        try {
            PersistenceConfig cfg = config("fail", Optional.empty(), true, 2, Optional.empty());
            PersistenceService<CanonicalPayment> service = mappedService(List.of(unsafeProvider), cfg, vertx);

            List<CanonicalPayment> inputs = List.of(
                new CanonicalPayment("p1"),
                new CanonicalPayment("p2"),
                new CanonicalPayment("p3"),
                new CanonicalPayment("p4"),
                new CanonicalPayment("p5"));
            List<CanonicalPayment> emitted = service.process(Multi.createFrom().iterable(inputs))
                .collect().asList()
                .await().atMost(Duration.ofSeconds(10));

            assertEquals(inputs, emitted);
            assertTrue(contexts.size() >= 2, "Expected at least 2 distinct batches with maxSize=2 over 5 items, got " + contexts.size());
            assertTrue(contexts.stream().allMatch(VertxContext::isDuplicatedContext));
            assertNotSame(contexts.get(0), contexts.get(1));
        } finally {
            vertx.close().toCompletionStage().toCompletableFuture().get();
        }
    }

    private static PersistenceService<CanonicalPayment> mappedService(
        List<PersistenceProvider<?>> providers,
        PersistenceConfig cfg,
        Vertx vertx
    ) throws Exception {
        PersistenceService<CanonicalPayment> service = new PersistenceService<>() {
            @Override
            protected Object toPersistenceRepresentation(CanonicalPayment item) {
                return new MappedPaymentSnapshot(item.id());
            }
        };
        service.persistenceManager = managerWithProviders(providers, cfg);
        service.config = cfg;
        service.vertx = vertx;
        return service;
    }

    @SuppressWarnings("unchecked")
    private static PersistenceManager managerWithProviders(
        List<PersistenceProvider<?>> providers,
        PersistenceConfig cfg
    ) throws Exception {
        Instance<PersistenceProvider<?>> instance = mock(Instance.class);
        when(instance.stream()).thenAnswer(ignored -> Stream.of(providers.toArray(PersistenceProvider[]::new)));
        PersistenceManager manager = new PersistenceManager();
        setField(manager, "providerInstance", instance);
        setField(manager, "persistenceConfig", cfg);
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
                return 30;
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

            @Override
            public String sqlDialect() {
                return "postgresql";
            }

            @Override
            public boolean schemaAutoCreate() {
                return false;
            }
        };
    }

    private static void setField(Object target, String fieldName, Object value) throws Exception {
        Field field = target.getClass().getDeclaredField(fieldName);
        field.setAccessible(true);
        field.set(target, value);
    }
}
