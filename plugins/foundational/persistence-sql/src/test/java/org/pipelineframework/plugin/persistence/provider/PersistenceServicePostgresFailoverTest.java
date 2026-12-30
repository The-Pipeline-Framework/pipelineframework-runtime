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
import java.sql.SQLException;
import java.time.Duration;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletionException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;
import java.util.stream.Stream;
import jakarta.enterprise.inject.Instance;

import io.smallrye.mutiny.Multi;
import io.smallrye.mutiny.TimeoutException;
import io.smallrye.mutiny.Uni;
import io.vertx.mutiny.sqlclient.Pool;
import io.vertx.mutiny.sqlclient.PreparedQuery;
import io.vertx.mutiny.sqlclient.Row;
import io.vertx.mutiny.sqlclient.RowSet;
import io.vertx.mutiny.sqlclient.SqlConnection;
import io.vertx.mutiny.sqlclient.Tuple;
import io.vertx.pgclient.PgException;
import io.vertx.sqlclient.ClosedConnectionException;
import io.vertx.sqlclient.DatabaseException;
import org.junit.jupiter.api.Test;
import org.pipelineframework.config.StepConfig;
import org.pipelineframework.persistence.PersistenceProvider;
import org.pipelineframework.persistence.sql.SnapshotSqlAdapter;
import org.pipelineframework.persistence.sql.SqlColumnSpec;
import org.pipelineframework.persistence.sql.SqlColumnType;
import org.pipelineframework.persistence.sql.SqlParameterSink;
import org.pipelineframework.persistence.sql.SqlTableSpec;
import org.pipelineframework.plugin.persistence.PersistenceConfig;
import org.pipelineframework.plugin.persistence.PersistenceManager;
import org.pipelineframework.plugin.persistence.PersistenceService;
import org.pipelineframework.step.Configurable;
import org.pipelineframework.step.NonRetryableException;
import org.pipelineframework.step.StreamStepConfigHolder;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class PersistenceServicePostgresFailoverTest {

    record OrderSnapshot(UUID id, BigDecimal amount) {
    }

    private static final class ExposedFallbackPersistenceService extends PersistenceService<OrderSnapshot> {
        boolean checkFallbackTransient(Throwable failure) {
            return isTransientDbError(failure);
        }
    }

    private static final SnapshotSqlAdapter<OrderSnapshot> ORDER_ADAPTER = new SnapshotSqlAdapter<>() {
        private final SqlTableSpec spec = new SqlTableSpec(
            "order_snapshot",
            List.of(
                SqlColumnSpec.primaryKey("id", SqlColumnType.UUID),
                SqlColumnSpec.column("amount", SqlColumnType.DECIMAL, false)));

        @Override
        public Class<OrderSnapshot> type() {
            return OrderSnapshot.class;
        }

        @Override
        public SqlTableSpec tableSpec() {
            return spec;
        }

        @Override
        public void bind(OrderSnapshot value, SqlParameterSink sink) {
            sink.addNullable(value.id(), SqlColumnType.UUID);
            sink.addNullable(value.amount(), SqlColumnType.DECIMAL);
        }
    };

    @Test
    void processPropagatesReactivePgTransientAndFailoverErrorsWithoutWrappingInNonRetryable() throws Exception {
        List<Throwable> transientFailures = List.of(
            new PgException("too many connections", "FATAL", "53300", null),
            new PgException("terminating connection due to administrator command", "FATAL", "57P01", null),
            new PgException("cannot execute INSERT in a read-only transaction", "ERROR", "25006", null),
            new PgException("could not serialize access", "ERROR", "40001", null),
            new PgException("deadlock detected", "ERROR", "40P01", null),
            new PgException("connection failure", "FATAL", "08006", null),
            ClosedConnectionException.INSTANCE);

        for (Throwable expected : transientFailures) {
            PersistenceService<OrderSnapshot> service = serviceWithPoolFailure(expected);
            OrderSnapshot snapshot = new OrderSnapshot(UUID.randomUUID(), BigDecimal.TEN);

            Throwable actual = assertThrows(Throwable.class,
                () -> service.process(snapshot).await().atMost(Duration.ofSeconds(5)));
            Throwable unwrapped = unwrapCompletion(actual);
            assertFalse(unwrapped instanceof NonRetryableException,
                "Transient failure should not be wrapped in NonRetryableException: " + expected);
            assertSame(expected, unwrapped);
        }
    }

    @Test
    void processWrapsPermanentPgErrorsIncludingColumnNamedTimeoutAndSuppressedRollbackErrorsInNonRetryable()
        throws Exception {
        PgException syntaxWithSuppressedClosed = new PgException("syntax error at or near \"FROM\"", "ERROR", "42601", null);
        syntaxWithSuppressedClosed.addSuppressed(ClosedConnectionException.INSTANCE);

        PgException fkWithSuppressed08006 = new PgException("violates foreign key constraint", "ERROR", "23503", null);
        fkWithSuppressed08006.addSuppressed(new PgException("rollback failed", "FATAL", "08006", null));

        PgException columnTimeout = new PgException("column \"timeout\" does not exist", "ERROR", "42703", null);

        List<Throwable> permanentFailures = List.of(
            new PgException("violates foreign key constraint", "ERROR", "23503", null),
            new PgException("syntax error at or near \"FROM\"", "ERROR", "42601", null),
            columnTimeout,
            new RuntimeException("timeout", columnTimeout),
            new PgException("password authentication failed", "FATAL", "28P01", null),
            new PgException("current transaction is aborted", "ERROR", "25P02", null),
            syntaxWithSuppressedClosed,
            fkWithSuppressed08006);

        for (Throwable expected : permanentFailures) {
            PersistenceService<OrderSnapshot> service = serviceWithPoolFailure(expected);
            OrderSnapshot snapshot = new OrderSnapshot(UUID.randomUUID(), BigDecimal.TEN);

            Throwable actual = assertThrows(NonRetryableException.class,
                () -> service.process(snapshot).await().atMost(Duration.ofSeconds(5)));
            assertSame(expected, actual.getCause());
        }
    }

    @Test
    void duplicateKeysWithSuppressedTimeoutAndLocalizedMysqlDatabaseExceptionNeverRetry() throws Exception {
        PgException dup23505 = new PgException(
            "duplicate key value violates unique constraint \"orders_email_key\"", "ERROR", "23505", null);
        dup23505.addSuppressed(new TimeoutException());

        SQLException mysql1062 = new SQLException(
            "Duplicate entry 'a@b.c' for key 'orders.uk_email'", "23000", 1062);
        mysql1062.addSuppressed(new TimeoutException());

        DatabaseException localizedMysqlDbEx = new DatabaseException("Doppelter Eintrag", 1062, "23000") { };
        localizedMysqlDbEx.addSuppressed(ClosedConnectionException.INSTANCE);
        ExposedFallbackPersistenceService fallbackProbe = new ExposedFallbackPersistenceService();
        assertFalse(fallbackProbe.checkFallbackTransient(localizedMysqlDbEx));
        assertFalse(fallbackProbe.checkFallbackTransient(dup23505));
        assertFalse(fallbackProbe.checkFallbackTransient(mysql1062));

        StepConfig stepConfig = retryStepConfig();
        Configurable step = configurableStep(stepConfig);
        List<OrderSnapshot> inputs = List.of(
            new OrderSnapshot(UUID.randomUUID(), BigDecimal.ONE),
            new OrderSnapshot(UUID.randomUUID(), BigDecimal.TEN));

        for (String duplicatePolicy : List.of("fail", "ignore")) {
            for (Throwable dupFailure : List.of(dup23505, mysql1062, localizedMysqlDbEx)) {
                AtomicInteger singleDirectAttempts = new AtomicInteger();
                PersistenceService<OrderSnapshot> singleService = serviceWithPoolAttemptHandler(
                    attempt -> Uni.createFrom().failure(dupFailure),
                    singleDirectAttempts,
                    new AtomicInteger(),
                    duplicatePolicy);
                Throwable singleThrown = assertThrows(NonRetryableException.class,
                    () -> singleService.process(inputs.getFirst()).await().atMost(Duration.ofSeconds(5)));
                assertSame(dupFailure, singleThrown.getCause());
                assertEquals(1, singleDirectAttempts.get(),
                    "Single process should not retry duplicate key under policy=" + duplicatePolicy);

                AtomicInteger streamSingleAttempts = new AtomicInteger();
                AtomicInteger streamBatchAttempts = new AtomicInteger();
                PersistenceService<OrderSnapshot> streamService = serviceWithPoolAttemptHandler(
                    attempt -> Uni.createFrom().failure(dupFailure),
                    streamSingleAttempts,
                    streamBatchAttempts,
                    duplicatePolicy);
                Throwable streamThrown = assertThrows(NonRetryableException.class, () ->
                    StreamStepConfigHolder.call(step, () ->
                        streamService.process(Multi.createFrom().iterable(inputs))
                            .collect().asList()
                            .await().atMost(Duration.ofSeconds(5))));
                assertSame(dupFailure, streamThrown.getCause());
                assertEquals(1, streamBatchAttempts.get(),
                    "withStreamRetry(transientBatchOnly=true) must not retry duplicate key");
                assertEquals(1, streamSingleAttempts.get(),
                    "Fallback single attempt must not retry duplicate key");
            }
        }
    }

    @Test
    void streamRetryRetriesTransientPgFailoverAndSucceedsWithoutRetryingPermanentErrors() throws Exception {
        StepConfig stepConfig = retryStepConfig();
        Configurable step = configurableStep(stepConfig);

        List<OrderSnapshot> inputs = List.of(
            new OrderSnapshot(UUID.randomUUID(), BigDecimal.ONE),
            new OrderSnapshot(UUID.randomUUID(), BigDecimal.TEN));

        AtomicInteger transientAttempts = new AtomicInteger();
        PersistenceService<OrderSnapshot> transientService = serviceWithPoolAttemptHandler(attempt -> {
            if (attempt == 1) {
                return Uni.createFrom().failure(new PgException("admin shutdown", "FATAL", "57P01", null));
            }
            return Uni.createFrom().item(mockRowSet());
        }, new AtomicInteger(), transientAttempts, "fail");

        List<OrderSnapshot> persisted = StreamStepConfigHolder.call(step, () ->
            transientService.process(Multi.createFrom().iterable(inputs))
                .collect().asList()
                .await().atMost(Duration.ofSeconds(5)));
        assertEquals(inputs, persisted);
        assertEquals(2, transientAttempts.get());

        AtomicInteger pool53300Attempts = new AtomicInteger();
        PersistenceService<OrderSnapshot> poolFullService = serviceWithPoolAttemptHandler(attempt -> {
            if (attempt == 1) {
                return Uni.createFrom().failure(new PgException("too many connections", "FATAL", "53300", null));
            }
            return Uni.createFrom().item(mockRowSet());
        }, new AtomicInteger(), pool53300Attempts, "fail");

        List<OrderSnapshot> persisted53300 = StreamStepConfigHolder.call(step, () ->
            poolFullService.process(Multi.createFrom().iterable(inputs))
                .collect().asList()
                .await().atMost(Duration.ofSeconds(5)));
        assertEquals(inputs, persisted53300);
        assertEquals(2, pool53300Attempts.get());

        AtomicInteger permanentSingleAttempts = new AtomicInteger();
        AtomicInteger permanentBatchAttempts = new AtomicInteger();
        PersistenceService<OrderSnapshot> permanentService = serviceWithPoolAttemptHandler(
            attempt -> Uni.createFrom().failure(
                new PgException("violates foreign key constraint", "ERROR", "23503", null)),
            permanentSingleAttempts,
            permanentBatchAttempts,
            "fail");

        Throwable failure = assertThrows(NonRetryableException.class, () ->
            StreamStepConfigHolder.call(step, () ->
                permanentService.process(Multi.createFrom().iterable(inputs))
                    .collect().asList()
                    .await().atMost(Duration.ofSeconds(5))));
        assertTrue(failure.getCause() instanceof PgException);
        assertEquals(1, permanentBatchAttempts.get());
        assertEquals(1, permanentSingleAttempts.get());

        AtomicInteger wrappedTimeoutColSingle = new AtomicInteger();
        AtomicInteger wrappedTimeoutColBatch = new AtomicInteger();
        RuntimeException wrappedColumnTimeout = new RuntimeException(
            "timeout",
            new PgException("column \"timeout\" does not exist", "ERROR", "42703", null));
        PersistenceService<OrderSnapshot> wrappedTimeoutColService = serviceWithPoolAttemptHandler(
            attempt -> Uni.createFrom().failure(wrappedColumnTimeout),
            wrappedTimeoutColSingle,
            wrappedTimeoutColBatch,
            "fail");
        Throwable wrappedFailure = assertThrows(NonRetryableException.class, () ->
            StreamStepConfigHolder.call(step, () ->
                wrappedTimeoutColService.process(Multi.createFrom().iterable(inputs))
                    .collect().asList()
                    .await().atMost(Duration.ofSeconds(5))));
        assertSame(wrappedColumnTimeout, wrappedFailure.getCause());
        assertEquals(1, wrappedTimeoutColBatch.get());
        assertEquals(1, wrappedTimeoutColSingle.get());
    }

    private static StepConfig retryStepConfig() {
        return new StepConfig()
            .retryLimit(2)
            .retryWait(Duration.ofMillis(5))
            .maxBackoff(Duration.ofMillis(20))
            .jitter(false);
    }

    private static Configurable configurableStep(StepConfig stepConfig) {
        return new Configurable() {
            @Override
            public StepConfig effectiveConfig() {
                return stepConfig;
            }

            @Override
            public void initialiseWithConfig(StepConfig config) {
            }
        };
    }

    private static Throwable unwrapCompletion(Throwable throwable) {
        if (throwable instanceof CompletionException && throwable.getCause() != null) {
            return throwable.getCause();
        }
        return throwable;
    }

    @SuppressWarnings("unchecked")
    private static RowSet<Row> mockRowSet() {
        return mock(RowSet.class);
    }

    private static PersistenceService<OrderSnapshot> serviceWithPoolFailure(Throwable failure) throws Exception {
        return serviceWithPoolAttemptHandler(
            attempt -> Uni.createFrom().failure(failure),
            new AtomicInteger(),
            new AtomicInteger(),
            "fail");
    }

    @SuppressWarnings("unchecked")
    private static PersistenceService<OrderSnapshot> serviceWithPoolAttemptHandler(
        Function<Integer, Uni<RowSet<Row>>> queryResultByAttempt,
        AtomicInteger singleAttempts,
        AtomicInteger batchAttempts,
        String duplicateKeyPolicy
    ) throws Exception {
        Pool pool = mock(Pool.class);
        SqlConnection conn = mock(SqlConnection.class);
        PreparedQuery<RowSet<Row>> query = mock(PreparedQuery.class);

        when(pool.withTransaction(any(Function.class))).thenAnswer(inv -> {
            Function<SqlConnection, Uni<Object>> fn = inv.getArgument(0);
            return fn.apply(conn);
        });
        when(conn.preparedQuery(anyString())).thenReturn(query);
        when(query.execute(any(Tuple.class))).thenAnswer(inv -> queryResultByAttempt.apply(singleAttempts.incrementAndGet()));
        when(query.executeBatch(anyList())).thenAnswer(inv -> queryResultByAttempt.apply(batchAttempts.incrementAndGet()));

        Instance<Pool> poolInstance = mock(Instance.class);
        when(poolInstance.isResolvable()).thenReturn(true);
        when(poolInstance.get()).thenReturn(pool);

        SnapshotSqlAdapterRegistry registry = new SnapshotSqlAdapterRegistry(List.of(ORDER_ADAPTER));
        ReactiveSqlPersistenceProvider provider = new ReactiveSqlPersistenceProvider(
            poolInstance, registry, () -> "postgresql");

        PersistenceConfig cfg = new PersistenceConfig() {
            @Override
            public String duplicateKey() {
                return duplicateKeyPolicy;
            }

            @Override
            public Optional<String> providerClass() {
                return Optional.empty();
            }

            @Override
            public int vertxContextTimeoutSeconds() {
                return 30;
            }

            @Override
            public boolean batchEnabled() {
                return true;
            }

            @Override
            public int batchMaxSize() {
                return 8;
            }

            @Override
            public Optional<String> ordering() {
                return Optional.empty();
            }
        };

        Instance<PersistenceProvider<?>> providers = mock(Instance.class);
        when(providers.stream()).thenAnswer(ignored -> Stream.of(provider));
        PersistenceManager manager = new PersistenceManager();
        setField(manager, "providerInstance", providers);
        setField(manager, "persistenceConfig", cfg);
        var init = PersistenceManager.class.getDeclaredMethod("init");
        init.setAccessible(true);
        init.invoke(manager);

        PersistenceService<OrderSnapshot> service = new PersistenceService<>();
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
