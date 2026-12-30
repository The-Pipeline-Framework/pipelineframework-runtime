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

import java.sql.SQLException;
import java.util.List;
import java.util.Optional;

import io.smallrye.mutiny.TimeoutException;
import io.smallrye.mutiny.Uni;
import io.smallrye.mutiny.helpers.test.UniAssertSubscriber;
import org.junit.jupiter.api.Test;
import org.pipelineframework.domain.CrossPackageSqlExceptions;
import org.pipelineframework.persistence.PersistenceFailureKind;
import org.pipelineframework.step.NonRetryableException;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class PersistenceServiceTransientFallbackTest {

    static final class TestEntity {
    }

    @Test
    void fallbackTransientClassifierRecognizesFailoverSqlStatesAndSuppressedCycles() {
        PersistenceService<TestEntity> service = new PersistenceService<>();

        for (String sqlState : List.of("08006", "25006", "40001", "40P01", "53300", "53400", "57P01", "57P02", "57P03")) {
            assertTrue(service.isTransientDbError(new SQLException("transient failure", sqlState)),
                "Expected transient for SQLSTATE " + sqlState);
        }

        RuntimeException cycleA = new RuntimeException("cycle A");
        RuntimeException cycleB = new RuntimeException("cycle B", cycleA);
        cycleA.initCause(cycleB);
        assertFalse(service.isTransientDbError(cycleA));

        RuntimeException holder = new RuntimeException("wrapper");
        holder.addSuppressed(cycleA);
        holder.addSuppressed(new SQLException("admin shutdown", " 57p01 "));
        assertTrue(service.isTransientDbError(holder));
    }

    @Test
    void fallbackClassifierProtectsDuplicateKeysAndPermanentSqlStatesWithSuppressedFailures() {
        PersistenceService<TestEntity> service = new PersistenceService<>();

        SQLException dupWithTimeout = new SQLException(
            "duplicate key value violates unique constraint \"uk_timeout\"", "23505");
        dupWithTimeout.addSuppressed(new TimeoutException());
        assertFalse(service.isTransientDbError(dupWithTimeout));

        SQLException mysqlDup = new SQLException(
            "Doppelter Eintrag 'x' for key 'orders.uk_email'", "23000", 1062);
        mysqlDup.addSuppressed(new SQLException("connection reset", "08006"));
        mysqlDup.addSuppressed(new TimeoutException());
        assertFalse(service.isTransientDbError(mysqlDup));

        SQLException columnTimeout = new SQLException("column \"timeout\" does not exist", "42703");
        assertFalse(service.isTransientDbError(columnTimeout));
        assertFalse(service.isTransientDbError(new RuntimeException("timeout", columnTimeout)));

        SQLException syntaxWithSuppressed08006 = new SQLException("syntax error", "42601");
        syntaxWithSuppressed08006.addSuppressed(new SQLException("rollback connection reset", "08006"));
        assertFalse(service.isTransientDbError(syntaxWithSuppressed08006));

        for (String code : List.of(
            "23503", "23502", "23514", "25P02", "42601", "42P01", "42501", "22P02", "28P01", "53100", "53200", "57014")) {
            assertFalse(service.isTransientDbError(new SQLException("statement failed", code)),
                "Expected non-transient for SQLSTATE " + code);
        }

        assertTrue(service.isTransientDbError(new SQLException("canceling statement due to statement timeout", "57014")));
    }

    @Test
    void reflectionResolvesPublicSuperclassGettersForCrossPackageNonPublicSubclasses() {
        PersistenceService<TestEntity> service = new PersistenceService<>();

        RuntimeException nonPublicSqlState23505 =
            CrossPackageSqlExceptions.nonPublicSqlStateException("timeout in constraint name", " 23505 ");
        assertFalse(service.isTransientDbError(nonPublicSqlState23505));

        RuntimeException nonPublicCode23505 =
            CrossPackageSqlExceptions.nonPublicCodeException("timeout in constraint name", "23505");
        assertFalse(service.isTransientDbError(nonPublicCode23505));

        RuntimeException nonPublicCode1062 =
            CrossPackageSqlExceptions.nonPublicCodeException("timeout in key name", "1062");
        assertFalse(service.isTransientDbError(nonPublicCode1062));
    }

    @Test
    void processUsesFallbackWhenProviderReturnsUnknownAndDoesNotLetSuppressedTimeoutOverridePermanent() {
        PersistenceManager manager = mock(PersistenceManager.class);
        when(manager.classifyFailure(any(), any())).thenReturn(PersistenceFailureKind.UNKNOWN);

        PersistenceService<TestEntity> service = new PersistenceService<>();
        service.persistenceManager = manager;
        service.config = mock(PersistenceConfig.class);
        when(service.config.duplicateKey()).thenReturn("fail");
        when(service.config.providerClass()).thenReturn(Optional.empty());
        when(service.config.vertxContextTimeoutSeconds()).thenReturn(30);

        TestEntity entity = new TestEntity();

        SQLException failover = new SQLException("read-only transaction", "25006");
        when(manager.persist(entity)).thenReturn(Uni.createFrom().failure(failover));
        UniAssertSubscriber<TestEntity> transientSub = service.process(entity)
            .subscribe().withSubscriber(UniAssertSubscriber.create());
        transientSub.awaitFailure();
        assertSame(failover, transientSub.getFailure());

        SQLException columnTimeout = new SQLException("column \"timeout\" does not exist", "42703");
        when(manager.persist(entity)).thenReturn(Uni.createFrom().failure(columnTimeout));
        UniAssertSubscriber<TestEntity> permanentSub = service.process(entity)
            .subscribe().withSubscriber(UniAssertSubscriber.create());
        permanentSub.awaitFailure();
        assertTrue(permanentSub.getFailure() instanceof NonRetryableException);
        assertSame(columnTimeout, permanentSub.getFailure().getCause());

        SQLException dupWithSuppressedTimeout = new SQLException("duplicate key", "23505");
        dupWithSuppressedTimeout.addSuppressed(new TimeoutException());
        when(manager.persist(entity)).thenReturn(Uni.createFrom().failure(dupWithSuppressedTimeout));
        UniAssertSubscriber<TestEntity> dupSub = service.process(entity)
            .subscribe().withSubscriber(UniAssertSubscriber.create());
        dupSub.awaitFailure();
        assertTrue(dupSub.getFailure() instanceof NonRetryableException);
        assertSame(dupWithSuppressedTimeout, dupSub.getFailure().getCause());

        SQLException dupWithTimeoutCause = new SQLException(
            "duplicate key", "23505", new java.util.concurrent.TimeoutException());
        when(manager.persist(entity)).thenReturn(Uni.createFrom().failure(dupWithTimeoutCause));
        UniAssertSubscriber<TestEntity> dupCauseSub = service.process(entity)
            .subscribe().withSubscriber(UniAssertSubscriber.create());
        dupCauseSub.awaitFailure();
        assertTrue(dupCauseSub.getFailure() instanceof NonRetryableException);
        assertSame(dupWithTimeoutCause, dupCauseSub.getFailure().getCause());

        RuntimeException sqlStatePreferredOverCode = new RuntimeException("timeout in key") {
            @SuppressWarnings("unused")
            public String getSQLState() {
                return "23505";
            }

            @SuppressWarnings("unused")
            public String getCode() {
                return "999";
            }
        };
        assertFalse(service.isTransientDbError(sqlStatePreferredOverCode));
        when(manager.persist(entity)).thenReturn(Uni.createFrom().failure(sqlStatePreferredOverCode));
        UniAssertSubscriber<TestEntity> sqlStateSub = service.process(entity)
            .subscribe().withSubscriber(UniAssertSubscriber.create());
        sqlStateSub.awaitFailure();
        assertTrue(sqlStateSub.getFailure() instanceof NonRetryableException);
        assertSame(sqlStatePreferredOverCode, sqlStateSub.getFailure().getCause());
    }
}
