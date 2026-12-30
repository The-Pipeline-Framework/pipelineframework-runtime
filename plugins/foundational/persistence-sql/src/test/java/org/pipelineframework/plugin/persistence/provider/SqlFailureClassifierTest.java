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

import java.sql.SQLException;
import java.util.List;

import io.smallrye.mutiny.TimeoutException;
import io.vertx.pgclient.PgException;
import io.vertx.sqlclient.ClosedConnectionException;
import io.vertx.sqlclient.DatabaseException;
import org.junit.jupiter.api.Test;
import org.pipelineframework.persistence.PersistenceFailureKind;

import static org.junit.jupiter.api.Assertions.assertEquals;

class SqlFailureClassifierTest {

    private static final class Vertx4StyleDatabaseException extends DatabaseException {
        private final String legacyCode;

        Vertx4StyleDatabaseException(String message, String legacyCode) {
            super(message, 0, null);
            this.legacyCode = legacyCode;
        }

        @SuppressWarnings("unused")
        public String getCode() {
            return legacyCode;
        }
    }

    @Test
    void classifiesClosedConnectionSingletonAsTransient() {
        assertEquals(
            PersistenceFailureKind.TRANSIENT,
            SqlFailureClassifier.classify(ClosedConnectionException.INSTANCE));
        assertEquals(
            PersistenceFailureKind.TRANSIENT,
            SqlFailureClassifier.classify(new RuntimeException("wrapper", ClosedConnectionException.INSTANCE)));
    }

    @Test
    void classifiesReactivePgExceptionTransientAndFailoverSqlStates() {
        List<String> transientStates = List.of(
            "08000", "08003", "08006",
            "25006",
            "40001", "40P01",
            "53300", "53400",
            "57P01", "57P02", "57P03");

        for (String sqlState : transientStates) {
            PgException pgException = new PgException("failover or transient error", "FATAL", sqlState, null);
            assertEquals(
                PersistenceFailureKind.TRANSIENT,
                SqlFailureClassifier.classify(pgException),
                "Expected TRANSIENT for PgException SQLSTATE " + sqlState);

            SQLException jdbcException = new SQLException("jdbc error", sqlState);
            assertEquals(
                PersistenceFailureKind.TRANSIENT,
                SqlFailureClassifier.classify(jdbcException),
                "Expected TRANSIENT for SQLException SQLSTATE " + sqlState);
        }
    }

    @Test
    void extractsTrimmedUppercasedSqlStateAcrossVertx5Vertx4AndJdbc() {
        DatabaseException vertx5 = new DatabaseException("admin shutdown", 0, " 57p01 ") { };
        assertEquals(PersistenceFailureKind.TRANSIENT, SqlFailureClassifier.classify(vertx5));

        DatabaseException vertx4 = new Vertx4StyleDatabaseException("deadlock", " 40p01 ");
        assertEquals(PersistenceFailureKind.TRANSIENT, SqlFailureClassifier.classify(vertx4));

        DatabaseException blankState = new Vertx4StyleDatabaseException("generic error", "   ");
        assertEquals(PersistenceFailureKind.UNKNOWN, SqlFailureClassifier.classify(blankState));

        SQLException jdbcLowercase = new SQLException("read only", " 25006 ");
        assertEquals(PersistenceFailureKind.TRANSIENT, SqlFailureClassifier.classify(jdbcLowercase));
    }

    @Test
    void retainsPgMessageFallbackOnlyWhenSqlStateIsAbsentOrUnmatchedNonPermanent() {
        assertEquals(
            PersistenceFailureKind.TRANSIENT,
            SqlFailureClassifier.classify(new PgException("terminating connection due to administrator command", "FATAL", null, null)));
        assertEquals(
            PersistenceFailureKind.TRANSIENT,
            SqlFailureClassifier.classify(new PgException("connection lost during query", "FATAL", "XX000", null)));
        assertEquals(
            PersistenceFailureKind.UNKNOWN,
            SqlFailureClassifier.classify(new PgException("terminating connection", "ERROR", "42601", null)));
    }

    @Test
    void walksCauseAndSuppressedCycleSafely() {
        RuntimeException root = new RuntimeException("outer");
        RuntimeException middle = new RuntimeException("middle", root);
        root.initCause(middle);

        RuntimeException holder = new RuntimeException("holder");
        holder.addSuppressed(root);
        holder.addSuppressed(new PgException("too many connections", "FATAL", "53300", null));

        assertEquals(PersistenceFailureKind.TRANSIENT, SqlFailureClassifier.classify(holder));
        assertEquals(PersistenceFailureKind.UNKNOWN, SqlFailureClassifier.classify(root));
    }

    @Test
    void preservesDuplicatePrecedenceAndFalsePositiveProtection() {
        PgException dupWithTimeoutWord = new PgException(
            "duplicate key value violates unique constraint \"uk_timeout\"",
            "ERROR",
            "23505",
            null);
        dupWithTimeoutWord.addSuppressed(ClosedConnectionException.INSTANCE);
        dupWithTimeoutWord.addSuppressed(new TimeoutException());
        assertEquals(PersistenceFailureKind.PRIMARY_KEY_DUPLICATE, SqlFailureClassifier.classify(dupWithTimeoutWord));

        SQLException mysqlSecondaryWithTransient = new SQLException(
            "Duplicate entry 'a@b.c' for key 'orders.uk_timeout'", "23000", 1062);
        mysqlSecondaryWithTransient.addSuppressed(ClosedConnectionException.INSTANCE);
        mysqlSecondaryWithTransient.addSuppressed(new TimeoutException());
        assertEquals(
            PersistenceFailureKind.SECONDARY_UNIQUE_VIOLATION,
            SqlFailureClassifier.classify(mysqlSecondaryWithTransient));

        DatabaseException mysqlLocalizedDbException = new DatabaseException("Doppelter Eintrag", 1062, "23000") { };
        mysqlLocalizedDbException.addSuppressed(ClosedConnectionException.INSTANCE);
        assertEquals(
            PersistenceFailureKind.SECONDARY_UNIQUE_VIOLATION,
            SqlFailureClassifier.classify(mysqlLocalizedDbException));

        PgException columnTimeout = new PgException(
            "column \"timeout\" does not exist",
            "ERROR",
            "42703",
            null);
        assertEquals(PersistenceFailureKind.UNKNOWN, SqlFailureClassifier.classify(columnTimeout));
        assertEquals(
            PersistenceFailureKind.UNKNOWN,
            SqlFailureClassifier.classify(new RuntimeException("timeout", columnTimeout)));

        PgException syntaxWithRollback08006 = new PgException("syntax error", "ERROR", "42601", null);
        syntaxWithRollback08006.addSuppressed(new PgException("rollback connection lost", "FATAL", "08006", null));
        assertEquals(PersistenceFailureKind.UNKNOWN, SqlFailureClassifier.classify(syntaxWithRollback08006));

        PgException fkWithSuppressedClosed = new PgException("foreign key violation", "ERROR", "23503", null);
        fkWithSuppressedClosed.addSuppressed(ClosedConnectionException.INSTANCE);
        assertEquals(PersistenceFailureKind.UNKNOWN, SqlFailureClassifier.classify(fkWithSuppressedClosed));

        List<String> permanentCodes = List.of(
            "23503", "23502", "23514",
            "25P02",
            "42601", "42P01", "42501",
            "22P02", "28P01",
            "53100", "53200", "57014");
        for (String code : permanentCodes) {
            PgException permanent = new PgException("statement failed", "ERROR", code, null);
            assertEquals(
                PersistenceFailureKind.UNKNOWN,
                SqlFailureClassifier.classify(permanent),
                "Expected UNKNOWN for non-transient SQLSTATE " + code);
        }

        PgException statementTimeout = new PgException(
            "canceling statement due to statement timeout",
            "ERROR",
            "57014",
            null);
        assertEquals(PersistenceFailureKind.TRANSIENT, SqlFailureClassifier.classify(statementTimeout));
    }
}
