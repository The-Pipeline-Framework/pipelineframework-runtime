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
import java.sql.SQLTransientException;

import org.junit.jupiter.api.Test;
import org.pipelineframework.persistence.PersistenceFailureKind;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class SqlPersistenceConfigurationGuardTest {

    @Test
    void rejectsUnknownSqlDialectAtStartup() {
        SqlPersistenceConfigurationGuard guard = new SqlPersistenceConfigurationGuard();
        guard.sqlConfig = () -> "oracle-unknown";

        IllegalStateException failure = assertThrows(IllegalStateException.class, guard::validate);
        assertTrue(failure.getMessage().contains("oracle-unknown"));

        guard.sqlConfig = () -> "postgresql";
        guard.validate();
    }

    @Test
    void readOnlyHostSkipsSqlDialectValidationAtStartup() {
        SqlPersistenceConfigurationGuard guard = new SqlPersistenceConfigurationGuard();
        guard.readOnlyHost = true;
        guard.sqlConfig = () -> "oracle-unknown";

        guard.validate();
    }

    @Test
    void classifiesSqlDuplicateKeyAndTransientFailuresAccurately() {
        assertEquals(
            PersistenceFailureKind.PRIMARY_KEY_DUPLICATE,
            SqlFailureClassifier.classify(new SQLException("Duplicate entry '42' for key 'orders.PRIMARY'", "23000", 1062)));
        assertEquals(
            PersistenceFailureKind.SECONDARY_UNIQUE_VIOLATION,
            SqlFailureClassifier.classify(new SQLException("Duplicate entry 'a@b.c' for key 'orders.uk_email'", "23000", 1062)));
        assertEquals(
            PersistenceFailureKind.PRIMARY_KEY_DUPLICATE,
            SqlFailureClassifier.classify(new SQLException("duplicate key value violates unique constraint", "23505")));
        assertEquals(
            PersistenceFailureKind.TRANSIENT,
            SqlFailureClassifier.classify(new SQLTransientException("connection refused")));
        assertEquals(
            PersistenceFailureKind.UNKNOWN,
            SqlFailureClassifier.classify(new SQLException("foreign key constraint violation", "23000")));
    }
}
