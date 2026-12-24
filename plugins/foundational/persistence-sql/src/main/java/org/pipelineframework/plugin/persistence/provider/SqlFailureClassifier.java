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
import java.util.ArrayDeque;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.Locale;
import java.util.Set;

import org.pipelineframework.persistence.PersistenceFailureKind;

/**
 * Authoritative SQL driver failure classifier shared by {@link ReactiveSqlPersistenceProvider}
 * and {@link JdbcSqlPersistenceProvider}.
 */
final class SqlFailureClassifier {

    private SqlFailureClassifier() {
    }

    static PersistenceFailureKind classify(Throwable failure) {
        if (failure == null) {
            return PersistenceFailureKind.UNKNOWN;
        }
        ArrayDeque<Throwable> pending = new ArrayDeque<>();
        Set<Throwable> seen = Collections.newSetFromMap(new IdentityHashMap<>());
        pending.add(failure);

        boolean matchedMysqlDuplicate = false;
        boolean matchedMysqlPrimary = false;
        boolean matchedStandardDuplicate = false;
        boolean matchedTransient = false;

        while (!pending.isEmpty()) {
            Throwable current = pending.removeFirst();
            if (!seen.add(current)) {
                continue;
            }
            if (isMysqlDuplicateThrowable(current)) {
                matchedMysqlDuplicate = true;
                if (identifiesMysqlPrimaryKey(current.getMessage())
                    || identifiesMysqlPrimaryKey(invokeStringGetter(current, "getErrorMessage"))) {
                    matchedMysqlPrimary = true;
                }
            } else if (isStandardDuplicateThrowable(current)) {
                matchedStandardDuplicate = true;
            }
            if (isTransientSqlThrowable(current)) {
                matchedTransient = true;
            }
            Throwable cause = current.getCause();
            if (cause != null) {
                pending.add(cause);
            }
            for (Throwable suppressed : current.getSuppressed()) {
                if (suppressed != null) {
                    pending.add(suppressed);
                }
            }
        }

        if (matchedMysqlDuplicate) {
            return matchedMysqlPrimary
                ? PersistenceFailureKind.PRIMARY_KEY_DUPLICATE
                : PersistenceFailureKind.SECONDARY_UNIQUE_VIOLATION;
        }
        if (matchedStandardDuplicate) {
            return PersistenceFailureKind.PRIMARY_KEY_DUPLICATE;
        }
        if (matchedTransient) {
            return PersistenceFailureKind.TRANSIENT;
        }
        return PersistenceFailureKind.UNKNOWN;
    }

    private static boolean isMysqlDuplicateThrowable(Throwable throwable) {
        if (throwable instanceof SQLException sqlException && sqlException.getErrorCode() == 1062) {
            return true;
        }
        String errorCode = invokeStringGetter(throwable, "getErrorCode");
        if ("1062".equals(errorCode)) {
            return true;
        }
        String code = invokeStringGetter(throwable, "getCode");
        if ("1062".equals(code)) {
            return true;
        }
        String message = throwable.getMessage();
        return message != null && message.toLowerCase(Locale.ROOT).contains("duplicate entry");
    }

    private static boolean identifiesMysqlPrimaryKey(String value) {
        if (value == null || value.isBlank()) {
            return false;
        }
        int quotedTokenCount = 0;
        String lastToken = null;
        int i = 0;
        int len = value.length();
        while (i < len) {
            if (value.charAt(i) == '\'') {
                int end = value.indexOf('\'', i + 1);
                if (end < 0) {
                    break;
                }
                quotedTokenCount++;
                lastToken = value.substring(i + 1, end).trim();
                i = end + 1;
            } else {
                i++;
            }
        }
        if (quotedTokenCount < 2 || lastToken == null || lastToken.isEmpty()) {
            return false;
        }
        String lowerKey = lastToken.toLowerCase(Locale.ROOT);
        return lowerKey.equals("primary") || lowerKey.endsWith(".primary");
    }

    private static boolean isStandardDuplicateThrowable(Throwable throwable) {
        if (throwable instanceof SQLException sqlException && "23505".equals(sqlException.getSQLState())) {
            return true;
        }
        if ("23505".equals(invokeStringGetter(throwable, "getSQLState"))
            || "23505".equals(invokeStringGetter(throwable, "getSqlState"))
            || "23505".equals(invokeStringGetter(throwable, "getCode"))) {
            return true;
        }
        return hasDuplicateKeyText(throwable.getMessage())
            || hasDuplicateKeyText(invokeStringGetter(throwable, "getErrorMessage"))
            || hasDuplicateKeyText(invokeStringGetter(throwable, "getConstraint"));
    }

    private static boolean hasDuplicateKeyText(String value) {
        if (value == null || value.isBlank()) {
            return false;
        }
        String lower = value.toLowerCase(Locale.ROOT);
        return lower.contains("duplicate key") || lower.contains("unique constraint");
    }

    private static boolean isTransientSqlThrowable(Throwable throwable) {
        if (throwable instanceof SQLTransientException
            || throwable instanceof io.smallrye.mutiny.TimeoutException
            || throwable instanceof java.util.concurrent.TimeoutException) {
            return true;
        }
        String className = throwable.getClass().getName();
        if (className.equals("org.postgresql.util.PSQLException")) {
            String sqlState = invokeStringGetter(throwable, "getSQLState");
            if (sqlState.startsWith("08")) {
                return true;
            }
            String pgMessage = throwable.getMessage();
            if (pgMessage != null) {
                String lowerPg = pgMessage.toLowerCase(Locale.ROOT);
                if (lowerPg.contains("terminating connection") || lowerPg.contains("connection lost")) {
                    return true;
                }
            }
        }
        if (className.equals("com.microsoft.sqlserver.jdbc.SQLServerException")) {
            String sqlServerMsg = throwable.getMessage();
            if (sqlServerMsg != null) {
                String lowerSs = sqlServerMsg.toLowerCase(Locale.ROOT);
                if (lowerSs.contains("the connection is closed")
                    || lowerSs.contains("tcp provider")
                    || lowerSs.contains("connection was terminated")) {
                    return true;
                }
            }
        }
        if (className.startsWith("org.hibernate.")
            && (className.contains("Transient")
                || className.contains("JDBCConnectionException")
                || className.contains("Timeout"))) {
            return true;
        }
        if (className.startsWith("com.mysql.cj.exceptions.")
            && (className.contains("CommunicationsException")
                || className.contains("ConnectionException")
                || className.contains("MySQLTimeoutException")
                || className.contains("SSLException"))) {
            return true;
        }
        if (className.startsWith("oracle.jdbc")
            && (className.contains("OracleConnection") || className.contains("SQLRecoverableException"))) {
            return true;
        }
        String msg = throwable.getMessage();
        if (msg != null) {
            String lower = msg.toLowerCase(Locale.ROOT);
            if (lower.contains("connection refused")
                || lower.contains("connection closed")
                || lower.contains("timeout")
                || lower.contains("connection reset")
                || lower.contains("communications link failure")) {
                return true;
            }
        }
        return false;
    }

    private static String invokeStringGetter(Throwable throwable, String methodName) {
        try {
            var method = throwable.getClass().getMethod(methodName);
            Object value = method.invoke(throwable);
            return value == null ? "" : value.toString();
        } catch (ReflectiveOperationException ignored) {
            return "";
        }
    }
}
