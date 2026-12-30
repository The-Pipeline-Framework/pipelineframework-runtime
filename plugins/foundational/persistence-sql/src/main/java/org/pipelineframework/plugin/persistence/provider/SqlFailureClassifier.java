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

import java.lang.reflect.Method;
import java.lang.reflect.Modifier;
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

    private static final Set<String> TRANSIENT_SQL_STATES = Set.of(
        "25006", // read_only_sql_transaction (failover / demoted replica)
        "40001", // serialization_failure
        "40P01", // deadlock_detected
        "53300", // too_many_connections
        "53400", // configuration_limit_exceeded
        "57P01", // admin_shutdown
        "57P02", // crash_shutdown
        "57P03"  // cannot_connect_now
    );

    private SqlFailureClassifier() {
    }

    static PersistenceFailureKind classify(Throwable failure) {
        if (failure == null) {
            return PersistenceFailureKind.UNKNOWN;
        }
        ArrayDeque<Throwable> primaryPending = new ArrayDeque<>();
        ArrayDeque<Throwable> suppressedPending = new ArrayDeque<>();
        Set<Throwable> seen = Collections.newSetFromMap(new IdentityHashMap<>());
        primaryPending.add(failure);

        boolean matchedMysqlDuplicate = false;
        boolean matchedMysqlPrimary = false;
        boolean matchedStandardDuplicate = false;
        boolean matchedPrimaryExplicitTransient = false;
        boolean matchedSuppressedExplicitTransient = false;
        boolean matchedPrimaryPermanentSqlState = false;
        boolean matchedAnyPermanentSqlState = false;
        boolean matchedTransientMessage = false;

        while (!primaryPending.isEmpty() || !suppressedPending.isEmpty()) {
            boolean onPrimaryChain = !primaryPending.isEmpty();
            Throwable current = onPrimaryChain
                ? primaryPending.removeFirst()
                : suppressedPending.removeFirst();
            if (!seen.add(current)) {
                continue;
            }

            String sqlState = extractSqlState(current);
            if (isMysqlDuplicateThrowable(current)) {
                matchedMysqlDuplicate = true;
                if (identifiesMysqlPrimaryKey(current.getMessage())
                    || identifiesMysqlPrimaryKey(invokeStringGetter(current, "getErrorMessage"))) {
                    matchedMysqlPrimary = true;
                }
            } else if (isStandardDuplicateThrowable(current, sqlState)) {
                matchedStandardDuplicate = true;
            }
            if (isSqlStateBearingException(current) && isPermanentSqlState(sqlState)) {
                matchedAnyPermanentSqlState = true;
                if (onPrimaryChain) {
                    matchedPrimaryPermanentSqlState = true;
                }
            }
            if (isExplicitTransientSqlThrowable(current, sqlState)) {
                if (onPrimaryChain) {
                    matchedPrimaryExplicitTransient = true;
                } else {
                    matchedSuppressedExplicitTransient = true;
                }
            } else if (hasTransientErrorMessage(current, sqlState)) {
                matchedTransientMessage = true;
            }

            Throwable cause = current.getCause();
            if (cause != null) {
                if (onPrimaryChain) {
                    primaryPending.add(cause);
                } else {
                    suppressedPending.add(cause);
                }
            }
            for (Throwable suppressed : current.getSuppressed()) {
                if (suppressed != null) {
                    suppressedPending.add(suppressed);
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
        if (matchedPrimaryExplicitTransient) {
            return PersistenceFailureKind.TRANSIENT;
        }
        if (matchedPrimaryPermanentSqlState) {
            return PersistenceFailureKind.UNKNOWN;
        }
        if (matchedSuppressedExplicitTransient) {
            return PersistenceFailureKind.TRANSIENT;
        }
        if (matchedTransientMessage && !matchedAnyPermanentSqlState) {
            return PersistenceFailureKind.TRANSIENT;
        }
        return PersistenceFailureKind.UNKNOWN;
    }

    private static boolean isMysqlDuplicateThrowable(Throwable throwable) {
        if (throwable instanceof SQLException sqlException && sqlException.getErrorCode() == 1062) {
            return true;
        }
        if ("1062".equals(invokeStringGetter(throwable, "getErrorCode"))
            || "1062".equals(invokeStringGetter(throwable, "getCode"))) {
            return true;
        }
        return hasMysqlDuplicateEntryText(throwable.getMessage())
            || hasMysqlDuplicateEntryText(invokeStringGetter(throwable, "getErrorMessage"));
    }

    private static boolean hasMysqlDuplicateEntryText(String value) {
        if (value == null || value.isBlank()) {
            return false;
        }
        return value.toLowerCase(Locale.ROOT).contains("duplicate entry");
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

    private static boolean isStandardDuplicateThrowable(Throwable throwable, String sqlState) {
        if ("23505".equals(sqlState)) {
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

    private static boolean isExplicitTransientSqlThrowable(Throwable throwable, String sqlState) {
        if (throwable instanceof SQLTransientException
            || throwable instanceof io.smallrye.mutiny.TimeoutException
            || throwable instanceof java.util.concurrent.TimeoutException
            || isHierarchyInstanceOf(throwable, "io.vertx.sqlclient.ClosedConnectionException")) {
            return true;
        }
        if (isSqlStateBearingException(throwable) && !sqlState.isEmpty()) {
            if (isTransientSqlState(sqlState)) {
                return true;
            }
            if (isPermanentSqlState(sqlState)) {
                return false;
            }
        }
        if (isPgException(throwable)) {
            String pgMessage = throwable.getMessage();
            if (pgMessage == null || pgMessage.isBlank()) {
                pgMessage = invokeStringGetter(throwable, "getErrorMessage");
            }
            if (pgMessage != null) {
                String lowerPg = pgMessage.toLowerCase(Locale.ROOT);
                if (lowerPg.contains("terminating connection") || lowerPg.contains("connection lost")) {
                    return true;
                }
            }
        }
        String className = throwable.getClass().getName();
        if (className.equals("com.microsoft.sqlserver.jdbc.SQLServerException")) {
            String sqlServerMsg = throwable.getMessage();
            if (sqlServerMsg != null) {
                String lowerSs = sqlServerMsg.toLowerCase(Locale.ROOT);
                if (lowerSs.contains("connection timed out")
                    || lowerSs.contains("connection reset")
                    || lowerSs.contains("the connection is closed")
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
        return false;
    }

    private static boolean hasTransientErrorMessage(Throwable throwable, String sqlState) {
        if (isSqlStateBearingException(throwable) && isPermanentSqlState(sqlState)) {
            return false;
        }
        String msg = throwable.getMessage();
        if (msg == null) {
            return false;
        }
        String lower = msg.toLowerCase(Locale.ROOT);
        return lower.contains("connection refused")
            || lower.contains("connection closed")
            || lower.contains("timeout")
            || lower.contains("connection reset")
            || lower.contains("communications link failure");
    }

    private static boolean isSqlStateBearingException(Throwable throwable) {
        return throwable instanceof SQLException
            || isHierarchyInstanceOf(throwable, "io.vertx.sqlclient.DatabaseException")
            || isPgException(throwable);
    }

    private static boolean isPgException(Throwable throwable) {
        return isHierarchyInstanceOf(throwable, "io.vertx.pgclient.PgException")
            || isHierarchyInstanceOf(throwable, "org.postgresql.util.PSQLException");
    }

    private static boolean isHierarchyInstanceOf(Throwable throwable, String targetClassName) {
        for (Class<?> current = throwable.getClass(); current != null; current = current.getSuperclass()) {
            if (targetClassName.equals(current.getName())) {
                return true;
            }
        }
        return false;
    }

    private static String extractSqlState(Throwable throwable) {
        if (throwable instanceof SQLException sqlException) {
            return normalizeSqlState(sqlException.getSQLState());
        }
        String state = normalizeSqlState(invokeStringGetter(throwable, "getSqlState"));
        if (!state.isEmpty()) {
            return state;
        }
        state = normalizeSqlState(invokeStringGetter(throwable, "getSQLState"));
        if (!state.isEmpty()) {
            return state;
        }
        return normalizeSqlState(invokeStringGetter(throwable, "getCode"));
    }

    private static String normalizeSqlState(String value) {
        if (value == null) {
            return "";
        }
        String trimmed = value.trim();
        return trimmed.isEmpty() ? "" : trimmed.toUpperCase(Locale.ROOT);
    }

    private static boolean isTransientSqlState(String sqlState) {
        return !sqlState.isEmpty()
            && (sqlState.startsWith("08") || TRANSIENT_SQL_STATES.contains(sqlState));
    }

    private static boolean isPermanentSqlState(String sqlState) {
        return !sqlState.isEmpty()
            && (sqlState.startsWith("22")
                || sqlState.startsWith("23")
                || sqlState.startsWith("28")
                || sqlState.startsWith("42"));
    }

    private static String invokeStringGetter(Throwable throwable, String methodName) {
        Method method = findAccessibleNoArgMethod(throwable, methodName);
        if (method == null) {
            return "";
        }
        try {
            Object value = method.invoke(throwable);
            return value == null ? "" : value.toString();
        } catch (ReflectiveOperationException ignored) {
            return "";
        }
    }

    private static Method findAccessibleNoArgMethod(Throwable throwable, String methodName) {
        Class<?> startType = throwable.getClass();
        Method direct;
        try {
            direct = startType.getMethod(methodName);
        } catch (NoSuchMethodException ignored) {
            return null;
        }
        if (Modifier.isStatic(direct.getModifiers())) {
            return null;
        }
        if (Modifier.isPublic(direct.getModifiers())
            && Modifier.isPublic(direct.getDeclaringClass().getModifiers())
            && direct.canAccess(throwable)) {
            return direct;
        }
        ArrayDeque<Class<?>> queue = new ArrayDeque<>();
        Set<Class<?>> visited = Collections.newSetFromMap(new IdentityHashMap<>());
        queue.add(startType);
        while (!queue.isEmpty()) {
            Class<?> current = queue.removeFirst();
            if (!visited.add(current)) {
                continue;
            }
            if (Modifier.isPublic(current.getModifiers())) {
                try {
                    Method candidate = current.getDeclaredMethod(methodName);
                    if (Modifier.isPublic(candidate.getModifiers())
                        && !Modifier.isStatic(candidate.getModifiers())
                        && candidate.canAccess(throwable)) {
                        return candidate;
                    }
                } catch (NoSuchMethodException ignored) {
                    // Continue searching public superclasses/interfaces.
                }
            }
            Class<?> superclass = current.getSuperclass();
            if (superclass != null) {
                queue.add(superclass);
            }
            Collections.addAll(queue, current.getInterfaces());
        }
        return direct.canAccess(throwable) ? direct : null;
    }
}
