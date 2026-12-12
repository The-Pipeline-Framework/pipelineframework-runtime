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

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import jakarta.enterprise.inject.Instance;

import io.quarkus.arc.Arc;
import io.quarkus.arc.ArcContainer;
import io.quarkus.arc.ClientProxy;
import io.quarkus.arc.InactiveBeanException;
import io.quarkus.arc.InstanceHandle;
import io.smallrye.mutiny.Uni;
import io.vertx.mutiny.sqlclient.Pool;
import io.vertx.mutiny.sqlclient.Tuple;
import org.jboss.logging.Logger;
import org.pipelineframework.persistence.sql.SnapshotSqlAdapter;
import org.pipelineframework.persistence.sql.SqlColumnType;
import org.pipelineframework.persistence.sql.SqlDialect;
import org.pipelineframework.persistence.sql.SqlParameterSink;

/**
 * Isolates optional {@code io.vertx.mutiny.sqlclient.*} references so JDBC-only applications
 * (such as H2 or JDBC PostgreSQL deployments without {@code quarkus-reactive-pg-client}) never load
 * Vert.x SQL client types during ArC bean metadata initialization.
 */
final class VertxSqlPoolSupport {

    private static final Logger LOG = Logger.getLogger(VertxSqlPoolSupport.class);

    private VertxSqlPoolSupport() {
    }

    static boolean isClientOnClasspath() {
        try {
            Class.forName(
                "io.vertx.mutiny.sqlclient.Pool",
                false,
                VertxSqlPoolSupport.class.getClassLoader());
            return true;
        } catch (ClassNotFoundException | LinkageError e) {
            return false;
        }
    }

    static boolean isPoolAvailable(Object poolInstanceOverride) {
        if (!isClientOnClasspath()) {
            return false;
        }
        return PoolOperations.resolvePool(poolInstanceOverride) != null;
    }

    static Uni<Object> executeSingle(
        Object poolInstanceOverride,
        SnapshotSqlAdapter<Object> adapter,
        String sql,
        Object entity
    ) {
        if (!isClientOnClasspath()) {
            return Uni.createFrom().failure(noPoolError());
        }
        return PoolOperations.executeSingle(poolInstanceOverride, adapter, sql, entity);
    }

    static Uni<List<Object>> executeBatch(
        Object poolInstanceOverride,
        SnapshotSqlAdapter<Object> adapter,
        String sql,
        List<Object> batch
    ) {
        if (!isClientOnClasspath()) {
            return Uni.createFrom().failure(noPoolError());
        }
        return PoolOperations.executeBatch(poolInstanceOverride, adapter, sql, batch);
    }

    static boolean applyDdlIfPoolActive(
        Object poolInstanceOverride,
        List<SnapshotSqlAdapter<?>> adapters,
        SqlDialect dialect,
        int timeoutSeconds
    ) {
        if (!isClientOnClasspath()) {
            return false;
        }
        return PoolOperations.applyDdlIfPoolActive(poolInstanceOverride, adapters, dialect, timeoutSeconds);
    }

    private static IllegalStateException noPoolError() {
        return new IllegalStateException(
            "No reactive Vert.x SQL Pool available for ReactiveSqlPersistenceProvider. "
                + "Configure quarkus.datasource.reactive.url or select JdbcSqlPersistenceProvider.");
    }

    private static final class PoolOperations {

        private PoolOperations() {
        }

        @SuppressWarnings("unchecked")
        static Pool resolvePool(Object poolInstanceOverride) {
            if (poolInstanceOverride instanceof Instance<?> rawInstance) {
                if (!rawInstance.isResolvable()) {
                    return null;
                }
                try {
                    Object value = rawInstance.get();
                    if (!(value instanceof Pool pool)) {
                        return null;
                    }
                    ClientProxy.unwrap(pool);
                    return pool;
                } catch (InactiveBeanException | IllegalStateException e) {
                    return null;
                }
            }
            ArcContainer container = Arc.container();
            if (container == null) {
                return null;
            }
            try {
                InstanceHandle<Pool> handle = container.instance(Pool.class);
                if (handle == null || !handle.isAvailable()) {
                    return null;
                }
                Pool pool = handle.get();
                if (pool == null) {
                    return null;
                }
                ClientProxy.unwrap(pool);
                return pool;
            } catch (InactiveBeanException | IllegalStateException e) {
                return null;
            }
        }

        static Uni<Object> executeSingle(
            Object poolInstanceOverride,
            SnapshotSqlAdapter<Object> adapter,
            String sql,
            Object entity
        ) {
            Pool pool = resolvePool(poolInstanceOverride);
            if (pool == null) {
                return Uni.createFrom().failure(noPoolError());
            }
            Tuple tuple = bindTuple(adapter, entity);
            return pool.withTransaction(conn -> conn.preparedQuery(sql).execute(tuple).replaceWith(entity));
        }

        static Uni<List<Object>> executeBatch(
            Object poolInstanceOverride,
            SnapshotSqlAdapter<Object> adapter,
            String sql,
            List<Object> batch
        ) {
            Pool pool = resolvePool(poolInstanceOverride);
            if (pool == null) {
                return Uni.createFrom().failure(noPoolError());
            }
            List<Tuple> tuples = new ArrayList<>(batch.size());
            for (Object item : batch) {
                tuples.add(bindTuple(adapter, item));
            }
            return pool.withTransaction(conn -> conn.preparedQuery(sql).executeBatch(tuples).replaceWith(batch));
        }

        static boolean applyDdlIfPoolActive(
            Object poolInstanceOverride,
            List<SnapshotSqlAdapter<?>> adapters,
            SqlDialect dialect,
            int timeoutSeconds
        ) {
            Pool pool = resolvePool(poolInstanceOverride);
            if (pool == null) {
                return false;
            }
            int effectiveTimeout = Math.max(timeoutSeconds, 5);
            for (SnapshotSqlAdapter<?> adapter : adapters) {
                String ddl = dialect.createTableDdl(adapter.tableSpec());
                LOG.infof("Applying auto-create DDL for table '%s' (%s)", adapter.tableSpec().tableName(), dialect.name());
                pool.query(ddl).execute().await().atMost(Duration.ofSeconds(effectiveTimeout));
            }
            return true;
        }

        private static Tuple bindTuple(SnapshotSqlAdapter<Object> adapter, Object entity) {
            Tuple tuple = Tuple.tuple();
            adapter.bind(entity, new VertxTupleParameterSink(tuple));
            return tuple;
        }

        private static final class VertxTupleParameterSink implements SqlParameterSink {
            private final Tuple tuple;

            private VertxTupleParameterSink(Tuple tuple) {
                this.tuple = Objects.requireNonNull(tuple, "tuple must not be null");
            }

            @Override
            public void addValue(Object value, SqlColumnType sqlType) {
                tuple.addValue(value);
            }

            @Override
            public void addNull(SqlColumnType sqlType) {
                tuple.addValue(null);
            }
        }
    }
}
