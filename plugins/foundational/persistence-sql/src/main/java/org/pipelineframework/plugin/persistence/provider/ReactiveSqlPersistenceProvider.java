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

import java.util.List;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.inject.Instance;
import jakarta.inject.Inject;

import io.quarkus.arc.Unremovable;
import io.smallrye.mutiny.Uni;
import org.pipelineframework.annotation.ParallelismHint;
import org.pipelineframework.parallelism.OrderingRequirement;
import org.pipelineframework.parallelism.ThreadSafety;
import org.pipelineframework.persistence.PersistenceFailureKind;
import org.pipelineframework.persistence.PersistenceProvider;
import org.pipelineframework.persistence.sql.SnapshotSqlAdapter;
import org.pipelineframework.persistence.sql.SqlDialect;
import org.pipelineframework.persistence.sql.SqlDialects;
import org.pipelineframework.persistence.sql.SqlTableSpec;

/**
 * Default zero-ORM reactive SQL {@link PersistenceProvider} backed by Vert.x Mutiny SQL Pool
 * and compile-time-generated {@link SnapshotSqlAdapter} beans (ADR-0100).
 */
@ApplicationScoped
@Unremovable
@ParallelismHint(ordering = OrderingRequirement.RELAXED, threadSafety = ThreadSafety.SAFE)
public class ReactiveSqlPersistenceProvider implements PersistenceProvider<Object> {

    private record CompiledStatements(
        String insertSql,
        Optional<String> insertIgnoreSql,
        String upsertSql
    ) {
    }

    private Object poolInstanceOverride;

    @Inject
    SnapshotSqlAdapterRegistry adapterRegistry;

    @Inject
    SqlPersistenceConfig sqlConfig;

    private final ConcurrentMap<SqlTableSpec, CompiledStatements> statementCache = new ConcurrentHashMap<>();

    public ReactiveSqlPersistenceProvider() {
    }

    ReactiveSqlPersistenceProvider(
        Instance<?> poolInstance,
        SnapshotSqlAdapterRegistry adapterRegistry,
        SqlPersistenceConfig sqlConfig
    ) {
        this.poolInstanceOverride = poolInstance;
        this.adapterRegistry = adapterRegistry;
        this.sqlConfig = sqlConfig;
    }

    @Override
    public Class<Object> type() {
        return Object.class;
    }

    @Override
    public boolean supports(Object entity) {
        return entity != null
            && VertxSqlPoolSupport.isPoolAvailable(poolInstanceOverride)
            && adapterRegistry != null
            && adapterRegistry.findFor(entity).isPresent();
    }

    @Override
    public boolean supportsBatch() {
        return true;
    }

    @Override
    public boolean supportsNativeIgnore() {
        return resolveDialect().supportsPrimaryKeyTargetedIgnore();
    }

    @Override
    public boolean supportsNativeUpsert() {
        return resolveDialect().supportsPrimaryKeyTargetedUpsert();
    }

    @Override
    public ThreadSafety threadSafety() {
        return ThreadSafety.SAFE;
    }

    @Override
    public boolean isBlocking() {
        return false;
    }

    @Override
    public PersistenceFailureKind classifyFailure(Throwable failure) {
        return SqlFailureClassifier.classify(failure);
    }

    @Override
    public Uni<Object> persist(Object entity) {
        if (entity == null) {
            return Uni.createFrom().failure(new IllegalArgumentException("Cannot persist a null entity"));
        }
        return executeSingle(entity, WriteMode.INSERT);
    }

    @Override
    public Uni<Object> persistIgnore(Object entity) {
        if (entity == null) {
            return Uni.createFrom().failure(new IllegalArgumentException("Cannot persist a null entity"));
        }
        return executeSingle(entity, WriteMode.IGNORE);
    }

    @Override
    public Uni<Object> persistOrUpdate(Object entity) {
        if (entity == null) {
            return Uni.createFrom().failure(new IllegalArgumentException("Cannot persist or update a null entity"));
        }
        return executeSingle(entity, WriteMode.UPSERT);
    }

    @Override
    public Uni<List<Object>> persistBatch(List<Object> entities) {
        return executeBatch(entities, WriteMode.INSERT);
    }

    @Override
    public Uni<List<Object>> persistBatchIgnore(List<Object> entities) {
        return executeBatch(entities, WriteMode.IGNORE);
    }

    @Override
    public Uni<List<Object>> persistOrUpdateBatch(List<Object> entities) {
        return executeBatch(entities, WriteMode.UPSERT);
    }

    private enum WriteMode {
        INSERT,
        IGNORE,
        UPSERT
    }

    private Uni<Object> executeSingle(Object entity, WriteMode mode) {
        return Uni.createFrom().deferred(() -> {
            SnapshotSqlAdapter<Object> adapter = requireAdapter(entity);
            String sql = selectSql(adapter.tableSpec(), mode);
            return VertxSqlPoolSupport.executeSingle(poolInstanceOverride, adapter, sql, entity);
        });
    }

    private Uni<List<Object>> executeBatch(List<Object> entities, WriteMode mode) {
        if (entities == null) {
            return Uni.createFrom().failure(new IllegalArgumentException("Cannot persist a null entity batch"));
        }
        if (entities.isEmpty()) {
            return Uni.createFrom().item(List.of());
        }
        List<Object> batch;
        try {
            batch = List.copyOf(entities);
        } catch (NullPointerException e) {
            return Uni.createFrom().failure(
                new IllegalArgumentException("Cannot persist a batch containing null entities", e));
        }
        if (batch.size() == 1) {
            return executeSingle(batch.getFirst(), mode).onItem().transform(List::of);
        }
        return Uni.createFrom().deferred(() -> {
            SnapshotSqlAdapter<Object> firstAdapter = requireAdapter(batch.getFirst());
            for (int i = 1; i < batch.size(); i++) {
                SnapshotSqlAdapter<Object> next = requireAdapter(batch.get(i));
                if (next != firstAdapter) {
                    return Uni.createFrom().failure(new IllegalArgumentException(
                        "Homogeneous SQL batch required; mixed types "
                            + firstAdapter.type().getName() + " and " + next.type().getName()));
                }
            }
            String sql = selectSql(firstAdapter.tableSpec(), mode);
            return VertxSqlPoolSupport.executeBatch(poolInstanceOverride, firstAdapter, sql, batch);
        });
    }

    private String selectSql(SqlTableSpec tableSpec, WriteMode mode) {
        CompiledStatements compiled = statementCache.computeIfAbsent(tableSpec, spec -> {
            SqlDialect dialect = resolveDialect();
            boolean positional = dialect == SqlDialects.POSTGRESQL;
            return new CompiledStatements(
                dialect.insertSql(spec, positional),
                dialect.insertIgnoreSql(spec, positional),
                dialect.upsertSql(spec, positional));
        });
        return switch (mode) {
            case INSERT -> compiled.insertSql();
            case IGNORE -> compiled.insertIgnoreSql().orElse(compiled.insertSql());
            case UPSERT -> compiled.upsertSql();
        };
    }

    private SqlDialect resolveDialect() {
        String name = sqlConfig != null && sqlConfig.dialect() != null && !sqlConfig.dialect().isBlank()
            ? sqlConfig.dialect()
            : "postgresql";
        return SqlDialects.forName(name);
    }

    private SnapshotSqlAdapter<Object> requireAdapter(Object entity) {
        if (adapterRegistry == null) {
            throw new IllegalStateException("SnapshotSqlAdapterRegistry is not available");
        }
        return adapterRegistry.requireFor(entity);
    }
}
