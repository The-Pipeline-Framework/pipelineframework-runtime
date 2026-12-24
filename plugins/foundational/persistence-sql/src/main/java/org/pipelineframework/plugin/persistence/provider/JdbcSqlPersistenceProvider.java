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

import java.math.BigDecimal;
import java.sql.Connection;
import java.sql.Date;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.sql.Types;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.OffsetDateTime;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import javax.sql.DataSource;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.inject.Instance;
import jakarta.inject.Inject;

import io.quarkus.arc.ClientProxy;
import io.quarkus.arc.InactiveBeanException;
import io.quarkus.arc.Unremovable;
import io.smallrye.mutiny.Uni;
import io.smallrye.mutiny.infrastructure.Infrastructure;
import io.vertx.core.Context;
import org.jboss.logging.Logger;
import org.pipelineframework.annotation.ParallelismHint;
import org.pipelineframework.parallelism.OrderingRequirement;
import org.pipelineframework.parallelism.ThreadSafety;
import org.pipelineframework.persistence.PersistenceFailureKind;
import org.pipelineframework.persistence.PersistenceProvider;
import org.pipelineframework.persistence.sql.SnapshotSqlAdapter;
import org.pipelineframework.persistence.sql.SqlColumnType;
import org.pipelineframework.persistence.sql.SqlDialect;
import org.pipelineframework.persistence.sql.SqlDialects;
import org.pipelineframework.persistence.sql.SqlParameterSink;
import org.pipelineframework.persistence.sql.SqlTableSpec;

/**
 * Portable zero-ORM JDBC SQL {@link PersistenceProvider} backed by {@link DataSource} and
 * {@link PreparedStatement#addBatch()} / {@link PreparedStatement#executeBatch()} inside one
 * explicit transaction per batch (ADR-0100).
 *
 * <p>Suitable for virtual threads, Spring foreign hosts, and portable JVM deployments.</p>
 */
@ApplicationScoped
@Unremovable
@ParallelismHint(ordering = OrderingRequirement.RELAXED, threadSafety = ThreadSafety.SAFE)
public class JdbcSqlPersistenceProvider implements PersistenceProvider<Object> {

    private static final Logger LOG = Logger.getLogger(JdbcSqlPersistenceProvider.class);

    private record CompiledStatements(
        String insertSql,
        Optional<String> insertIgnoreSql,
        String upsertSql
    ) {
    }

    @Inject
    Instance<DataSource> dataSourceInstance;

    @Inject
    SnapshotSqlAdapterRegistry adapterRegistry;

    @Inject
    SqlPersistenceConfig sqlConfig;

    private final ConcurrentMap<SqlTableSpec, CompiledStatements> statementCache = new ConcurrentHashMap<>();

    public JdbcSqlPersistenceProvider() {
    }

    public JdbcSqlPersistenceProvider(
        Instance<DataSource> dataSourceInstance,
        SnapshotSqlAdapterRegistry adapterRegistry,
        SqlPersistenceConfig sqlConfig
    ) {
        this.dataSourceInstance = dataSourceInstance;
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
            && isDataSourceAvailable()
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
        return true;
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
        return runJdbc(() -> executeJdbcBatch(List.of(entity), WriteMode.INSERT).getFirst());
    }

    @Override
    public Uni<Object> persistIgnore(Object entity) {
        if (entity == null) {
            return Uni.createFrom().failure(new IllegalArgumentException("Cannot persist a null entity"));
        }
        return runJdbc(() -> executeJdbcBatch(List.of(entity), WriteMode.IGNORE).getFirst());
    }

    @Override
    public Uni<Object> persistOrUpdate(Object entity) {
        if (entity == null) {
            return Uni.createFrom().failure(new IllegalArgumentException("Cannot persist or update a null entity"));
        }
        return runJdbc(() -> executeJdbcBatch(List.of(entity), WriteMode.UPSERT).getFirst());
    }

    @Override
    public Uni<List<Object>> persistBatch(List<Object> entities) {
        return executeBatchUni(entities, WriteMode.INSERT);
    }

    @Override
    public Uni<List<Object>> persistBatchIgnore(List<Object> entities) {
        return executeBatchUni(entities, WriteMode.IGNORE);
    }

    @Override
    public Uni<List<Object>> persistOrUpdateBatch(List<Object> entities) {
        return executeBatchUni(entities, WriteMode.UPSERT);
    }

    private enum WriteMode {
        INSERT,
        IGNORE,
        UPSERT
    }

    private Uni<List<Object>> executeBatchUni(List<Object> entities, WriteMode mode) {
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
        return runJdbc(() -> executeJdbcBatch(batch, mode));
    }

    private <R> Uni<R> runJdbc(java.util.function.Supplier<R> work) {
        return Uni.createFrom().deferred(() -> {
            Uni<R> uni = Uni.createFrom().item(work);
            return Context.isOnEventLoopThread()
                ? uni.runSubscriptionOn(Infrastructure.getDefaultWorkerPool())
                : uni;
        });
    }

    private List<Object> executeJdbcBatch(List<Object> batch, WriteMode mode) {
        DataSource ds = requireDataSource();
        SnapshotSqlAdapter<Object> adapter = requireAdapter(batch.getFirst());
        for (int i = 1; i < batch.size(); i++) {
            SnapshotSqlAdapter<Object> next = requireAdapter(batch.get(i));
            if (next != adapter) {
                throw new IllegalArgumentException(
                    "Homogeneous SQL batch required; mixed types "
                        + adapter.type().getName() + " and " + next.type().getName());
            }
        }
        String sql = selectSql(adapter.tableSpec(), mode);
        boolean committed = false;
        boolean rollbackFailed = false;
        try (Connection connection = ds.getConnection()) {
            boolean previousAutoCommit = connection.getAutoCommit();
            connection.setAutoCommit(false);
            try {
                try (PreparedStatement stmt = connection.prepareStatement(sql)) {
                    if (batch.size() == 1) {
                        bindStatement(stmt, adapter, batch.getFirst());
                        stmt.executeUpdate();
                    } else {
                        for (Object item : batch) {
                            bindStatement(stmt, adapter, item);
                            stmt.addBatch();
                        }
                        stmt.executeBatch();
                    }
                }
                connection.commit();
                committed = true;
                return batch;
            } catch (Throwable failure) {
                if (!committed) {
                    try {
                        connection.rollback();
                    } catch (SQLException suppressed) {
                        rollbackFailed = true;
                        failure.addSuppressed(suppressed);
                    }
                }
                if (failure instanceof RuntimeException runtime) {
                    throw runtime;
                }
                throw new IllegalStateException("JDBC batch persistence failed", failure);
            } finally {
                if (rollbackFailed) {
                    try {
                        connection.abort(Runnable::run);
                    } catch (SQLException | RuntimeException ignored) {
                        // Do not restore autoCommit after a failed rollback; abort/close discards the connection.
                    }
                } else {
                    try {
                        connection.setAutoCommit(previousAutoCommit);
                    } catch (SQLException ignored) {
                        // Best-effort autoCommit restoration before returning connection to pool.
                    }
                }
            }
        } catch (SQLException e) {
            if (committed) {
                LOG.warn("JDBC connection close failed after transaction commit; returning committed batch", e);
                return batch;
            }
            throw new IllegalStateException("Failed to execute JDBC persistence batch", e);
        }
    }

    private String selectSql(SqlTableSpec tableSpec, WriteMode mode) {
        CompiledStatements compiled = statementCache.computeIfAbsent(tableSpec, spec -> {
            SqlDialect dialect = resolveDialect();
            return new CompiledStatements(
                dialect.insertSql(spec, false),
                dialect.insertIgnoreSql(spec, false),
                dialect.upsertSql(spec, false));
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

    private boolean isDataSourceAvailable() {
        if (dataSourceInstance == null || !dataSourceInstance.isResolvable()) {
            return false;
        }
        try {
            DataSource ds = dataSourceInstance.get();
            if (ds == null) {
                return false;
            }
            ClientProxy.unwrap(ds);
            return true;
        } catch (InactiveBeanException | IllegalStateException e) {
            return false;
        }
    }

    private DataSource requireDataSource() {
        if (!isDataSourceAvailable()) {
            throw new IllegalStateException(
                "No JDBC DataSource available for JdbcSqlPersistenceProvider. "
                    + "Configure quarkus.datasource.jdbc.url or select ReactiveSqlPersistenceProvider.");
        }
        return dataSourceInstance.get();
    }

    private SnapshotSqlAdapter<Object> requireAdapter(Object entity) {
        if (adapterRegistry == null) {
            throw new IllegalStateException("SnapshotSqlAdapterRegistry is not available");
        }
        return adapterRegistry.requireFor(entity);
    }

    private static void bindStatement(
        PreparedStatement stmt,
        SnapshotSqlAdapter<Object> adapter,
        Object entity
    ) {
        adapter.bind(entity, new JdbcPreparedStatementParameterSink(stmt));
    }

    private static final class JdbcPreparedStatementParameterSink implements SqlParameterSink {
        private final PreparedStatement stmt;
        private int index = 1;

        private JdbcPreparedStatementParameterSink(PreparedStatement stmt) {
            this.stmt = Objects.requireNonNull(stmt, "stmt must not be null");
        }

        @Override
        public void addValue(Object value, SqlColumnType sqlType) {
            int pos = index++;
            try {
                if (value instanceof UUID uuid) {
                    stmt.setObject(pos, uuid);
                } else if (value instanceof BigDecimal bd) {
                    stmt.setBigDecimal(pos, bd);
                } else if (value instanceof OffsetDateTime odt) {
                    stmt.setObject(pos, odt);
                } else if (value instanceof LocalDateTime ldt) {
                    stmt.setTimestamp(pos, Timestamp.valueOf(ldt));
                } else if (value instanceof LocalDate ld) {
                    stmt.setDate(pos, Date.valueOf(ld));
                } else if (value instanceof byte[] bytes) {
                    stmt.setBytes(pos, bytes);
                } else if (value instanceof Boolean b) {
                    stmt.setBoolean(pos, b);
                } else if (value instanceof Short s) {
                    stmt.setShort(pos, s);
                } else if (value instanceof Integer i) {
                    stmt.setInt(pos, i);
                } else if (value instanceof Long l) {
                    stmt.setLong(pos, l);
                } else if (value instanceof Double d) {
                    stmt.setDouble(pos, d);
                } else if (value instanceof Float f) {
                    stmt.setDouble(pos, f.doubleValue());
                } else if (value instanceof String s) {
                    stmt.setString(pos, s);
                } else {
                    stmt.setObject(pos, value);
                }
            } catch (SQLException e) {
                throw new IllegalStateException("Failed to bind JDBC parameter at index " + pos, e);
            }
        }

        @Override
        public void addNull(SqlColumnType sqlType) {
            int pos = index++;
            try {
                stmt.setNull(pos, jdbcType(sqlType));
            } catch (SQLException e) {
                throw new IllegalStateException("Failed to bind SQL NULL at index " + pos, e);
            }
        }

        private static int jdbcType(SqlColumnType sqlType) {
            return switch (sqlType) {
                case UUID -> Types.OTHER;
                case VARCHAR, TEXT, JSONB -> Types.VARCHAR;
                case BOOLEAN -> Types.BOOLEAN;
                case SMALLINT -> Types.SMALLINT;
                case INTEGER -> Types.INTEGER;
                case BIGINT -> Types.BIGINT;
                case DOUBLE -> Types.DOUBLE;
                case DECIMAL -> Types.DECIMAL;
                case TIMESTAMP_TZ -> Types.TIMESTAMP_WITH_TIMEZONE;
                case TIMESTAMP -> Types.TIMESTAMP;
                case DATE -> Types.DATE;
                case BYTEA -> Types.BINARY;
            };
        }
    }
}
