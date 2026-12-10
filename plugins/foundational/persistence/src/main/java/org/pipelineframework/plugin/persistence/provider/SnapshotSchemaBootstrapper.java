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

import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.util.List;
import javax.sql.DataSource;
import jakarta.annotation.Priority;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.event.Observes;
import jakarta.enterprise.inject.Instance;
import jakarta.inject.Inject;
import jakarta.interceptor.Interceptor;

import io.quarkus.arc.ClientProxy;
import io.quarkus.arc.InactiveBeanException;
import io.quarkus.arc.Unremovable;
import io.quarkus.runtime.StartupEvent;
import io.vertx.mutiny.sqlclient.Pool;
import org.jboss.logging.Logger;
import org.pipelineframework.persistence.sql.SnapshotSqlAdapter;
import org.pipelineframework.persistence.sql.SqlDialect;
import org.pipelineframework.persistence.sql.SqlDialects;
import org.pipelineframework.plugin.persistence.PersistenceConfig;
import org.pipelineframework.plugin.persistence.PersistenceConstants;

/**
 * Opt-in dev/test schema DDL bootstrapper (ADR-0100).
 *
 * <p>Disabled by default ({@code persistence.schema.auto-create=false}). When explicitly enabled,
 * executes idempotent {@code CREATE TABLE IF NOT EXISTS} DDL at startup for every registered
 * {@link SnapshotSqlAdapter}.</p>
 */
@ApplicationScoped
@Unremovable
public class SnapshotSchemaBootstrapper {

    private static final Logger LOG = Logger.getLogger(SnapshotSchemaBootstrapper.class);

    @Inject
    PersistenceConfig config;

    @Inject
    SnapshotSqlAdapterRegistry adapterRegistry;

    @Inject
    Instance<Pool> poolInstance;

    @Inject
    Instance<DataSource> dataSourceInstance;

    void onStart(@Observes @Priority(Interceptor.Priority.APPLICATION + 550) StartupEvent event) {
        bootstrapIfEnabled();
    }

    public void bootstrapIfEnabled() {
        if (config == null || !config.schemaAutoCreate() || adapterRegistry == null) {
            return;
        }
        List<SnapshotSqlAdapter<?>> adapters = adapterRegistry.adapters();
        if (adapters.isEmpty()) {
            return;
        }
        SqlDialect dialect = SqlDialects.forName(config.sqlDialect());
        boolean preferJdbc = isJdbcProviderConfigured();
        if (preferJdbc) {
            DataSource ds = resolveActiveDataSource();
            if (ds != null) {
                applyWithJdbc(ds, adapters, dialect);
                return;
            }
        }
        Pool pool = resolveActivePool();
        if (pool != null) {
            applyWithPool(pool, adapters, dialect);
            return;
        }
        DataSource ds = resolveActiveDataSource();
        if (ds != null) {
            applyWithJdbc(ds, adapters, dialect);
        }
    }

    private Pool resolveActivePool() {
        if (poolInstance == null || !poolInstance.isResolvable()) {
            return null;
        }
        try {
            Pool pool = poolInstance.get();
            if (pool == null) {
                return null;
            }
            ClientProxy.unwrap(pool);
            return pool;
        } catch (InactiveBeanException | IllegalStateException e) {
            return null;
        }
    }

    private DataSource resolveActiveDataSource() {
        if (dataSourceInstance == null || !dataSourceInstance.isResolvable()) {
            return null;
        }
        try {
            DataSource ds = dataSourceInstance.get();
            if (ds == null) {
                return null;
            }
            ClientProxy.unwrap(ds);
            return ds;
        } catch (InactiveBeanException | IllegalStateException e) {
            return null;
        }
    }

    private boolean isJdbcProviderConfigured() {
        if (config == null || config.providerClass().isEmpty()) {
            return false;
        }
        String configured = config.providerClass().get().trim();
        return configured.equals(PersistenceConstants.JDBC_SQL_PROVIDER_CLASS)
            || configured.equals(PersistenceConstants.JDBC_SQL_PROVIDER_SIMPLE);
    }

    private void applyWithPool(Pool pool, List<SnapshotSqlAdapter<?>> adapters, SqlDialect dialect) {
        int timeoutSeconds = Math.max(config.vertxContextTimeoutSeconds(), 5);
        for (SnapshotSqlAdapter<?> adapter : adapters) {
            String ddl = dialect.createTableDdl(adapter.tableSpec());
            LOG.infof("Applying auto-create DDL for table '%s' (%s)", adapter.tableSpec().tableName(), dialect.name());
            pool.query(ddl).execute().await().atMost(Duration.ofSeconds(timeoutSeconds));
        }
    }

    private void applyWithJdbc(DataSource ds, List<SnapshotSqlAdapter<?>> adapters, SqlDialect dialect) {
        try (Connection conn = ds.getConnection(); Statement stmt = conn.createStatement()) {
            for (SnapshotSqlAdapter<?> adapter : adapters) {
                String ddl = dialect.createTableDdl(adapter.tableSpec());
                LOG.infof("Applying auto-create DDL for table '%s' (%s)", adapter.tableSpec().tableName(), dialect.name());
                stmt.execute(ddl);
            }
        } catch (SQLException e) {
            throw new IllegalStateException("Failed to apply snapshot auto-create DDL", e);
        }
    }
}
