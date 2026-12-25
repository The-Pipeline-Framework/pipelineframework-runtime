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
import org.eclipse.microprofile.config.inject.ConfigProperty;
import org.jboss.logging.Logger;
import org.pipelineframework.persistence.sql.SnapshotSqlAdapter;
import org.pipelineframework.persistence.sql.SqlDialect;
import org.pipelineframework.persistence.sql.SqlDialects;
import org.pipelineframework.plugin.persistence.PersistenceConfig;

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
    @ConfigProperty(name = "pipeline.host.read-only", defaultValue = "false")
    boolean readOnlyHost;

    @Inject
    PersistenceConfig config;

    @Inject
    SqlPersistenceConfig sqlConfig;

    @Inject
    SchemaPersistenceConfig schemaConfig;

    @Inject
    SnapshotSqlAdapterRegistry adapterRegistry;

    @Inject
    Instance<DataSource> dataSourceInstance;

    void onStart(@Observes @Priority(Interceptor.Priority.APPLICATION + 550) StartupEvent event) {
        bootstrapIfEnabled();
    }

    public void bootstrapIfEnabled() {
        if (readOnlyHost) {
            LOG.debug("Skipping snapshot schema auto-create DDL because pipeline.host.read-only=true");
            return;
        }
        if (schemaConfig == null || !schemaConfig.autoCreate() || adapterRegistry == null) {
            return;
        }
        List<SnapshotSqlAdapter<?>> adapters = adapterRegistry.adapters();
        if (adapters.isEmpty()) {
            return;
        }
        String dialectName = sqlConfig != null ? sqlConfig.dialect() : "postgresql";
        SqlDialect dialect = SqlDialects.forName(dialectName);
        int timeoutSeconds = config != null ? config.vertxContextTimeoutSeconds() : 30;
        boolean preferJdbc = isJdbcProviderConfigured();
        if (preferJdbc) {
            DataSource ds = resolveActiveDataSource();
            if (ds != null) {
                applyWithJdbc(ds, adapters, dialect);
                return;
            }
        }
        if (VertxSqlPoolSupport.applyDdlIfPoolActive(
            null, adapters, dialect, timeoutSeconds)) {
            return;
        }
        DataSource ds = resolveActiveDataSource();
        if (ds != null) {
            applyWithJdbc(ds, adapters, dialect);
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
        return configured.equals(JdbcSqlPersistenceProvider.class.getName())
            || configured.equals(JdbcSqlPersistenceProvider.class.getSimpleName());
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
