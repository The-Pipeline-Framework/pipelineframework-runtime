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
import java.sql.ResultSet;
import java.sql.Statement;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import javax.sql.DataSource;
import jakarta.enterprise.inject.Instance;

import org.h2.jdbcx.JdbcDataSource;
import org.junit.jupiter.api.Test;
import org.pipelineframework.persistence.sql.SnapshotSqlAdapter;
import org.pipelineframework.persistence.sql.SqlColumnSpec;
import org.pipelineframework.persistence.sql.SqlColumnType;
import org.pipelineframework.persistence.sql.SqlParameterSink;
import org.pipelineframework.persistence.sql.SqlTableSpec;
import org.pipelineframework.plugin.persistence.PersistenceConfig;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * Real in-memory H2 end-to-end verification of {@link SnapshotSchemaBootstrapper} and
 * {@link JdbcSqlPersistenceProvider} with zero Hibernate/JPA on the classpath.
 */
class JdbcSqlPersistenceProviderH2Test {

    record InvoiceSnapshot(UUID id, String customer, BigDecimal total) {
    }

    private static final SnapshotSqlAdapter<InvoiceSnapshot> ADAPTER = new SnapshotSqlAdapter<>() {
        private final SqlTableSpec spec = new SqlTableSpec(
            "invoice_snapshot",
            List.of(
                SqlColumnSpec.primaryKey("id", SqlColumnType.UUID),
                SqlColumnSpec.column("customer", SqlColumnType.VARCHAR, false),
                SqlColumnSpec.column("total", SqlColumnType.DECIMAL, false)
            ));

        @Override
        public Class<InvoiceSnapshot> type() {
            return InvoiceSnapshot.class;
        }

        @Override
        public SqlTableSpec tableSpec() {
            return spec;
        }

        @Override
        public void bind(InvoiceSnapshot value, SqlParameterSink sink) {
            sink.addNullable(value.id(), SqlColumnType.UUID);
            sink.addNullable(value.customer(), SqlColumnType.VARCHAR);
            sink.addNullable(value.total(), SqlColumnType.DECIMAL);
        }
    };

    @Test
    @SuppressWarnings("unchecked")
    void bootstrapsSchemaAndExecutesRealJdbcBatchInsertUpsertAndRollbackOnH2() throws Exception {
        JdbcDataSource ds = new JdbcDataSource();
        ds.setURL("jdbc:h2:mem:tpf_sql_snapshot_" + UUID.randomUUID().toString().replace("-", "") + ";DB_CLOSE_DELAY=-1");
        ds.setUser("sa");
        ds.setPassword("");

        Instance<DataSource> dsInstance = mock(Instance.class);
        when(dsInstance.isResolvable()).thenReturn(true);
        when(dsInstance.get()).thenReturn(ds);

        SnapshotSqlAdapterRegistry registry = new SnapshotSqlAdapterRegistry(List.of(ADAPTER));
        PersistenceConfig cfg = config();
        SqlPersistenceConfig sqlCfg = () -> "h2";
        SchemaPersistenceConfig schemaCfg = () -> true;

        // 1. Bootstrap DDL via SnapshotSchemaBootstrapper
        SnapshotSchemaBootstrapper bootstrapper = new SnapshotSchemaBootstrapper();
        bootstrapper.config = cfg;
        bootstrapper.sqlConfig = sqlCfg;
        bootstrapper.schemaConfig = schemaCfg;
        bootstrapper.adapterRegistry = registry;
        bootstrapper.dataSourceInstance = dsInstance;
        bootstrapper.bootstrapIfEnabled();

        JdbcSqlPersistenceProvider provider = new JdbcSqlPersistenceProvider(dsInstance, registry, sqlCfg);
        assertTrue(provider.supportsBatch());

        // 2. Batch INSERT 3 immutable records
        UUID id1 = UUID.randomUUID();
        UUID id2 = UUID.randomUUID();
        UUID id3 = UUID.randomUUID();
        InvoiceSnapshot i1 = new InvoiceSnapshot(id1, "Acme", new BigDecimal("100.000000"));
        InvoiceSnapshot i2 = new InvoiceSnapshot(id2, "Globex", new BigDecimal("250.500000"));
        InvoiceSnapshot i3 = new InvoiceSnapshot(id3, "Initech", new BigDecimal("75.250000"));

        List<Object> inserted = provider.persistBatch(List.of(i1, i2, i3)).await().indefinitely();
        assertEquals(List.of(i1, i2, i3), inserted);
        assertEquals(3, countRows(ds));

        // 3. Batch INSERT with duplicate key rolls back entire batch cleanly (0 partial leaks)
        UUID id4 = UUID.randomUUID();
        InvoiceSnapshot i4 = new InvoiceSnapshot(id4, "Umbrella", new BigDecimal("500.000000"));
        assertThrows(IllegalStateException.class,
            () -> provider.persistBatch(List.of(i4, i1)).await().indefinitely());
        assertEquals(3, countRows(ds), "Rolled-back batch must not leave i4 committed");

        // 4. Batch UPSERT updates existing i2 and inserts new i4 in one transaction
        InvoiceSnapshot i2Updated = new InvoiceSnapshot(id2, "Globex-Updated", new BigDecimal("999.990000"));
        provider.persistOrUpdateBatch(List.of(i2Updated, i4)).await().indefinitely();
        assertEquals(4, countRows(ds));
        assertEquals("Globex-Updated", findCustomer(ds, id2));
        assertEquals("Umbrella", findCustomer(ds, id4));
    }

    @Test
    @SuppressWarnings("unchecked")
    void doesNotRestoreAutoCommitWhenRollbackFails() throws Exception {
        DataSource ds = mock(DataSource.class);
        Connection conn = mock(Connection.class);
        java.sql.PreparedStatement ps = mock(java.sql.PreparedStatement.class);
        when(ds.getConnection()).thenReturn(conn);
        when(conn.getAutoCommit()).thenReturn(true);
        when(conn.prepareStatement(org.mockito.ArgumentMatchers.anyString())).thenReturn(ps);
        when(ps.executeBatch()).thenThrow(new java.sql.SQLException("batch write failed"));
        org.mockito.Mockito.doThrow(new java.sql.SQLException("rollback failed")).when(conn).rollback();

        Instance<DataSource> dsInstance = mock(Instance.class);
        when(dsInstance.isResolvable()).thenReturn(true);
        when(dsInstance.get()).thenReturn(ds);

        JdbcSqlPersistenceProvider provider = new JdbcSqlPersistenceProvider(
            dsInstance,
            new SnapshotSqlAdapterRegistry(List.of(ADAPTER)),
            () -> "h2");

        InvoiceSnapshot i1 = new InvoiceSnapshot(UUID.randomUUID(), "Alice", BigDecimal.TEN);
        InvoiceSnapshot i2 = new InvoiceSnapshot(UUID.randomUUID(), "Bob", BigDecimal.ONE);
        assertThrows(
            IllegalStateException.class,
            () -> provider.persistBatch(List.of(i1, i2)).await().indefinitely());

        org.mockito.Mockito.verify(conn).setAutoCommit(false);
        org.mockito.Mockito.verify(conn, org.mockito.Mockito.never()).setAutoCommit(true);
        org.mockito.Mockito.verify(conn).abort(org.mockito.ArgumentMatchers.any());
    }

    @Test
    @SuppressWarnings("unchecked")
    void readOnlyHostSkipsSchemaBootstrapEvenWhenAutoCreateEnabled() {
        Instance<DataSource> dsInstance = mock(Instance.class);
        SnapshotSchemaBootstrapper bootstrapper = new SnapshotSchemaBootstrapper();
        bootstrapper.readOnlyHost = true;
        bootstrapper.config = config();
        bootstrapper.sqlConfig = () -> "h2";
        bootstrapper.schemaConfig = () -> true;
        bootstrapper.adapterRegistry = new SnapshotSqlAdapterRegistry(List.of(ADAPTER));
        bootstrapper.dataSourceInstance = dsInstance;

        bootstrapper.bootstrapIfEnabled();

        org.mockito.Mockito.verifyNoInteractions(dsInstance);
    }

    private static int countRows(DataSource ds) throws Exception {
        try (Connection c = ds.getConnection();
             Statement s = c.createStatement();
             ResultSet rs = s.executeQuery("SELECT COUNT(*) FROM \"invoice_snapshot\"")) {
            rs.next();
            return rs.getInt(1);
        }
    }

    private static String findCustomer(DataSource ds, UUID id) throws Exception {
        try (Connection c = ds.getConnection();
             var ps = c.prepareStatement("SELECT \"customer\" FROM \"invoice_snapshot\" WHERE \"id\" = ?")) {
            ps.setObject(1, id);
            try (ResultSet rs = ps.executeQuery()) {
                rs.next();
                return rs.getString(1);
            }
        }
    }

    private static PersistenceConfig config() {
        return new PersistenceConfig() {
            @Override
            public String duplicateKey() {
                return "upsert";
            }

            @Override
            public Optional<String> providerClass() {
                return Optional.of(JdbcSqlPersistenceProvider.class.getName());
            }

            @Override
            public int vertxContextTimeoutSeconds() {
                return 30;
            }

            @Override
            public boolean batchEnabled() {
                return true;
            }

            @Override
            public int batchMaxSize() {
                return 64;
            }

            @Override
            public Optional<String> ordering() {
                return Optional.empty();
            }
        };
    }
}
