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
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.function.Function;
import jakarta.enterprise.inject.Instance;

import io.quarkus.arc.InactiveBeanException;
import io.smallrye.mutiny.Uni;
import io.vertx.mutiny.sqlclient.Pool;
import io.vertx.mutiny.sqlclient.PreparedQuery;
import io.vertx.mutiny.sqlclient.Row;
import io.vertx.mutiny.sqlclient.RowSet;
import io.vertx.mutiny.sqlclient.SqlConnection;
import io.vertx.mutiny.sqlclient.Tuple;
import org.junit.jupiter.api.Test;
import org.pipelineframework.persistence.sql.SnapshotSqlAdapter;
import org.pipelineframework.persistence.sql.SqlColumnSpec;
import org.pipelineframework.persistence.sql.SqlColumnType;
import org.pipelineframework.persistence.sql.SqlParameterSink;
import org.pipelineframework.persistence.sql.SqlTableSpec;
import org.pipelineframework.plugin.persistence.PersistenceConfig;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class ReactiveSqlPersistenceProviderTest {

    record PaymentSnapshot(UUID id, String recipient, BigDecimal amount) {
    }

    record OtherSnapshot(UUID id, String note) {
    }

    private static final SnapshotSqlAdapter<PaymentSnapshot> PAYMENT_ADAPTER = new SnapshotSqlAdapter<>() {
        private final SqlTableSpec spec = new SqlTableSpec(
            "payment_snapshot",
            List.of(
                SqlColumnSpec.primaryKey("id", SqlColumnType.UUID),
                SqlColumnSpec.column("recipient", SqlColumnType.VARCHAR, false),
                SqlColumnSpec.column("amount", SqlColumnType.DECIMAL, false)
            ));

        @Override
        public Class<PaymentSnapshot> type() {
            return PaymentSnapshot.class;
        }

        @Override
        public SqlTableSpec tableSpec() {
            return spec;
        }

        @Override
        public void bind(PaymentSnapshot value, SqlParameterSink sink) {
            sink.addNullable(value.id(), SqlColumnType.UUID);
            sink.addNullable(value.recipient(), SqlColumnType.VARCHAR);
            sink.addNullable(value.amount(), SqlColumnType.DECIMAL);
        }
    };

    private static final SnapshotSqlAdapter<OtherSnapshot> OTHER_ADAPTER = new SnapshotSqlAdapter<>() {
        private final SqlTableSpec spec = new SqlTableSpec(
            "other_snapshot",
            List.of(
                SqlColumnSpec.primaryKey("id", SqlColumnType.UUID),
                SqlColumnSpec.column("note", SqlColumnType.VARCHAR, true)
            ));

        @Override
        public Class<OtherSnapshot> type() {
            return OtherSnapshot.class;
        }

        @Override
        public SqlTableSpec tableSpec() {
            return spec;
        }

        @Override
        public void bind(OtherSnapshot value, SqlParameterSink sink) {
            sink.addNullable(value.id(), SqlColumnType.UUID);
            sink.addNullable(value.note(), SqlColumnType.VARCHAR);
        }
    };

    @Test
    @SuppressWarnings("unchecked")
    void executesPostgresInsertIgnoreAndUpsertBatchesWithPrimaryKeyConflictTargets() {
        List<String> executedSql = new ArrayList<>();
        List<List<Tuple>> executedBatches = new ArrayList<>();

        Pool pool = mock(Pool.class);
        SqlConnection conn = mock(SqlConnection.class);
        PreparedQuery<RowSet<Row>> query = mock(PreparedQuery.class);
        RowSet<Row> rowSet = mock(RowSet.class);

        when(pool.withTransaction(any(Function.class))).thenAnswer(inv -> {
            Function<SqlConnection, Uni<Object>> fn = inv.getArgument(0);
            return fn.apply(conn);
        });
        when(conn.preparedQuery(anyString())).thenAnswer(inv -> {
            executedSql.add(inv.getArgument(0));
            return query;
        });
        when(query.executeBatch(anyList())).thenAnswer(inv -> {
            executedBatches.add(List.copyOf(inv.getArgument(0)));
            return Uni.createFrom().item(rowSet);
        });

        Instance<Pool> poolInstance = mock(Instance.class);
        when(poolInstance.isResolvable()).thenReturn(true);
        when(poolInstance.get()).thenReturn(pool);

        SnapshotSqlAdapterRegistry registry = new SnapshotSqlAdapterRegistry(List.of(PAYMENT_ADAPTER, OTHER_ADAPTER));
        ReactiveSqlPersistenceProvider provider = new ReactiveSqlPersistenceProvider(
            poolInstance, registry, config("postgresql"));

        assertTrue(provider.supportsBatch());
        assertTrue(provider.supportsNativeIgnore());
        assertTrue(provider.supportsNativeUpsert());

        PaymentSnapshot p1 = new PaymentSnapshot(UUID.randomUUID(), "Alice", new BigDecimal("12.50"));
        PaymentSnapshot p2 = new PaymentSnapshot(UUID.randomUUID(), "Bob", new BigDecimal("99.00"));
        assertTrue(provider.supports(p1));
        assertFalse(provider.supports("unregistered-string"));

        assertEquals(List.of(p1, p2), provider.persistBatch(List.of(p1, p2)).await().indefinitely());
        assertEquals(List.of(p1, p2), provider.persistBatchIgnore(List.of(p1, p2)).await().indefinitely());
        assertEquals(List.of(p1, p2), provider.persistOrUpdateBatch(List.of(p1, p2)).await().indefinitely());

        assertEquals(3, executedSql.size());
        assertEquals(
            "INSERT INTO \"payment_snapshot\" (\"id\", \"recipient\", \"amount\") VALUES ($1, $2, $3)",
            executedSql.get(0));
        assertEquals(
            "INSERT INTO \"payment_snapshot\" (\"id\", \"recipient\", \"amount\") VALUES ($1, $2, $3) "
                + "ON CONFLICT (\"id\") DO NOTHING",
            executedSql.get(1));
        assertEquals(
            "INSERT INTO \"payment_snapshot\" (\"id\", \"recipient\", \"amount\") VALUES ($1, $2, $3) "
                + "ON CONFLICT (\"id\") DO UPDATE SET \"recipient\" = EXCLUDED.\"recipient\", \"amount\" = EXCLUDED.\"amount\"",
            executedSql.get(2));

        assertEquals(3, executedBatches.size());
        assertEquals(2, executedBatches.get(0).size());
        assertEquals(p1.id(), executedBatches.get(0).get(0).getUUID(0));
        assertEquals("Alice", executedBatches.get(0).get(0).getString(1));
        assertEquals(new BigDecimal("12.50"), executedBatches.get(0).get(0).getBigDecimal(2));

        // Reject mixed types in one SQL batch.
        OtherSnapshot other = new OtherSnapshot(UUID.randomUUID(), "note");
        assertThrows(IllegalArgumentException.class,
            () -> provider.persistBatch(List.of(p1, other)).await().indefinitely());
    }

    @Test
    @SuppressWarnings("unchecked")
    void h2AndMysqlDialectsReflectPrimaryKeyTargetedCapabilitiesAndInactivePoolIsRejected() {
        Instance<Pool> poolInstance = mock(Instance.class);
        when(poolInstance.isResolvable()).thenReturn(true);
        when(poolInstance.get()).thenReturn(mock(Pool.class));
        SnapshotSqlAdapterRegistry registry = new SnapshotSqlAdapterRegistry(List.of(PAYMENT_ADAPTER));

        ReactiveSqlPersistenceProvider h2 = new ReactiveSqlPersistenceProvider(poolInstance, registry, config("h2"));
        assertFalse(h2.supportsNativeIgnore());
        assertTrue(h2.supportsNativeUpsert());

        ReactiveSqlPersistenceProvider mysql = new ReactiveSqlPersistenceProvider(poolInstance, registry, config("mysql"));
        assertFalse(mysql.supportsNativeIgnore());
        assertFalse(mysql.supportsNativeUpsert());

        Instance<Pool> inactivePool = mock(Instance.class);
        when(inactivePool.isResolvable()).thenReturn(true);
        when(inactivePool.get()).thenThrow(new InactiveBeanException("Reactive datasource is inactive"));
        ReactiveSqlPersistenceProvider inactiveProvider = new ReactiveSqlPersistenceProvider(
            inactivePool, registry, config("postgresql"));
        assertFalse(inactiveProvider.supports(new PaymentSnapshot(UUID.randomUUID(), "Alice", BigDecimal.ONE)));
    }

    private static PersistenceConfig config(String dialect) {
        return new PersistenceConfig() {
            @Override
            public String duplicateKey() {
                return "ignore";
            }

            @Override
            public Optional<String> providerClass() {
                return Optional.empty();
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

            @Override
            public String sqlDialect() {
                return dialect;
            }

            @Override
            public boolean schemaAutoCreate() {
                return false;
            }
        };
    }
}
