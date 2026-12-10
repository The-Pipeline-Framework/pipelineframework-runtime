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

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import jakarta.annotation.PostConstruct;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.inject.Instance;
import jakarta.inject.Inject;

import io.quarkus.arc.Unremovable;
import org.jboss.logging.Logger;
import org.pipelineframework.persistence.sql.SnapshotSqlAdapter;

/**
 * Registry of compile-time-generated {@link SnapshotSqlAdapter} beans discovered at startup.
 */
@ApplicationScoped
@Unremovable
public class SnapshotSqlAdapterRegistry {

    private static final Logger LOG = Logger.getLogger(SnapshotSqlAdapterRegistry.class);

    @Inject
    Instance<SnapshotSqlAdapter<?>> adapterInstance;

    private volatile List<SnapshotSqlAdapter<?>> adapters = List.of();
    private volatile Map<Class<?>, SnapshotSqlAdapter<?>> byExactType = Map.of();

    public SnapshotSqlAdapterRegistry() {
    }

    public SnapshotSqlAdapterRegistry(List<SnapshotSqlAdapter<?>> adapters) {
        registerAll(adapters == null ? List.of() : adapters);
    }

    @PostConstruct
    void init() {
        if (adapterInstance == null) {
            registerAll(List.of());
            return;
        }
        registerAll(adapterInstance.stream().toList());
        LOG.infof("Initialised %d SQL snapshot adapters", adapters.size());
    }

    private void registerAll(List<SnapshotSqlAdapter<?>> discovered) {
        Map<Class<?>, SnapshotSqlAdapter<?>> index = new LinkedHashMap<>();
        for (SnapshotSqlAdapter<?> adapter : discovered) {
            if (adapter != null && adapter.type() != null) {
                index.putIfAbsent(adapter.type(), adapter);
            }
        }
        this.adapters = List.copyOf(index.values());
        this.byExactType = Map.copyOf(index);
    }

    /**
     * Returns all registered adapters in deterministic discovery order.
     *
     * @return immutable list of adapters
     */
    public List<SnapshotSqlAdapter<?>> adapters() {
        return adapters;
    }

    /**
     * Resolves a {@link SnapshotSqlAdapter} matching {@code entity}.
     *
     * @param entity candidate snapshot instance
     * @return matching adapter, or {@link Optional#empty()} if none registered
     */
    public Optional<SnapshotSqlAdapter<?>> findFor(Object entity) {
        if (entity == null) {
            return Optional.empty();
        }
        SnapshotSqlAdapter<?> exact = byExactType.get(entity.getClass());
        if (exact != null) {
            return Optional.of(exact);
        }
        for (SnapshotSqlAdapter<?> candidate : adapters) {
            if (candidate.supports(entity)) {
                return Optional.of(candidate);
            }
        }
        return Optional.empty();
    }

    /**
     * Resolves a typed adapter or throws {@link IllegalStateException} when absent.
     *
     * @param entity non-null snapshot entity
     * @param <T> snapshot type
     * @return matching typed adapter
     */
    @SuppressWarnings("unchecked")
    public <T> SnapshotSqlAdapter<T> requireFor(T entity) {
        Objects.requireNonNull(entity, "entity must not be null");
        return (SnapshotSqlAdapter<T>) findFor(entity).orElseThrow(() -> new IllegalStateException(
            "No SnapshotSqlAdapter registered for " + entity.getClass().getName()
                + ". Ensure the type is compiled as a TPF persistence target or register a SnapshotSqlAdapter bean."));
    }
}
