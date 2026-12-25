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
import org.pipelineframework.persistence.document.SnapshotDocumentAdapter;

/**
 * Registry of compile-time-generated {@link SnapshotDocumentAdapter} beans discovered at startup
 * (ADR-0104).
 */
@ApplicationScoped
@Unremovable
public class SnapshotDocumentAdapterRegistry {

    private static final Logger LOG = Logger.getLogger(SnapshotDocumentAdapterRegistry.class);

    @Inject
    Instance<SnapshotDocumentAdapter<?>> adapterInstance;

    private volatile List<SnapshotDocumentAdapter<?>> adapters = List.of();
    private volatile Map<Class<?>, SnapshotDocumentAdapter<?>> byExactType = Map.of();

    public SnapshotDocumentAdapterRegistry() {
    }

    public SnapshotDocumentAdapterRegistry(List<SnapshotDocumentAdapter<?>> adapters) {
        registerAll(adapters == null ? List.of() : adapters);
    }

    @PostConstruct
    void init() {
        if (adapterInstance == null) {
            registerAll(List.of());
            return;
        }
        registerAll(adapterInstance.stream().toList());
        LOG.infof("Initialised %d document snapshot adapters", adapters.size());
    }

    private void registerAll(List<SnapshotDocumentAdapter<?>> discovered) {
        Map<Class<?>, SnapshotDocumentAdapter<?>> index = new LinkedHashMap<>();
        for (SnapshotDocumentAdapter<?> adapter : discovered) {
            if (adapter != null && adapter.type() != null) {
                index.putIfAbsent(adapter.type(), adapter);
            }
        }
        this.adapters = List.copyOf(index.values());
        this.byExactType = Map.copyOf(index);
    }

    public List<SnapshotDocumentAdapter<?>> adapters() {
        return adapters;
    }

    public Optional<SnapshotDocumentAdapter<?>> findFor(Object entity) {
        if (entity == null) {
            return Optional.empty();
        }
        SnapshotDocumentAdapter<?> exact = byExactType.get(entity.getClass());
        if (exact != null) {
            return Optional.of(exact);
        }
        for (SnapshotDocumentAdapter<?> candidate : adapters) {
            if (candidate.supports(entity)) {
                return Optional.of(candidate);
            }
        }
        return Optional.empty();
    }

    @SuppressWarnings("unchecked")
    public <T> SnapshotDocumentAdapter<T> requireFor(T entity) {
        Objects.requireNonNull(entity, "entity must not be null");
        return (SnapshotDocumentAdapter<T>) findFor(entity).orElseThrow(() -> new IllegalStateException(
            "No SnapshotDocumentAdapter registered for " + entity.getClass().getName()
                + ". Ensure the type is compiled with MongoDB/DynamoDB document persistence enabled or register a SnapshotDocumentAdapter bean."));
    }
}
