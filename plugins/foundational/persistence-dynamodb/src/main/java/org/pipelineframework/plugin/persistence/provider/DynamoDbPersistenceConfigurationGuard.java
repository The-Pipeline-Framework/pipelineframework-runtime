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

import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import jakarta.annotation.Priority;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.event.Observes;
import jakarta.inject.Inject;
import jakarta.interceptor.Interceptor;

import io.quarkus.arc.Unremovable;
import io.quarkus.runtime.StartupEvent;
import org.eclipse.microprofile.config.inject.ConfigProperty;
import org.pipelineframework.persistence.document.DocumentCollectionSpec;
import org.pipelineframework.persistence.document.DocumentFieldSpec;
import org.pipelineframework.persistence.document.SnapshotDocumentAdapter;
import org.pipelineframework.plugin.persistence.PersistenceConfig;

/**
 * Startup guardrail validating DynamoDB persistence configuration eagerly at application boot and
 * optionally bootstrapping dev/test tables when {@code persistence.dynamodb.auto-create-table=true}
 * (ADR-0105).
 */
@ApplicationScoped
@Unremovable
public class DynamoDbPersistenceConfigurationGuard {

    @Inject
    @ConfigProperty(name = "pipeline.host.read-only", defaultValue = "false")
    boolean readOnlyHost;

    @Inject
    PersistenceConfig persistenceConfig;

    @Inject
    DynamoDbPersistenceProvider dynamoProvider;

    @Inject
    SnapshotDocumentAdapterRegistry adapterRegistry;

    void onStart(@Observes @Priority(Interceptor.Priority.APPLICATION + 610) StartupEvent event) {
        validateAndBootstrap();
    }

    void validateAndBootstrap() {
        if (readOnlyHost || dynamoProvider == null) {
            return;
        }
        boolean explicitlySelected = isDynamoExplicitlySelected();
        boolean otherExplicitlySelected = isOtherProviderExplicitlySelected();
        List<SnapshotDocumentAdapter<?>> adapters = adapterRegistry != null
            ? adapterRegistry.adapters()
            : List.of();
        boolean activeWithAdapters = !otherExplicitlySelected
            && dynamoProvider.isClientAvailable()
            && !adapters.isEmpty();
        if (!explicitlySelected && !activeWithAdapters) {
            return;
        }

        DynamoDbPersistenceConfig config = dynamoProvider.config();
        if (config == null) {
            throw new IllegalStateException("DynamoDbPersistenceConfig is not available.");
        }
        String pk = requireNonBlank(config.pkAttribute(), "persistence.dynamodb.pk-attribute");
        String sk = requireNonBlank(config.skAttribute(), "persistence.dynamodb.sk-attribute");
        String entityType = requireNonBlank(config.entityTypeAttribute(), "persistence.dynamodb.entity-type-attribute");
        String ttl = requireNonBlank(config.ttlAttribute(), "persistence.dynamodb.ttl-attribute");

        Set<String> distinct = new HashSet<>(List.of(pk, sk, entityType, ttl));
        if (distinct.size() < 4) {
            throw new IllegalStateException(
                "DynamoDB reserved attribute names (pk-attribute, sk-attribute, entity-type-attribute, ttl-attribute) "
                    + "must be distinct.");
        }
        if (distinct.contains(SnapshotDocumentAdapter.ID_FIELD_NAME)) {
            throw new IllegalStateException(
                "DynamoDB reserved attribute names must not use internal wire key '"
                    + SnapshotDocumentAdapter.ID_FIELD_NAME + "'.");
        }
        if (config.maxConcurrency() < 1) {
            throw new IllegalStateException(
                "persistence.dynamodb.max-concurrency must be >= 1 (got " + config.maxConcurrency() + ").");
        }
        if (config.batchRetryMaxAttempts() < 1) {
            throw new IllegalStateException(
                "persistence.dynamodb.batch-retry-max-attempts must be >= 1 (got "
                    + config.batchRetryMaxAttempts() + ").");
        }

        if (adapters.isEmpty()) {
            boolean hasSharedTable = config.table() != null
                && config.table().map(String::trim).filter(s -> !s.isBlank()).isPresent();
            boolean hasEntityTables = config.entityTables() != null
                && config.entityTables().values().stream().anyMatch(v -> v != null && !v.isBlank());
            if (!hasSharedTable && !hasEntityTables) {
                throw new IllegalStateException(
                    "DynamoDbPersistenceProvider is active but no DynamoDB table is configured. "
                        + "Set persistence.dynamodb.table or persistence.dynamodb.entity-tables.<collectionName>.");
            }
            if (hasSharedTable) {
                DynamoDbTableResolver.resolveTable(config, "__default__");
            }
            if (config.entityTables() != null) {
                for (Map.Entry<String, String> entry : config.entityTables().entrySet()) {
                    if (entry.getValue() != null && !entry.getValue().isBlank()) {
                        DynamoDbTableResolver.resolveTable(config, entry.getKey());
                    }
                }
            }
            return;
        }

        Set<String> ttlEnabledTables = new HashSet<>();
        for (SnapshotDocumentAdapter<?> adapter : adapters) {
            DocumentCollectionSpec spec = adapter.collectionSpec();
            String tableName = DynamoDbTableResolver.requireTable(config, spec.collectionName());
            DynamoDbPersistenceProvider.validateNoAttributeCollision(spec, pk, sk, entityType, ttl);
            if (spec.ttlField().isPresent()) {
                ttlEnabledTables.add(tableName);
            }
        }
        // Protect non-TTL entities sharing a single table with TTL-enabled entities from accidental item expiration.
        for (SnapshotDocumentAdapter<?> adapter : adapters) {
            DocumentCollectionSpec spec = adapter.collectionSpec();
            if (spec.ttlField().isPresent()) {
                continue;
            }
            String tableName = DynamoDbTableResolver.requireTable(config, spec.collectionName());
            if (!ttlEnabledTables.contains(tableName)) {
                continue;
            }
            for (DocumentFieldSpec field : spec.fields()) {
                if (ttl.equals(field.fieldName())) {
                    throw new IllegalStateException(
                        "Snapshot collection '" + spec.collectionName() + "' shares DynamoDB table '" + tableName
                            + "' with a @SnapshotTtl-enabled entity and declares non-TTL field '" + ttl
                            + "', which would be expired by DynamoDB TTL. Rename the field via @SnapshotField, "
                            + "change persistence.dynamodb.ttl-attribute, or route this entity to a dedicated table.");
                }
            }
        }

        if (config.autoCreateTable()) {
            DynamoDbTableBootstrapper.ensureTables(dynamoProvider.requireClient(), config, adapters);
        }
    }

    private static String requireNonBlank(String value, String propertyName) {
        if (value == null || value.isBlank()) {
            throw new IllegalStateException(propertyName + " must not be blank.");
        }
        return value.trim();
    }

    private boolean isOtherProviderExplicitlySelected() {
        if (persistenceConfig == null || persistenceConfig.providerClass() == null
            || persistenceConfig.providerClass().isEmpty()) {
            return false;
        }
        String configured = persistenceConfig.providerClass().get().trim();
        return !configured.isBlank() && !isDynamoExplicitlySelected();
    }

    private boolean isDynamoExplicitlySelected() {
        if (persistenceConfig == null || persistenceConfig.providerClass() == null
            || persistenceConfig.providerClass().isEmpty()) {
            return false;
        }
        String configured = persistenceConfig.providerClass().get().trim();
        return configured.equals(DynamoDbPersistenceProvider.class.getName())
            || configured.equals(DynamoDbPersistenceProvider.class.getSimpleName());
    }
}
