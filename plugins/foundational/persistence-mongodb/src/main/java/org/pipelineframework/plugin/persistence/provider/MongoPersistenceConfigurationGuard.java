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

import jakarta.annotation.Priority;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.event.Observes;
import jakarta.inject.Inject;
import jakarta.interceptor.Interceptor;

import io.quarkus.arc.Unremovable;
import io.quarkus.runtime.StartupEvent;
import org.eclipse.microprofile.config.inject.ConfigProperty;
import org.pipelineframework.plugin.persistence.PersistenceConfig;

/**
 * Startup guardrail validating MongoDB persistence configuration eagerly at application boot
 * (ADR-0104).
 */
@ApplicationScoped
@Unremovable
public class MongoPersistenceConfigurationGuard {

    @Inject
    @ConfigProperty(name = "pipeline.host.read-only", defaultValue = "false")
    boolean readOnlyHost;

    @Inject
    PersistenceConfig persistenceConfig;

    @Inject
    MongoPersistenceProvider mongoProvider;

    @Inject
    SnapshotDocumentAdapterRegistry adapterRegistry;

    void onStart(@Observes @Priority(Interceptor.Priority.APPLICATION + 610) StartupEvent event) {
        validate();
    }

    void validate() {
        if (readOnlyHost || mongoProvider == null) {
            return;
        }
        boolean explicitlySelected = isMongoExplicitlySelected();
        boolean otherExplicitlySelected = isOtherProviderExplicitlySelected();
        boolean activeWithAdapters = !otherExplicitlySelected
            && mongoProvider.isClientAvailable()
            && adapterRegistry != null
            && !adapterRegistry.adapters().isEmpty();
        if ((explicitlySelected || activeWithAdapters) && mongoProvider.resolveDatabaseName().isEmpty()) {
            throw new IllegalStateException(
                "MongoPersistenceProvider is active but no MongoDB database name is configured. "
                    + "Set persistence.mongodb.database or quarkus.mongodb.database.");
        }
    }

    private boolean isOtherProviderExplicitlySelected() {
        if (persistenceConfig == null || persistenceConfig.providerClass() == null
            || persistenceConfig.providerClass().isEmpty()) {
            return false;
        }
        String configured = persistenceConfig.providerClass().get().trim();
        return !configured.isBlank() && !isMongoExplicitlySelected();
    }

    private boolean isMongoExplicitlySelected() {
        if (persistenceConfig == null || persistenceConfig.providerClass() == null
            || persistenceConfig.providerClass().isEmpty()) {
            return false;
        }
        String configured = persistenceConfig.providerClass().get().trim();
        return configured.equals(MongoPersistenceProvider.class.getName())
            || configured.equals(MongoPersistenceProvider.class.getSimpleName());
    }
}
