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
import org.pipelineframework.persistence.sql.SqlDialects;

/**
 * Startup guardrail validating SQL persistence dialect configuration eagerly at boot.
 */
@ApplicationScoped
@Unremovable
public class SqlPersistenceConfigurationGuard {

    @Inject
    @ConfigProperty(name = "pipeline.host.read-only", defaultValue = "false")
    boolean readOnlyHost;

    @Inject
    SqlPersistenceConfig sqlConfig;

    void onStart(@Observes @Priority(Interceptor.Priority.APPLICATION + 600) StartupEvent event) {
        validate();
    }

    void validate() {
        if (readOnlyHost || sqlConfig == null) {
            return;
        }
        String dialect = sqlConfig.dialect();
        if (dialect != null && !dialect.isBlank()) {
            try {
                SqlDialects.forName(dialect);
            } catch (IllegalArgumentException failure) {
                throw new IllegalStateException(failure.getMessage(), failure);
            }
        }
    }
}
