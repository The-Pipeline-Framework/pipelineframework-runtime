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

import io.smallrye.config.ConfigMapping;
import io.smallrye.config.WithDefault;
import io.smallrye.config.WithName;

/**
 * SQL DDL bootstrap configuration for {@link SnapshotSchemaBootstrapper}.
 */
@ConfigMapping(prefix = "persistence.schema")
public interface SchemaPersistenceConfig {

    /**
     * Enables automatic execution of generated {@code CREATE TABLE IF NOT EXISTS} DDL at startup
     * for registered {@code SnapshotSqlAdapter} beans.
     *
     * @return {@code true} to execute DDL at startup, {@code false} by default
     */
    @WithName("auto-create")
    @WithDefault("false")
    boolean autoCreate();
}
