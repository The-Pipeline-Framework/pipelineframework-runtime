/*
 * Copyright (c) 2023-2025 Mariano Barcia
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

package org.pipelineframework.plugin.persistence;

import io.smallrye.config.ConfigMapping;
import java.util.Optional;

import io.smallrye.config.WithDefault;
import io.smallrye.config.WithName;

@ConfigMapping(prefix = "persistence")
public interface PersistenceConfig {

    /**
     * Policy to apply when a persistence provider reports a duplicate key.
     *
     * @return the duplicate-key policy as a string (for example, "fail"). Default is "fail" when not specified.
     */
    @WithDefault("fail")
    String duplicateKey();

    /**
     * Provides an optional fully-qualified persistence provider class name used to lock provider selection at runtime.
     *
     * @return an {@code Optional} containing the fully-qualified provider class name if configured, or an empty {@code Optional} if not set
     */
    @WithName("provider.class")
    Optional<String> providerClass();

    /**
     * Timeout in seconds for persistence operations executed on a Vert.x context.
     *
     * @return the timeout in seconds for persistence execution on a Vert.x context
     */
    @WithDefault("30")
    int vertxContextTimeoutSeconds();

    /**
     * Enables demand-driven intra-execution batch persistence on {@code Multi} streams when the
     * active {@link org.pipelineframework.persistence.PersistenceProvider} declares
     * {@code supportsBatch() == true}.
     *
     * @return {@code true} when demand-driven intra-execution batching is enabled
     */
    @WithName("batch.enabled")
    @WithDefault("true")
    boolean batchEnabled();

    /**
     * Maximum number of items coalesced into a single intra-execution persistence transaction.
     * Values {@code <= 1} disable batch coalescing.
     *
     * @return maximum persistence batch size
     */
    @WithName("batch.max-size")
    @WithDefault("64")
    int batchMaxSize();

    /**
     * Optional runtime ordering override for the persistence aspect ({@code RELAXED},
     * {@code STRICT_ADVISED}, or {@code STRICT_REQUIRED}). When absent, the active persistence
     * provider's {@code @ParallelismHint} ordering is used.
     *
     * @return optional ordering requirement override
     */
    Optional<String> ordering();

    /**
     * SQL dialect used by zero-ORM SQL snapshot persistence providers ({@code postgresql},
     * {@code mysql}, or {@code h2}). Defaults to {@code postgresql}.
     *
     * @return SQL dialect name
     */
    @WithName("sql.dialect")
    @WithDefault("postgresql")
    String sqlDialect();

    /**
     * Enables automatic execution of generated {@code CREATE TABLE IF NOT EXISTS} DDL at startup
     * for registered {@code SnapshotSqlAdapter} beans. Intended for local development and tests;
     * production deployments should manage schema migrations explicitly (for example with Flyway or
     * Liquibase).
     *
     * @return {@code true} to execute DDL at startup, {@code false} by default
     */
    @WithName("schema.auto-create")
    @WithDefault("false")
    boolean schemaAutoCreate();
}