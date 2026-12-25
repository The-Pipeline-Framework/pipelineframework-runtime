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

import java.util.Map;
import java.util.Optional;

import io.smallrye.config.ConfigMapping;
import io.smallrye.config.WithDefault;
import io.smallrye.config.WithName;

/**
 * Configuration for the AWS DynamoDB snapshot persistence provider (ADR-0105).
 *
 * <p>Defaults to single-table placement ({@code persistence.dynamodb.table}) with self-describing
 * keys ({@code <entityType>#<id>}) and supports per-entity table promotion via
 * {@code persistence.dynamodb.entity-tables.<collectionName>=<tableName>} without code changes.</p>
 */
@ConfigMapping(prefix = "persistence.dynamodb")
public interface DynamoDbPersistenceConfig {

    /**
     * Default shared DynamoDB table name for all snapshot entities unless overridden in
     * {@link #entityTables()}.
     *
     * @return optional default table name
     */
    Optional<String> table();

    /**
     * Optional prefix prepended to every resolved table name (for example {@code "prod-"}).
     *
     * @return optional table name prefix
     */
    @WithName("table-prefix")
    Optional<String> tablePrefix();

    /**
     * Optional per-entity table overrides keyed by {@code DocumentCollectionSpec.collectionName()}.
     *
     * @return map of entity collection name to DynamoDB table name
     */
    @WithName("entity-tables")
    Map<String, String> entityTables();

    /**
     * DynamoDB partition-key attribute name.
     *
     * @return partition-key attribute name (default {@code pk})
     */
    @WithName("pk-attribute")
    @WithDefault("pk")
    String pkAttribute();

    /**
     * DynamoDB sort-key attribute name.
     *
     * @return sort-key attribute name (default {@code sk})
     */
    @WithName("sk-attribute")
    @WithDefault("sk")
    String skAttribute();

    /**
     * Attribute storing the canonical entity collection name for single-table discrimination.
     *
     * @return entity-type discriminator attribute name (default {@code _entityType})
     */
    @WithName("entity-type-attribute")
    @WithDefault("_entityType")
    String entityTypeAttribute();

    /**
     * Table-level DynamoDB TTL attribute name populated in Unix epoch seconds for snapshots that
     * declare {@code @SnapshotTtl}.
     *
     * @return TTL attribute name (default {@code ttl})
     */
    @WithName("ttl-attribute")
    @WithDefault("ttl")
    String ttlAttribute();

    /**
     * Opt-in dev/test bootstrapper that creates missing snapshot tables (PAY_PER_REQUEST) and
     * enables TTL on startup when any adapter declares {@code @SnapshotTtl}. Must remain disabled
     * in production environments managed by IaC.
     *
     * @return {@code true} to auto-create tables on startup (default {@code false})
     */
    @WithName("auto-create-table")
    @WithDefault("false")
    boolean autoCreateTable();

    /**
     * Maximum concurrent in-flight conditional {@code PutItem} calls issued by
     * {@code persistBatchIgnore}.
     *
     * @return maximum concurrency (default {@code 16})
     */
    @WithName("max-concurrency")
    @WithDefault("16")
    int maxConcurrency();

    /**
     * Maximum retry attempts for DynamoDB {@code BatchWriteItem} {@code unprocessedItems}.
     *
     * @return maximum retry attempts (default {@code 5})
     */
    @WithName("batch-retry-max-attempts")
    @WithDefault("5")
    int batchRetryMaxAttempts();
}
