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
import java.util.Objects;
import java.util.Optional;
import java.util.regex.Pattern;

/**
 * Resolves the target DynamoDB table name for a persisted entity type (ADR-0105).
 *
 * <p>Keeps single-table default and per-entity table promotion behind a single configuration seam
 * without altering key encoding or application code.</p>
 */
final class DynamoDbTableResolver {

    private static final Pattern VALID_TABLE_NAME = Pattern.compile("[A-Za-z0-9_.-]{3,255}");

    private DynamoDbTableResolver() {
    }

    static Optional<String> resolveTable(DynamoDbPersistenceConfig config, String entityType) {
        Objects.requireNonNull(entityType, "entityType must not be null");
        if (config == null) {
            return Optional.empty();
        }
        String baseName = "";
        Map<String, String> overrides = config.entityTables();
        if (overrides != null) {
            String override = overrides.get(entityType);
            if (override != null && !override.isBlank()) {
                baseName = override.trim();
            }
        }
        if (baseName.isBlank() && config.table() != null && config.table().isPresent()) {
            String shared = config.table().get().trim();
            if (!shared.isBlank()) {
                baseName = shared;
            }
        }
        if (baseName.isBlank()) {
            return Optional.empty();
        }
        String prefix = config.tablePrefix() != null
            ? config.tablePrefix().map(String::trim).orElse("")
            : "";
        String fullName = prefix + baseName;
        if (!VALID_TABLE_NAME.matcher(fullName).matches()) {
            throw new IllegalArgumentException(
                "Invalid DynamoDB table name '" + fullName + "' resolved for entity '" + entityType
                    + "': expected 3..255 characters matching [A-Za-z0-9_.-].");
        }
        return Optional.of(fullName);
    }

    static String requireTable(DynamoDbPersistenceConfig config, String entityType) {
        return resolveTable(config, entityType).orElseThrow(() -> new IllegalStateException(
            "No DynamoDB table configured for entity '" + entityType
                + "'. Set persistence.dynamodb.table or persistence.dynamodb.entity-tables."
                + entityType + "."));
    }
}
