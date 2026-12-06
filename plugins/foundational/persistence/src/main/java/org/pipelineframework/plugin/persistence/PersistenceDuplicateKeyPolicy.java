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

package org.pipelineframework.plugin.persistence;

import java.util.Locale;

/**
 * Validated duplicate-key handling policies for {@link PersistenceService}.
 */
enum PersistenceDuplicateKeyPolicy {
    FAIL,
    IGNORE,
    UPSERT;

    /**
     * Parses a configured {@code persistence.duplicate-key} value, defaulting to {@link #FAIL}
     * when absent or blank and failing fast on unknown values so typos never silently downgrade
     * duplicate-key behaviour.
     *
     * @param value configured policy value (may be {@code null} or blank)
     * @return resolved policy
     * @throws IllegalStateException if a non-blank value does not match {@code fail}, {@code ignore},
     *         or {@code upsert}
     */
    static PersistenceDuplicateKeyPolicy fromConfig(String value) {
        if (value == null || value.isBlank()) {
            return FAIL;
        }
        String normalized = value.trim().replace('-', '_').toUpperCase(Locale.ROOT);
        for (PersistenceDuplicateKeyPolicy policy : values()) {
            if (policy.name().equals(normalized)) {
                return policy;
            }
        }
        throw new IllegalStateException(
            "Unknown persistence.duplicate-key value '" + value
                + "'. Supported values are fail, ignore, and upsert.");
    }
}
