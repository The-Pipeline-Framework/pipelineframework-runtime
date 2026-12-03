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

import java.util.List;
import java.util.Objects;
import jakarta.persistence.PersistenceException;

/**
 * Signals that a non-atomic sequential batch fallback committed a leading prefix of entities
 * before failing on a subsequent entity, allowing callers to emit committed progress without
 * replaying already-committed inserts.
 */
public final class PartialBatchPersistenceException extends PersistenceException {

    private final List<?> committedEntities;
    private final int failedIndex;

    public PartialBatchPersistenceException(List<?> committedEntities, int failedIndex, Throwable cause) {
        super(
            "Sequential persistence batch fallback failed at index " + failedIndex
                + " after committing " + (committedEntities == null ? 0 : committedEntities.size()) + " entity(ies)",
            Objects.requireNonNull(cause, "cause must not be null"));
        this.committedEntities = committedEntities == null ? List.of() : List.copyOf(committedEntities);
        this.failedIndex = failedIndex;
    }

    /** Returns the unmodifiable prefix of entities already committed before the failure. */
    public List<?> committedEntities() {
        return committedEntities;
    }

    /** Returns the zero-based batch index of the entity that failed. */
    public int failedIndex() {
        return failedIndex;
    }
}
