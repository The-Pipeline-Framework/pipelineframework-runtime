/*
 * Copyright (c) 2026 Mariano Barcia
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

package org.pipelineframework.runtime.parallel;

import java.util.Optional;

import org.pipelineframework.runtime.core.RuntimeAdapters;

/**
 * Holds the active structured parallel arm scope (for example {@code fetch-context.par.spec})
 * so per-arm Query capture keys and connector execution attribution remain deterministically
 * isolated without altering the durable {@code PipelineExecutionContext} record shape (ADR-0098).
 */
public final class ParallelArmScopeHolder {

    private static final String CONTEXT_KEY = ParallelArmScopeHolder.class.getName() + ".scope";

    private ParallelArmScopeHolder() {
    }

    /**
     * Returns the current parallel arm scope, if executing inside a {@code .par} arm.
     *
     * @return active arm scope
     */
    public static Optional<String> get() {
        Object value = RuntimeAdapters.executionContext(CONTEXT_KEY, Object.class);
        if (value instanceof String scope && !scope.isBlank()) {
            return Optional.of(scope);
        }
        return Optional.empty();
    }

    /**
     * Installs the parallel arm scope for the current execution context.
     *
     * @param scope arm scope identifier, or blank/null to clear
     */
    public static void set(String scope) {
        if (scope == null || scope.isBlank()) {
            RuntimeAdapters.clearExecutionContext(CONTEXT_KEY);
            return;
        }
        RuntimeAdapters.setExecutionContext(CONTEXT_KEY, scope.trim());
    }

    /**
     * Clears the parallel arm scope from the current execution context.
     */
    public static void clear() {
        RuntimeAdapters.clearExecutionContext(CONTEXT_KEY);
    }
}
