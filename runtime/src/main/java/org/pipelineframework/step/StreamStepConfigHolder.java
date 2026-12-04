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

package org.pipelineframework.step;

import java.util.Objects;
import java.util.Optional;
import java.util.function.Supplier;

/**
 * Thread-scoped holder capturing the active {@link Configurable} step while a stream-capable
 * side-effect step assembles its {@code Multi} pipeline inside {@code PipelineStepExecutor}.
 *
 * <p>Stream-capable service implementations (such as demand-driven batched persistence) capture the
 * active configuration at stream-assembly time so singleton chunks, uncommitted batch writes, and
 * per-item fallback writes apply the step's configured retry policy without replaying committed
 * items.</p>
 */
public final class StreamStepConfigHolder {

    private static final ThreadLocal<Configurable> CURRENT = new ThreadLocal<>();

    private StreamStepConfigHolder() {
    }

    /**
     * Returns the currently scoped {@link Configurable} step if stream assembly is active on this
     * thread.
     *
     * @return optional active step configuration owner
     */
    public static Optional<Configurable> current() {
        return Optional.ofNullable(CURRENT.get());
    }

    /**
     * Executes {@code action} with {@code step} bound as the current stream-step configuration
     * owner, restoring any previous binding on exit.
     *
     * @param step active configurable step (may be null to clear binding for the scope)
     * @param action stream assembly action
     * @param <T> action return type
     * @return result of {@code action}
     */
    public static <T> T call(Configurable step, Supplier<T> action) {
        Objects.requireNonNull(action, "action must not be null");
        Configurable previous = CURRENT.get();
        if (step == null) {
            CURRENT.remove();
        } else {
            CURRENT.set(step);
        }
        try {
            return action.get();
        } finally {
            if (previous == null) {
                CURRENT.remove();
            } else {
                CURRENT.set(previous);
            }
        }
    }
}
