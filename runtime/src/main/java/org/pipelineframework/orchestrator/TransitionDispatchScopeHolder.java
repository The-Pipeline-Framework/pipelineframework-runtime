package org.pipelineframework.orchestrator;

import java.util.Objects;
import java.util.Optional;

import org.pipelineframework.runtime.core.RuntimeAdapters;

/**
 * Execution-context carrier for {@link TransitionDispatchScope} during standard transition execution.
 *
 * <p>Delegates to {@link RuntimeAdapters} so Quarkus/Vert.x reactive execution stores the scope in
 * Vert.x {@code ContextLocal} rather than a raw {@link ThreadLocal}, falling back to a cleaned
 * thread-local map only when no Vert.x context is active.</p>
 */
public final class TransitionDispatchScopeHolder {

    private static final String CONTEXT_KEY = TransitionDispatchScopeHolder.class.getName() + ".scope";

    private TransitionDispatchScopeHolder() {
    }

    public static Optional<TransitionDispatchScope> get() {
        return Optional.ofNullable(RuntimeAdapters.executionContext(CONTEXT_KEY, TransitionDispatchScope.class));
    }

    public static void set(TransitionDispatchScope scope) {
        RuntimeAdapters.setExecutionContext(CONTEXT_KEY, Objects.requireNonNull(scope, "scope must not be null"));
    }

    public static void clear() {
        RuntimeAdapters.clearExecutionContext(CONTEXT_KEY);
    }
}
