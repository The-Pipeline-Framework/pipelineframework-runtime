package org.pipelineframework.orchestrator;

import java.util.List;
import java.util.Optional;

import io.smallrye.mutiny.Uni;

/**
 * Store backing immutable pre-send asynchronous worker dispatch fences and callback settlement.
 */
public interface AsyncTransitionDispatchStore {

    default String providerName() {
        return "in-memory";
    }

    default int priority() {
        return 0;
    }

    /**
     * Atomically reserves a pre-send dispatch fence. Returns {@code false} if a dispatch record
     * already exists for {@link AsyncTransitionDispatchRecord#storageKey()} (ADR-0014 fail-closed).
     */
    Uni<Boolean> reserveDispatch(AsyncTransitionDispatchRecord record);

    /** Looks up a dispatch record by its fence coordinates. */
    Uni<Optional<AsyncTransitionDispatchRecord>> findDispatch(
        String tenantId,
        String executionId,
        String transitionKey
    );

    /**
     * Atomically marks a dispatch record settled. Returns {@code true} only for the first settlement
     * (either worker callback or timeout sweep).
     */
    Uni<Boolean> markSettled(String tenantId, String executionId, String transitionKey, long settledAtEpochMs);

    /** Finds unsettled dispatches whose {@code deadlineEpochMs <= nowEpochMs}. */
    Uni<List<AsyncTransitionDispatchRecord>> findExpiredUnsettled(long nowEpochMs, int limit);
}
