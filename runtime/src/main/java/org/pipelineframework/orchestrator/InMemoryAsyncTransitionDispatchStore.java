package org.pipelineframework.orchestrator;

import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import jakarta.enterprise.context.ApplicationScoped;

import io.smallrye.mutiny.Uni;

/**
 * Thread-safe in-memory {@link AsyncTransitionDispatchStore} for local runs and unit/component tests.
 */
@ApplicationScoped
public class InMemoryAsyncTransitionDispatchStore implements AsyncTransitionDispatchStore {

    private final ConcurrentHashMap<String, AsyncTransitionDispatchRecord> records = new ConcurrentHashMap<>();

    @Override
    public String providerName() {
        return "in-memory";
    }

    @Override
    public int priority() {
        return -100;
    }

    @Override
    public Uni<Boolean> reserveDispatch(AsyncTransitionDispatchRecord record) {
        Objects.requireNonNull(record, "record must not be null");
        return Uni.createFrom().item(() -> records.putIfAbsent(record.storageKey(), record) == null);
    }

    @Override
    public Uni<Optional<AsyncTransitionDispatchRecord>> findDispatch(
        String tenantId,
        String executionId,
        String transitionKey
    ) {
        String key = AsyncTransitionDispatchRecord.storageKeyFor(tenantId, executionId, transitionKey);
        return Uni.createFrom().item(() -> Optional.ofNullable(records.get(key)));
    }

    @Override
    public Uni<Boolean> markSettled(String tenantId, String executionId, String transitionKey, long settledAtEpochMs) {
        String key = AsyncTransitionDispatchRecord.storageKeyFor(tenantId, executionId, transitionKey);
        return Uni.createFrom().item(() -> {
            final boolean[] transitioned = {false};
            records.computeIfPresent(key, (ignored, current) -> {
                if (current.settled()) {
                    return current;
                }
                transitioned[0] = true;
                return current.markSettled(settledAtEpochMs);
            });
            return transitioned[0];
        });
    }

    @Override
    public Uni<List<AsyncTransitionDispatchRecord>> findExpiredUnsettled(long nowEpochMs, int limit) {
        int capped = Math.max(1, limit);
        return Uni.createFrom().item(() -> records.values().stream()
            .filter(record -> !record.settled() && record.deadlineEpochMs() <= nowEpochMs)
            .limit(capped)
            .toList());
    }

    public void clear() {
        records.clear();
    }
}
