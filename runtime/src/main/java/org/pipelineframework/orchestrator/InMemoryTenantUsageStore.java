package org.pipelineframework.orchestrator;

import java.time.Duration;
import java.util.Comparator;
import java.util.List;
import java.util.Objects;
import java.util.OptionalLong;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import jakarta.enterprise.context.ApplicationScoped;

import io.smallrye.mutiny.Uni;

/**
 * Thread-safe in-memory {@link TenantUsageStore} default suitable for local runs and unit/component tests.
 * Enforces exact-once deduplication by {@link StepUsageRecord#idempotencyKey()} and tracks
 * consecutive-failure auto-pause state per tenant window.
 */
@ApplicationScoped
public class InMemoryTenantUsageStore implements TenantUsageStore {

    private static final Duration DEFAULT_AUTO_PAUSE_DURATION = Duration.ofMinutes(15);
    private static final int MAX_RETAINED_WINDOWS_PER_TENANT = 2;

    private final ConcurrentHashMap<String, WindowState> windows = new ConcurrentHashMap<>();

    @Override
    public String providerName() {
        return "in-memory";
    }

    @Override
    public int priority() {
        return -100;
    }

    @Override
    public Uni<TenantUsageSnapshot> getWindowUsage(String tenantId, String usageWindowKey) {
        Objects.requireNonNull(tenantId, "tenantId must not be null");
        Objects.requireNonNull(usageWindowKey, "usageWindowKey must not be null");
        return Uni.createFrom().item(() -> {
            WindowState state = windows.get(windowKey(tenantId, usageWindowKey));
            if (state == null) {
                return TenantUsageSnapshot.empty(tenantId, usageWindowKey);
            }
            return state.snapshot();
        });
    }

    @Override
    public Uni<TenantUsageRecordResult> recordStepUsage(StepUsageRecord record, TenantBudgetPolicy policy) {
        Objects.requireNonNull(record, "record must not be null");
        Objects.requireNonNull(policy, "policy must not be null");
        return Uni.createFrom().item(() -> {
            WindowState state = windows.computeIfAbsent(
                windowKey(record.tenantId(), record.usageWindowKey()),
                ignored -> new WindowState(record.tenantId(), record.usageWindowKey()));
            TenantUsageRecordResult result = state.apply(record, policy);
            evictExpiredWindows(record.tenantId());
            return result;
        });
    }

    private void evictExpiredWindows(String tenantId) {
        String prefix = tenantId + "\u0000";
        List<String> tenantWindows = windows.keySet().stream()
            .filter(key -> key.startsWith(prefix))
            .sorted(Comparator.reverseOrder())
            .toList();
        for (int i = MAX_RETAINED_WINDOWS_PER_TENANT; i < tenantWindows.size(); i++) {
            windows.remove(tenantWindows.get(i));
        }
    }

    @Override
    public Uni<Void> clearAutoPause(String tenantId, String usageWindowKey, long nowEpochMs) {
        Objects.requireNonNull(tenantId, "tenantId must not be null");
        Objects.requireNonNull(usageWindowKey, "usageWindowKey must not be null");
        return Uni.createFrom().voidItem().invoke(() -> {
            WindowState state = windows.get(windowKey(tenantId, usageWindowKey));
            if (state != null) {
                state.clearAutoPause(nowEpochMs);
            }
        });
    }

    /** Clears all in-memory usage state (for test isolation). */
    public void clear() {
        windows.clear();
    }

    private static String windowKey(String tenantId, String usageWindowKey) {
        return tenantId + "\u0000" + usageWindowKey;
    }

    private static final class WindowState {
        private final String tenantId;
        private final String usageWindowKey;
        private final Set<String> recordedIdempotencyKeys = ConcurrentHashMap.newKeySet();
        private long workerWallMs;
        private long workerMbMs;
        private long transitions;
        private long finishedItems;
        private int consecutiveFailures;
        private OptionalLong autoPausedUntilEpochMs = OptionalLong.empty();
        private long updatedAtEpochMs;

        private WindowState(String tenantId, String usageWindowKey) {
            this.tenantId = tenantId;
            this.usageWindowKey = usageWindowKey;
        }

        synchronized TenantUsageSnapshot snapshot() {
            return new TenantUsageSnapshot(
                tenantId,
                usageWindowKey,
                workerWallMs,
                workerMbMs,
                transitions,
                finishedItems,
                consecutiveFailures,
                autoPausedUntilEpochMs,
                updatedAtEpochMs);
        }

        synchronized TenantUsageRecordResult apply(StepUsageRecord record, TenantBudgetPolicy policy) {
            if (!recordedIdempotencyKeys.add(record.idempotencyKey())) {
                return new TenantUsageRecordResult(false, snapshot(), false);
            }
            workerWallMs = saturateAdd(workerWallMs, record.workerWallMs());
            workerMbMs = saturateAdd(workerMbMs, record.workerMbMs());
            transitions = saturateAdd(transitions, record.transitions());
            finishedItems = saturateAdd(finishedItems, record.finishedItemDelta());
            updatedAtEpochMs = Math.max(updatedAtEpochMs, record.timestampEpochMs());

            boolean autoPauseTriggered = false;
            if (record.status().resetsConsecutiveFailureStreak()) {
                consecutiveFailures = 0;
            } else if (record.status().countsAsConsecutiveFailure()) {
                consecutiveFailures = consecutiveFailures == Integer.MAX_VALUE
                    ? Integer.MAX_VALUE
                    : consecutiveFailures + 1;
                if (policy.maxConsecutiveFailures().isPresent()
                    && consecutiveFailures >= policy.maxConsecutiveFailures().getAsInt()) {
                    Duration pauseDuration = policy.consecutiveFailurePauseDuration()
                        .orElse(DEFAULT_AUTO_PAUSE_DURATION);
                    long pauseUntil = saturateAdd(record.timestampEpochMs(), pauseDuration.toMillis());
                    autoPausedUntilEpochMs = OptionalLong.of(
                        Math.max(autoPausedUntilEpochMs.orElse(0L), pauseUntil));
                    autoPauseTriggered = true;
                }
            }
            return new TenantUsageRecordResult(true, snapshot(), autoPauseTriggered);
        }

        synchronized void clearAutoPause(long nowEpochMs) {
            consecutiveFailures = 0;
            autoPausedUntilEpochMs = OptionalLong.empty();
            updatedAtEpochMs = Math.max(updatedAtEpochMs, nowEpochMs);
        }

        private static long saturateAdd(long a, long b) {
            long r = a + b;
            return r < 0L ? Long.MAX_VALUE : r;
        }
    }
}
