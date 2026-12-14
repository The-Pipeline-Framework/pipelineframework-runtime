package org.pipelineframework.orchestrator;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.YearMonth;
import java.time.ZoneOffset;
import java.util.Comparator;
import java.util.Locale;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.concurrent.TimeUnit;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.inject.Instance;
import jakarta.inject.Inject;

import io.smallrye.mutiny.Uni;
import org.jboss.logging.Logger;

/**
 * Single authoritative Coordinator choke point for resolving multi-tenant budget policies,
 * evaluating real-time windowed usage ceilings, recording immutable {@link StepUsageRecord}
 * observations into {@link TenantUsageStore}, and publishing the exact same record to
 * {@link StepUsageSink} with zero duplicate telemetry paths.
 */
@ApplicationScoped
public class CoordinatorStepUsageRecorder {

    private static final Logger LOG = Logger.getLogger(CoordinatorStepUsageRecorder.class);
    private static final long BLOCKING_IO_TIMEOUT_MS = 5_000L;
    private static final int DEFAULT_PAYLOAD_CAP_BYTES = 65_536;
    private static final int DEFAULT_WORKER_MEMORY_MB = 512;

    @Inject
    PipelineOrchestratorConfig orchestratorConfig;

    @Inject
    PipelineOrchestratorBudgetsConfig budgetsConfig;

    @Inject
    Instance<TenantBudgetPolicyProvider> policyProviders;

    @Inject
    Instance<TenantUsageStore> usageStores;

    @Inject
    Instance<StepUsageSink> usageSinks;

    private final TenantBudgetPolicyProvider directPolicyProvider;
    private final TenantUsageStore directUsageStore;
    private final StepUsageSink directUsageSink;
    private final Clock clock;

    public CoordinatorStepUsageRecorder() {
        this(null, null, null, null, null, Clock.systemUTC());
    }

    public CoordinatorStepUsageRecorder(
        PipelineOrchestratorConfig orchestratorConfig,
        TenantBudgetPolicyProvider directPolicyProvider,
        TenantUsageStore directUsageStore,
        StepUsageSink directUsageSink,
        Clock clock
    ) {
        this(orchestratorConfig, null, directPolicyProvider, directUsageStore, directUsageSink, clock);
    }

    public CoordinatorStepUsageRecorder(
        PipelineOrchestratorConfig orchestratorConfig,
        PipelineOrchestratorBudgetsConfig budgetsConfig,
        TenantBudgetPolicyProvider directPolicyProvider,
        TenantUsageStore directUsageStore,
        StepUsageSink directUsageSink,
        Clock clock
    ) {
        this.orchestratorConfig = orchestratorConfig;
        this.budgetsConfig = budgetsConfig;
        this.directPolicyProvider = directPolicyProvider;
        this.directUsageStore = directUsageStore;
        this.directUsageSink = directUsageSink;
        this.clock = clock == null ? Clock.systemUTC() : clock;
    }

    /**
     * Resolves the active {@link TenantBudgetPolicy} for a tenant.
     *
     * @param tenantId tenant identifier
     * @return resolved policy
     */
    public Uni<TenantBudgetPolicy> resolvePolicy(String tenantId) {
        String normalizedTenant = normalizeTenant(tenantId);
        Optional<String> scopeId = configuredScopeId();
        return activePolicyProvider().resolve(normalizedTenant, scopeId);
    }

    /**
     * Synchronous policy lookup for non-reactive admission hooks (bounded timeout).
     *
     * @param tenantId tenant identifier
     * @return resolved policy
     */
    public TenantBudgetPolicy resolvePolicyBlocking(String tenantId) {
        return resolvePolicy(tenantId)
            .await().atMost(Duration.ofMillis(BLOCKING_IO_TIMEOUT_MS));
    }

    /**
     * Evaluates windowed compute, item, transition, and auto-pause admission ceilings for a tenant
     * against the current UTC usage window.
     *
     * @param tenantId tenant identifier
     * @return canonical {@link ControlPlaneRejectionCode} when denied, or empty when admitted
     */
    public Uni<Optional<String>> evaluateAdmission(String tenantId) {
        long now = clock.millis();
        String windowKey = StepUsageRecord.calendarMonthUtcWindow(now);
        String normalizedTenant = normalizeTenant(tenantId);
        return resolvePolicy(normalizedTenant).chain(policy -> {
            if (policy.admissionState() == TenantAdmissionState.PAUSED) {
                return Uni.createFrom().item(Optional.of(ControlPlaneRejectionCode.TENANT_EXECUTION_PAUSED));
            }
            if (policy.admissionState() == TenantAdmissionState.THROTTLED_BUDGET_EXCEEDED) {
                return Uni.createFrom().item(Optional.of(ControlPlaneRejectionCode.THROTTLED_BUDGET_EXCEEDED));
            }
            if (!requiresUsageStoreRead(policy)) {
                return Uni.createFrom().item(Optional.empty());
            }
            TenantUsageStore store = activeUsageStore();
            return store.getWindowUsage(normalizedTenant, windowKey)
                .chain(snapshot -> {
                    Optional<String> rejection = snapshot.evaluateAdmissionRejection(policy, now);
                    if (rejection.isPresent()) {
                        return Uni.createFrom().item(rejection);
                    }
                    if (shouldCheckPreviousWindowPause(policy, snapshot, now)) {
                        String previousWindow = YearMonth.parse(windowKey).minusMonths(1).toString();
                        return store.getWindowUsage(normalizedTenant, previousWindow)
                            .map(prev -> prev.autoPausedUntilEpochMs().isPresent()
                                    && prev.autoPausedUntilEpochMs().getAsLong() > now
                                ? Optional.of(ControlPlaneRejectionCode.TENANT_CONSECUTIVE_FAILURE_PAUSED)
                                : Optional.empty());
                    }
                    return Uni.createFrom().item(Optional.empty());
                });
        });
    }

    /**
     * Synchronous windowed budget and auto-pause admission check for {@link LocalControlPlaneAdmissionPolicy}.
     *
     * @param tenantId tenant identifier
     * @return canonical rejection code when denied, or empty when allowed
     */
    public Optional<String> evaluateAdmissionBlocking(String tenantId) {
        return evaluateAdmission(tenantId)
            .await().atMost(Duration.ofMillis(BLOCKING_IO_TIMEOUT_MS));
    }

    /**
     * Resolves the effective transition payload byte cap for a tenant.
     * Returns {@code 0} only when explicitly disabled in both regional and tenant policy.
     *
     * @param tenantId tenant identifier
     * @return effective max transition payload bytes (or 0 if disabled)
     */
    public int effectiveMaxTransitionPayloadBytes(String tenantId) {
        return clampPayloadCap(regionalPayloadCapBytes(), resolvePolicyBlocking(tenantId));
    }

    /**
     * Reactive counterpart of {@link #effectiveMaxTransitionPayloadBytes(String)} safe for event-loop threads.
     *
     * @param tenantId tenant identifier
     * @return effective max transition payload bytes (or 0 if disabled)
     */
    public Uni<Integer> effectiveMaxTransitionPayloadBytesAsync(String tenantId) {
        int regionalCap = regionalPayloadCapBytes();
        return resolvePolicy(tenantId).map(policy -> clampPayloadCap(regionalCap, policy));
    }

    private static int clampPayloadCap(int regionalCap, TenantBudgetPolicy policy) {
        if (policy.maxTransitionPayloadBytes().isPresent()) {
            int tenantCap = policy.maxTransitionPayloadBytes().getAsInt();
            return regionalCap > 0 ? Math.min(regionalCap, tenantCap) : tenantCap;
        }
        return regionalCap;
    }

    /**
     * Resolves the effective per-execution step cap for a tenant.
     *
     * @param tenantId tenant identifier
     * @return optional max steps per execution
     */
    public OptionalInt effectiveMaxStepsPerExecution(String tenantId) {
        return resolvePolicyBlocking(tenantId).maxStepsPerExecution();
    }

    /**
     * Reactive counterpart of {@link #effectiveMaxStepsPerExecution(String)} safe for event-loop threads.
     *
     * @param tenantId tenant identifier
     * @return optional max steps per execution
     */
    public Uni<OptionalInt> effectiveMaxStepsPerExecutionAsync(String tenantId) {
        return resolvePolicy(tenantId).map(TenantBudgetPolicy::maxStepsPerExecution);
    }

    /**
     * Resolves the effective per-step max retries for a tenant, clamped to regional max-retries.
     *
     * @param tenantId tenant identifier
     * @param regionalMaxRetries regional orchestrator max retries
     * @return effective max retries
     */
    public int effectiveMaxRetriesPerStep(String tenantId, int regionalMaxRetries) {
        return clampMaxRetries(regionalMaxRetries, resolvePolicyBlocking(tenantId));
    }

    /**
     * Reactive counterpart of {@link #effectiveMaxRetriesPerStep(String, int)} safe for event-loop threads.
     *
     * @param tenantId tenant identifier
     * @param regionalMaxRetries regional orchestrator max retries
     * @return effective max retries
     */
    public Uni<Integer> effectiveMaxRetriesPerStepAsync(String tenantId, int regionalMaxRetries) {
        return resolvePolicy(tenantId).map(policy -> clampMaxRetries(regionalMaxRetries, policy));
    }

    private static int clampMaxRetries(int regionalMaxRetries, TenantBudgetPolicy policy) {
        int boundedRegional = Math.max(0, regionalMaxRetries);
        OptionalInt tenantCap = policy.maxRetriesPerStep();
        return tenantCap.isPresent() ? Math.min(boundedRegional, tenantCap.getAsInt()) : boundedRegional;
    }

    /**
     * Resolves the effective step timeout for a tenant, taking the lower of the regional deadline
     * and any configured per-tenant {@code maxStepTimeout}.
     *
     * @param tenantId tenant identifier
     * @param regionalTimeout regional request timeout
     * @return effective clamped timeout
     */
    public Duration effectiveMaxStepTimeout(String tenantId, Duration regionalTimeout) {
        return clampStepTimeout(regionalTimeout, resolvePolicyBlocking(tenantId));
    }

    /**
     * Reactive counterpart of {@link #effectiveMaxStepTimeout(String, Duration)} safe for event-loop threads.
     *
     * @param tenantId tenant identifier
     * @param regionalTimeout regional request timeout
     * @return effective clamped timeout
     */
    public Uni<Duration> effectiveMaxStepTimeoutAsync(String tenantId, Duration regionalTimeout) {
        return resolvePolicy(tenantId).map(policy -> clampStepTimeout(regionalTimeout, policy));
    }

    /**
     * Clamps {@code regionalTimeout} to any positive {@code maxStepTimeout} on {@code policy}.
     *
     * @param regionalTimeout regional request timeout
     * @param policy resolved tenant budget policy
     * @return effective clamped timeout
     */
    public static Duration clampStepTimeout(Duration regionalTimeout, TenantBudgetPolicy policy) {
        Duration base = regionalTimeout == null || regionalTimeout.isNegative() || regionalTimeout.isZero()
            ? Duration.ofSeconds(30)
            : regionalTimeout;
        Optional<Duration> tenantCap = policy == null ? Optional.empty() : policy.maxStepTimeout();
        if (tenantCap.isPresent() && !tenantCap.get().isZero() && !tenantCap.get().isNegative()
            && tenantCap.get().compareTo(base) < 0) {
            return tenantCap.get();
        }
        return base;
    }

    /**
     * Records one authoritative Coordinator step observation into {@link TenantUsageStore} and
     * publishes the exact same immutable {@link StepUsageRecord} to {@link StepUsageSink}.
     *
     * @param observation raw Coordinator-measured observation
     * @return recorded step usage result
     */
    public Uni<TenantUsageRecordResult> recordStep(StepObservationInput observation) {
        Objects.requireNonNull(observation, "observation must not be null");
        long now = observation.timestampEpochMs() > 0L ? observation.timestampEpochMs() : clock.millis();
        String windowKey = StepUsageRecord.calendarMonthUtcWindow(now);
        String tenantId = normalizeTenant(observation.tenantId());
        return resolvePolicy(tenantId).chain(policy -> {
            OptionalInt memoryMb = resolveWorkerMemoryMb(observation.declaredWorkerMemoryMb(), policy);
            int effectiveMem = memoryMb.orElse(defaultWorkerMemoryMb());
            long workerWallMs = Math.max(0L, observation.workerWallMs());
            long workerMbMs = StepUsageRecord.computeWorkerMbMs(workerWallMs, effectiveMem);
            String idempotencyKey = StepUsageRecord.deterministicIdempotencyKey(
                tenantId,
                observation.executionId(),
                observation.transitionKey(),
                observation.attempt(),
                observation.phase());
            StepUsageRecord record = new StepUsageRecord(
                idempotencyKey,
                tenantId,
                policy.scopeId(),
                observation.pipelineId(),
                observation.contractVersion(),
                observation.releaseVersion(),
                observation.executionId(),
                observation.stepIndex(),
                observation.stepId(),
                observation.attempt(),
                observation.transitionKey(),
                Math.max(1, observation.transitions()),
                workerWallMs,
                memoryMb.isPresent() ? memoryMb : OptionalInt.of(effectiveMem),
                workerMbMs,
                Math.max(0L, observation.requestPayloadBytes()),
                Math.max(0L, observation.responsePayloadBytes()),
                observation.status(),
                Math.max(0L, observation.finishedItemDelta()),
                windowKey,
                now);
            return activeUsageStore().recordStepUsage(record, policy)
                .chain(result -> result.applied()
                    ? publishToSink(record).replaceWith(result)
                    : Uni.createFrom().item(result));
        });
    }

    /**
     * Converts elapsed monotonic nanoseconds to non-negative milliseconds, optionally clamped
     * to a hard step timeout ceiling.
     *
     * @param startNanos start {@link System#nanoTime()}
     * @param endNanos end {@link System#nanoTime()}
     * @param hardTimeout optional hard timeout ceiling
     * @return measured wall ms
     */
    public static long elapsedWallMs(long startNanos, long endNanos, Optional<Duration> hardTimeout) {
        long elapsedMs = Math.max(0L, TimeUnit.NANOSECONDS.toMillis(Math.max(0L, endNanos - startNanos)));
        if (hardTimeout != null && hardTimeout.isPresent() && !hardTimeout.get().isNegative()) {
            return Math.min(elapsedMs, hardTimeout.get().toMillis());
        }
        return elapsedMs;
    }

    public TenantUsageStore activeUsageStore() {
        if (directUsageStore != null) {
            return directUsageStore;
        }
        String configured = configuredUsageStoreName();
        if (usageStores != null) {
            Optional<TenantUsageStore> matched = usageStores.stream()
                .filter(store -> configured.equals(store.providerName().toLowerCase(Locale.ROOT)))
                .max(Comparator.comparingInt(TenantUsageStore::priority));
            if (matched.isPresent()) {
                return matched.get();
            }
        }
        if ("in-memory".equals(configured)) {
            return FallbackHolders.IN_MEMORY_STORE;
        }
        throw new IllegalStateException(
            "Configured pipeline.orchestrator.budgets.usage-store='" + configured
                + "' is not available on the classpath.");
    }

    public TenantBudgetPolicyProvider activePolicyProvider() {
        if (directPolicyProvider != null) {
            return directPolicyProvider;
        }
        String configured = configuredPolicyProviderName();
        if (policyProviders != null) {
            Optional<TenantBudgetPolicyProvider> matched = policyProviders.stream()
                .filter(provider -> configured.equals(provider.providerName().toLowerCase(Locale.ROOT)))
                .max(Comparator.comparingInt(TenantBudgetPolicyProvider::priority));
            if (matched.isPresent()) {
                return matched.get();
            }
            Optional<TenantBudgetPolicyProvider> highest = policyProviders.stream()
                .max(Comparator.comparingInt(TenantBudgetPolicyProvider::priority));
            if (highest.isPresent()) {
                return highest.get();
            }
        }
        return new ConfigTenantBudgetPolicyProvider(budgetsConfig);
    }

    public StepUsageSink activeUsageSink() {
        if (directUsageSink != null) {
            return directUsageSink;
        }
        String configured = configuredUsageSinkName();
        if (usageSinks != null) {
            Optional<StepUsageSink> matched = usageSinks.stream()
                .filter(sink -> configured.equals(sink.providerName().toLowerCase(Locale.ROOT)))
                .max(Comparator.comparingInt(StepUsageSink::priority));
            if (matched.isPresent()) {
                return matched.get();
            }
        }
        return FallbackHolders.NOOP_SINK;
    }

    private Uni<Void> publishToSink(StepUsageRecord record) {
        return Uni.createFrom().deferred(() -> activeUsageSink().publish(record))
            .onFailure().recoverWithUni(failure -> {
                LOG.warnf(failure,
                    "Failed to publish StepUsageRecord idempotencyKey=%s tenant=%s executionId=%s",
                    record.idempotencyKey(), record.tenantId(), record.executionId());
                return Uni.createFrom().voidItem();
            });
    }

    private static boolean shouldCheckPreviousWindowPause(
        TenantBudgetPolicy policy,
        TenantUsageSnapshot currentSnapshot,
        long nowEpochMs
    ) {
        if (policy.maxConsecutiveFailures().isEmpty() || currentSnapshot.autoPausedUntilEpochMs().isPresent()) {
            return false;
        }
        long pauseWindowMs = policy.consecutiveFailurePauseDuration()
            .orElse(Duration.ofMinutes(15))
            .toMillis();
        Instant nowInstant = Instant.ofEpochMilli(nowEpochMs);
        long startOfMonthMs = YearMonth.from(nowInstant.atZone(ZoneOffset.UTC))
            .atDay(1).atStartOfDay(ZoneOffset.UTC).toInstant().toEpochMilli();
        return nowEpochMs >= startOfMonthMs && (nowEpochMs - startOfMonthMs) <= pauseWindowMs;
    }

    private OptionalInt resolveWorkerMemoryMb(OptionalInt declared, TenantBudgetPolicy policy) {
        if (declared != null && declared.isPresent() && declared.getAsInt() > 0) {
            return declared;
        }
        if (policy.defaultWorkerMemoryMb().isPresent()) {
            return policy.defaultWorkerMemoryMb();
        }
        int regional = defaultWorkerMemoryMb();
        return regional > 0 ? OptionalInt.of(regional) : OptionalInt.empty();
    }

    private boolean requiresUsageStoreRead(TenantBudgetPolicy policy) {
        return policy.maxWindowWorkerWallMs().isPresent()
            || policy.maxWindowWorkerMbMs().isPresent()
            || policy.maxWindowFinishedItems().isPresent()
            || policy.maxWindowTransitions().isPresent()
            || policy.maxConsecutiveFailures().isPresent();
    }

    private int regionalPayloadCapBytes() {
        PipelineOrchestratorBudgetsConfig budgets = budgetsConfig();
        if (budgets == null) {
            return DEFAULT_PAYLOAD_CAP_BYTES;
        }
        return Math.max(0, budgets.maxTransitionPayloadBytes());
    }

    private int defaultWorkerMemoryMb() {
        PipelineOrchestratorBudgetsConfig budgets = budgetsConfig();
        if (budgets == null) {
            return DEFAULT_WORKER_MEMORY_MB;
        }
        return Math.max(1, budgets.defaultWorkerMemoryMb());
    }

    private Optional<String> configuredScopeId() {
        PipelineOrchestratorBudgetsConfig budgets = budgetsConfig();
        if (budgets == null || budgets.scopeId() == null) {
            return Optional.empty();
        }
        return budgets.scopeId().map(String::trim).filter(s -> !s.isEmpty());
    }

    private String configuredUsageStoreName() {
        PipelineOrchestratorBudgetsConfig budgets = budgetsConfig();
        if (budgets == null || budgets.usageStore() == null || budgets.usageStore().isBlank()) {
            return "in-memory";
        }
        return budgets.usageStore().trim().toLowerCase(Locale.ROOT);
    }

    private String configuredPolicyProviderName() {
        PipelineOrchestratorBudgetsConfig budgets = budgetsConfig();
        if (budgets == null || budgets.policyProvider() == null || budgets.policyProvider().isBlank()) {
            return "config";
        }
        return budgets.policyProvider().trim().toLowerCase(Locale.ROOT);
    }

    private String configuredUsageSinkName() {
        PipelineOrchestratorBudgetsConfig budgets = budgetsConfig();
        if (budgets == null || budgets.usageSink() == null || budgets.usageSink().isBlank()) {
            return "noop";
        }
        return budgets.usageSink().trim().toLowerCase(Locale.ROOT);
    }

    private PipelineOrchestratorBudgetsConfig budgetsConfig() {
        return budgetsConfig;
    }

    private String normalizeTenant(String tenantId) {
        if (tenantId != null && !tenantId.isBlank()) {
            return tenantId.trim();
        }
        if (orchestratorConfig != null && orchestratorConfig.defaultTenant() != null
            && !orchestratorConfig.defaultTenant().isBlank()) {
            return orchestratorConfig.defaultTenant().trim();
        }
        return "default";
    }

    private static final class FallbackHolders {
        private static final InMemoryTenantUsageStore IN_MEMORY_STORE = new InMemoryTenantUsageStore();
        private static final NoopStepUsageSink NOOP_SINK = new NoopStepUsageSink();
    }

    /**
     * Coordinator-measured inputs for producing one authoritative {@link StepUsageRecord}.
     */
    public record StepObservationInput(
        String tenantId,
        String pipelineId,
        String contractVersion,
        String releaseVersion,
        String executionId,
        int stepIndex,
        Optional<String> stepId,
        int attempt,
        String transitionKey,
        String phase,
        int transitions,
        long workerWallMs,
        OptionalInt declaredWorkerMemoryMb,
        long requestPayloadBytes,
        long responsePayloadBytes,
        StepUsageStatus status,
        long finishedItemDelta,
        long timestampEpochMs
    ) {
    }
}
