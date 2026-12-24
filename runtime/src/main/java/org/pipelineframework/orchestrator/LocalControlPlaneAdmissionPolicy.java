package org.pipelineframework.orchestrator;

import java.time.Clock;
import java.time.Duration;
import java.util.List;
import java.util.Locale;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.inject.Instance;
import jakarta.inject.Inject;

import io.smallrye.mutiny.Uni;
import org.jboss.logging.Logger;
import org.pipelineframework.awaitable.admission.AwaitAdmissionAcquireResult;
import org.pipelineframework.awaitable.admission.AwaitAdmissionOwner;
import org.pipelineframework.awaitable.admission.AwaitAdmissionReservation;
import org.pipelineframework.awaitable.admission.AwaitAdmissionScope;
import org.pipelineframework.awaitable.admission.AwaitAdmissionStore;
import org.pipelineframework.config.PipelineStepConfig;

/**
 * Control-plane tenant admission and per-tenant transition quota policy.
 * Supports either in-process counting (default) or distributed fixed-slot leases backed by
 * {@link AwaitAdmissionStore} so multiple coordinator instances share one enforceable per-tenant cap.
 */
@ApplicationScoped
public class LocalControlPlaneAdmissionPolicy implements ControlPlaneAdmissionPolicy {

    private static final Logger LOG = Logger.getLogger(LocalControlPlaneAdmissionPolicy.class);
    static final String TRANSITION_QUOTA_PIPELINE = "__tpf_transition_quota__";
    static final String TRANSITION_QUOTA_STEP = "__tenant__";
    private static final String NON_SHARED_STORE_PROVIDER = "in-memory";
    private static final long DISTRIBUTED_IO_TIMEOUT_MS = 5_000L;
    private static final long DEFAULT_LEASE_MS = 180_000L;
    private static final long MIN_LEASE_MS = 2_000L;
    private static final long MAX_LEASE_SAFETY_MARGIN_MS = 10_000L;

    @Inject
    PipelineOrchestratorConfig orchestratorConfig;

    @Inject
    PipelineStepConfig stepConfig;

    @Inject
    Instance<AwaitAdmissionStore> admissionStores;

    @Inject
    CoordinatorStepUsageRecorder stepUsageRecorder;

    private final AwaitAdmissionStore directStore;
    private final CoordinatorStepUsageRecorder directStepUsageRecorder;
    private final Clock clock;
    private final long distributedIoTimeoutMs;
    private final ConcurrentHashMap<String, Integer> activeTransitionsByTenant = new ConcurrentHashMap<>();

    public LocalControlPlaneAdmissionPolicy() {
        this(null, null, null, Clock.systemUTC(), DISTRIBUTED_IO_TIMEOUT_MS);
    }

    public LocalControlPlaneAdmissionPolicy(PipelineOrchestratorConfig orchestratorConfig) {
        this(orchestratorConfig, null, null, Clock.systemUTC(), DISTRIBUTED_IO_TIMEOUT_MS);
    }

    LocalControlPlaneAdmissionPolicy(
        PipelineOrchestratorConfig orchestratorConfig,
        AwaitAdmissionStore directStore,
        Clock clock
    ) {
        this(orchestratorConfig, directStore, null, clock, DISTRIBUTED_IO_TIMEOUT_MS);
    }

    LocalControlPlaneAdmissionPolicy(
        PipelineOrchestratorConfig orchestratorConfig,
        AwaitAdmissionStore directStore,
        Clock clock,
        long distributedIoTimeoutMs
    ) {
        this(orchestratorConfig, directStore, null, clock, distributedIoTimeoutMs);
    }

    public LocalControlPlaneAdmissionPolicy(
        PipelineOrchestratorConfig orchestratorConfig,
        AwaitAdmissionStore directStore,
        CoordinatorStepUsageRecorder directStepUsageRecorder,
        Clock clock,
        long distributedIoTimeoutMs
    ) {
        this.orchestratorConfig = orchestratorConfig;
        this.directStore = directStore;
        this.directStepUsageRecorder = directStepUsageRecorder;
        this.clock = clock == null ? Clock.systemUTC() : clock;
        this.distributedIoTimeoutMs = Math.max(10L, distributedIoTimeoutMs);
    }

    @Override
    public ControlPlaneAdmissionDecision admit(ControlPlaneAdmissionRequest request) {
        Optional<ControlPlaneAdmissionDecision> precheck = precheckDecision(request);
        if (precheck.isPresent()) {
            return precheck.get();
        }
        String tenantId = effectiveTenantId(request);
        if (requiresBudgetEvaluation(request)) {
            CoordinatorStepUsageRecorder recorder = activeStepUsageRecorder();
            if (recorder != null) {
                Optional<String> budgetRejection = recorder.evaluateAdmissionBlocking(tenantId);
                if (budgetRejection.isPresent()) {
                    return denyBudget(tenantId, budgetRejection.get());
                }
            }
        }
        return ControlPlaneAdmissionDecision.allow();
    }

    @Override
    public Uni<ControlPlaneAdmissionDecision> admitAsync(ControlPlaneAdmissionRequest request) {
        Optional<ControlPlaneAdmissionDecision> precheck = precheckDecision(request);
        if (precheck.isPresent()) {
            return Uni.createFrom().item(precheck.get());
        }
        String tenantId = effectiveTenantId(request);
        if (requiresBudgetEvaluation(request)) {
            CoordinatorStepUsageRecorder recorder = activeStepUsageRecorder();
            if (recorder != null) {
                return recorder.evaluateAdmission(tenantId)
                    .map(rejection -> rejection
                        .map(code -> denyBudget(tenantId, code))
                        .orElseGet(ControlPlaneAdmissionDecision::allow));
            }
        }
        return Uni.createFrom().item(ControlPlaneAdmissionDecision.allow());
    }

    private Optional<ControlPlaneAdmissionDecision> precheckDecision(ControlPlaneAdmissionRequest request) {
        if (request == null) {
            return Optional.of(ControlPlaneAdmissionDecision.deny(
                "INVALID_ADMISSION_REQUEST", "Admission request is required"));
        }
        if (requireExplicitTenant()
            && request.operation() == ControlPlaneAdmissionOperation.SUBMIT_EXECUTION
            && !request.explicitTenant()) {
            return Optional.of(ControlPlaneAdmissionDecision.deny(
                ControlPlaneAdmissionDecision.TENANT_REQUIRED,
                "Tenant id is required for async execution submission"));
        }
        String tenantId = effectiveTenantId(request);
        List<String> allowedTenants = allowedTenants();
        if (!allowedTenants.isEmpty() && !allowedTenants.contains(tenantId)) {
            return Optional.of(ControlPlaneAdmissionDecision.deny(
                ControlPlaneAdmissionDecision.TENANT_NOT_ALLOWED,
                "Tenant '" + tenantId + "' is not allowed for local control-plane operations"));
        }
        return Optional.empty();
    }

    private static boolean requiresBudgetEvaluation(ControlPlaneAdmissionRequest request) {
        return request.operation() == ControlPlaneAdmissionOperation.SUBMIT_EXECUTION
            || request.operation() == ControlPlaneAdmissionOperation.PROCESS_WORK_ITEM;
    }

    private static ControlPlaneAdmissionDecision denyBudget(String tenantId, String code) {
        return ControlPlaneAdmissionDecision.deny(
            code,
            "Tenant '" + tenantId + "' denied by execution budget/safety perimeter (" + code + ")");
    }

    @Override
    public ControlPlaneTransitionAdmission admitTransition(ControlPlaneAdmissionRequest request) {
        ControlPlaneAdmissionDecision decision = admit(request);
        if (!decision.allowed()) {
            return ControlPlaneTransitionAdmission.denied(decision);
        }
        String tenantId = effectiveTenantId(request);
        int maxInFlight = effectiveMaxInFlightTransitions(tenantId);
        if (maxInFlight <= 0) {
            return ControlPlaneTransitionAdmission.admitted(ControlPlaneTransitionPermit.noop());
        }
        if (distributedTransitionAdmission()) {
            return admitDistributedTransition(request, tenantId, maxInFlight);
        }
        return acquireLocalInFlightPermit(tenantId, maxInFlight);
    }

    @Override
    public Uni<ControlPlaneTransitionAdmission> admitTransitionAsync(ControlPlaneAdmissionRequest request) {
        return admitAsync(request).chain(decision -> {
            if (!decision.allowed()) {
                return Uni.createFrom().item(ControlPlaneTransitionAdmission.denied(decision));
            }
            String tenantId = effectiveTenantId(request);
            return effectiveMaxInFlightTransitionsAsync(tenantId).chain(maxInFlight -> {
                if (maxInFlight <= 0) {
                    return Uni.createFrom().item(
                        ControlPlaneTransitionAdmission.admitted(ControlPlaneTransitionPermit.noop()));
                }
                if (distributedTransitionAdmission()) {
                    return admitDistributedTransitionAsync(request, tenantId, maxInFlight);
                }
                return Uni.createFrom().item(acquireLocalInFlightPermit(tenantId, maxInFlight));
            });
        });
    }

    private ControlPlaneTransitionAdmission acquireLocalInFlightPermit(String tenantId, int maxInFlight) {
        AtomicBoolean acquired = new AtomicBoolean(false);
        activeTransitionsByTenant.compute(tenantId, (ignored, current) -> {
            int active = current == null ? 0 : current;
            if (active >= maxInFlight) {
                return current;
            }
            acquired.set(true);
            return active + 1;
        });
        if (!acquired.get()) {
            return ControlPlaneTransitionAdmission.denied(ControlPlaneAdmissionDecision.deny(
                ControlPlaneAdmissionDecision.TENANT_TRANSITION_QUOTA_SATURATED,
                "Tenant '" + tenantId + "' has reached max in-flight transitions "
                    + maxInFlight));
        }
        AtomicBoolean permitReleased = new AtomicBoolean(false);
        return ControlPlaneTransitionAdmission.admitted(() -> {
            if (permitReleased.compareAndSet(false, true)) {
                releasePermit(tenantId);
            }
        });
    }

    private Uni<ControlPlaneTransitionAdmission> admitDistributedTransitionAsync(
        ControlPlaneAdmissionRequest request,
        String tenantId,
        int maxInFlight
    ) {
        AwaitAdmissionStore store = resolveDistributedStore();
        if (store == null) {
            LOG.warnf("Distributed transition quota enabled for tenant=%s but no matching AwaitAdmissionStore is available; failing closed",
                tenantId);
            return Uni.createFrom().item(ControlPlaneTransitionAdmission.denied(ControlPlaneAdmissionDecision.deny(
                ControlPlaneAdmissionDecision.TENANT_TRANSITION_QUOTA_SATURATED,
                "Distributed transition admission store is unavailable for tenant '" + tenantId + "'")));
        }
        String scopeTenant = tenantId.isEmpty() ? "default" : tenantId;
        AwaitAdmissionScope scope = new AwaitAdmissionScope(TRANSITION_QUOTA_PIPELINE, TRANSITION_QUOTA_STEP, scopeTenant);
        String executionId = request.executionId() == null ? "" : request.executionId();
        AwaitAdmissionOwner owner = new AwaitAdmissionOwner(
            AwaitAdmissionScope.lengthPrefixedKey("transition", executionId, UUID.randomUUID().toString()));
        long now = clock.millis();
        long leaseDurationMs = transitionLeaseDurationMs();
        long expiresAt = now + leaseDurationMs;
        CompletableFuture<AwaitAdmissionAcquireResult> acquireFuture =
            store.acquire(scope, owner, maxInFlight, expiresAt, now).toCompletableFuture();
        AtomicBoolean abandoned = new AtomicBoolean(false);
        AtomicBoolean orphanReleased = new AtomicBoolean(false);
        acquireFuture.whenComplete((lateResult, lateFailure) -> {
            if (abandoned.get() && lateFailure == null) {
                releaseLateReservation(store, lateResult, orphanReleased, scopeTenant);
            }
        });
        return Uni.createFrom().completionStage(() -> acquireFuture)
            .ifNoItem().after(Duration.ofMillis(distributedIoTimeoutMs)).fail()
            .onItem().transform(acquired -> buildDistributedAdmission(store, acquired, leaseDurationMs, scopeTenant, maxInFlight))
            .onFailure().recoverWithItem(failure -> {
                abandoned.set(true);
                if (acquireFuture.isDone() && !acquireFuture.isCompletedExceptionally()) {
                    releaseLateReservation(store, acquireFuture.getNow(null), orphanReleased, scopeTenant);
                }
                LOG.warnf(failure, "Failed to acquire distributed transition quota slot for tenant=%s; deferring work", scopeTenant);
                return ControlPlaneTransitionAdmission.denied(ControlPlaneAdmissionDecision.deny(
                    ControlPlaneAdmissionDecision.TENANT_TRANSITION_QUOTA_SATURATED,
                    "Distributed transition admission temporarily unavailable for tenant '" + scopeTenant + "'"));
            });
    }

    private ControlPlaneTransitionAdmission admitDistributedTransition(
        ControlPlaneAdmissionRequest request,
        String tenantId,
        int maxInFlight
    ) {
        AwaitAdmissionStore store = resolveDistributedStore();
        if (store == null) {
            LOG.warnf("Distributed transition quota enabled for tenant=%s but no matching AwaitAdmissionStore is available; failing closed",
                tenantId);
            return ControlPlaneTransitionAdmission.denied(ControlPlaneAdmissionDecision.deny(
                ControlPlaneAdmissionDecision.TENANT_TRANSITION_QUOTA_SATURATED,
                "Distributed transition admission store is unavailable for tenant '" + tenantId + "'"));
        }
        String scopeTenant = tenantId.isEmpty() ? "default" : tenantId;
        AwaitAdmissionScope scope = new AwaitAdmissionScope(TRANSITION_QUOTA_PIPELINE, TRANSITION_QUOTA_STEP, scopeTenant);
        String executionId = request.executionId() == null ? "" : request.executionId();
        AwaitAdmissionOwner owner = new AwaitAdmissionOwner(
            AwaitAdmissionScope.lengthPrefixedKey("transition", executionId, UUID.randomUUID().toString()));
        long now = clock.millis();
        long leaseDurationMs = transitionLeaseDurationMs();
        long expiresAt = now + leaseDurationMs;
        CompletableFuture<AwaitAdmissionAcquireResult> acquireFuture =
            store.acquire(scope, owner, maxInFlight, expiresAt, now).toCompletableFuture();
        AtomicBoolean abandoned = new AtomicBoolean(false);
        AtomicBoolean orphanReleased = new AtomicBoolean(false);
        acquireFuture.whenComplete((lateResult, lateFailure) -> {
            if (abandoned.get() && lateFailure == null) {
                releaseLateReservation(store, lateResult, orphanReleased, scopeTenant);
            }
        });
        final AwaitAdmissionAcquireResult acquired;
        try {
            acquired = acquireFuture.get(distributedIoTimeoutMs, TimeUnit.MILLISECONDS);
        } catch (Exception failure) {
            abandoned.set(true);
            if (acquireFuture.isDone() && !acquireFuture.isCompletedExceptionally()) {
                releaseLateReservation(store, acquireFuture.getNow(null), orphanReleased, scopeTenant);
            }
            if (failure instanceof InterruptedException) {
                Thread.currentThread().interrupt();
            }
            LOG.warnf(failure, "Failed to acquire distributed transition quota slot for tenant=%s; deferring work", scopeTenant);
            return ControlPlaneTransitionAdmission.denied(ControlPlaneAdmissionDecision.deny(
                ControlPlaneAdmissionDecision.TENANT_TRANSITION_QUOTA_SATURATED,
                "Distributed transition admission temporarily unavailable for tenant '" + scopeTenant + "'"));
        }
        return buildDistributedAdmission(store, acquired, leaseDurationMs, scopeTenant, maxInFlight);
    }

    private ControlPlaneTransitionAdmission buildDistributedAdmission(
        AwaitAdmissionStore store,
        AwaitAdmissionAcquireResult acquired,
        long leaseDurationMs,
        String scopeTenant,
        int maxInFlight
    ) {
        if (acquired == null || !acquired.acquired() || acquired.reservation().isEmpty()) {
            return ControlPlaneTransitionAdmission.denied(ControlPlaneAdmissionDecision.deny(
                ControlPlaneAdmissionDecision.TENANT_TRANSITION_QUOTA_SATURATED,
                "Tenant '" + scopeTenant + "' has reached max in-flight transitions " + maxInFlight));
        }
        AwaitAdmissionReservation reservation = acquired.reservation().get();
        Duration maxActiveDuration = Duration.ofMillis(maxActiveDurationMs(leaseDurationMs));
        AtomicReference<CompletableFuture<Void>> releaseFuture = new AtomicReference<>();
        return ControlPlaneTransitionAdmission.admitted(new ControlPlaneTransitionPermit() {
            private CompletableFuture<Void> triggerRelease() {
                CompletableFuture<Void> existing = releaseFuture.get();
                if (existing != null) {
                    return existing;
                }
                CompletableFuture<Void> pending = new CompletableFuture<>();
                if (!releaseFuture.compareAndSet(null, pending)) {
                    return releaseFuture.get();
                }
                try {
                    CompletionStage<Boolean> stage = store.release(reservation);
                    if (stage == null) {
                        pending.complete(null);
                    } else {
                        stage.whenComplete((ignored, failure) -> {
                            if (failure != null) {
                                LOG.warnf(
                                    failure,
                                    "Failed to release distributed transition quota slot=%d for tenant=%s; lease will expire",
                                    reservation.slot(),
                                    scopeTenant);
                            }
                            pending.complete(null);
                        });
                    }
                } catch (RuntimeException failure) {
                    LOG.warnf(
                        failure,
                        "Failed to release distributed transition quota slot=%d for tenant=%s; lease will expire",
                        reservation.slot(),
                        scopeTenant);
                    pending.complete(null);
                }
                return pending;
            }

            @Override
            public void close() {
                triggerRelease();
            }

            @Override
            public Uni<Void> closeAsync() {
                CompletableFuture<Void> release = triggerRelease();
                return Uni.createFrom().completionStage(() -> release)
                    .ifNoItem().after(Duration.ofMillis(distributedIoTimeoutMs))
                    .recoverWithUni(() -> {
                        LOG.warnf(
                            "Timed out releasing distributed transition quota slot=%d for tenant=%s; lease will expire",
                            reservation.slot(),
                            scopeTenant);
                        return Uni.createFrom().voidItem();
                    })
                    .onFailure().recoverWithNull();
            }

            @Override
            public Optional<Duration> maxActiveDuration() {
                return Optional.of(maxActiveDuration);
            }
        });
    }

    private void releaseLateReservation(
        AwaitAdmissionStore store,
        AwaitAdmissionAcquireResult lateResult,
        AtomicBoolean orphanReleased,
        String scopeTenant
    ) {
        if (lateResult == null || !lateResult.acquired() || lateResult.reservation().isEmpty()) {
            return;
        }
        if (!orphanReleased.compareAndSet(false, true)) {
            return;
        }
        AwaitAdmissionReservation orphan = lateResult.reservation().get();
        store.release(orphan).whenComplete((ignored, releaseFailure) -> {
            if (releaseFailure != null) {
                LOG.warnf(releaseFailure, "Failed to release late distributed transition quota slot=%d for tenant=%s; lease will expire",
                    orphan.slot(), scopeTenant);
            }
        });
    }

    private int effectiveMaxInFlightTransitions(String tenantId) {
        int regionalCap = maxInFlightTransitionsPerTenant();
        CoordinatorStepUsageRecorder recorder = activeStepUsageRecorder();
        if (recorder == null) {
            return regionalCap;
        }
        return clampMaxInFlight(regionalCap, recorder.resolvePolicyBlocking(tenantId));
    }

    private Uni<Integer> effectiveMaxInFlightTransitionsAsync(String tenantId) {
        int regionalCap = maxInFlightTransitionsPerTenant();
        CoordinatorStepUsageRecorder recorder = activeStepUsageRecorder();
        if (recorder == null) {
            return Uni.createFrom().item(regionalCap);
        }
        return recorder.resolvePolicy(tenantId).map(policy -> clampMaxInFlight(regionalCap, policy));
    }

    private static int clampMaxInFlight(int regionalCap, TenantBudgetPolicy policy) {
        if (policy.maxInFlightTransitions().isPresent()) {
            int tenantCap = policy.maxInFlightTransitions().getAsInt();
            return regionalCap > 0 ? Math.min(regionalCap, tenantCap) : tenantCap;
        }
        return regionalCap;
    }

    /**
     * Acquires a decoupled distributed transition concurrency reservation keyed by a deterministic
     * {@code transitionKey} so asynchronous worker callbacks or timeout sweeps can release it
     * independently of the dispatching Lambda invocation.
     *
     * @param tenantId tenant identifier
     * @param executionId execution identifier
     * @param transitionKey deterministic transition key
     * @return optional reservation when distributed concurrency limiting is active
     */
    public Optional<AwaitAdmissionReservation> acquireDecoupledDistributedReservation(
        String tenantId,
        String executionId,
        String transitionKey
    ) {
        int maxInFlight = effectiveMaxInFlightTransitions(tenantId);
        if (maxInFlight <= 0 || !distributedTransitionAdmission()) {
            return Optional.empty();
        }
        AwaitAdmissionStore store = resolveDistributedStore();
        if (store == null) {
            throw new ControlPlaneAdmissionException(ControlPlaneAdmissionDecision.deny(
                ControlPlaneAdmissionDecision.TENANT_TRANSITION_QUOTA_SATURATED,
                "Distributed transition admission store is unavailable for tenant '" + tenantId + "'"));
        }
        String scopeTenant = (tenantId == null || tenantId.isBlank()) ? "default" : tenantId;
        AwaitAdmissionScope scope = new AwaitAdmissionScope(TRANSITION_QUOTA_PIPELINE, TRANSITION_QUOTA_STEP, scopeTenant);
        AwaitAdmissionOwner owner = new AwaitAdmissionOwner(
            AwaitAdmissionScope.lengthPrefixedKey("async-transition", executionId, transitionKey));
        long now = clock.millis();
        long expiresAt = now + transitionLeaseDurationMs();
        java.util.concurrent.atomic.AtomicBoolean abandoned = new java.util.concurrent.atomic.AtomicBoolean(false);
        java.util.concurrent.CompletableFuture<AwaitAdmissionAcquireResult> pending =
            store.acquire(scope, owner, maxInFlight, expiresAt, now).toCompletableFuture();
        pending.whenComplete((result, err) -> {
            if (abandoned.get() && err == null && result != null && result.acquired() && result.reservation().isPresent()) {
                store.release(result.reservation().get());
            }
        });
        try {
            AwaitAdmissionAcquireResult acquired = pending.get(distributedIoTimeoutMs, TimeUnit.MILLISECONDS);
            if (acquired == null || !acquired.acquired() || acquired.reservation().isEmpty()) {
                throw new ControlPlaneAdmissionException(ControlPlaneAdmissionDecision.deny(
                    ControlPlaneAdmissionDecision.TENANT_TRANSITION_QUOTA_SATURATED,
                    "Tenant '" + scopeTenant + "' has reached max in-flight transitions " + maxInFlight));
            }
            return acquired.reservation();
        } catch (ControlPlaneAdmissionException denied) {
            throw denied;
        } catch (Exception failure) {
            abandoned.set(true);
            if (pending.isDone() && !pending.isCompletedExceptionally()) {
                AwaitAdmissionAcquireResult late = pending.getNow(null);
                if (late != null && late.acquired() && late.reservation().isPresent()) {
                    store.release(late.reservation().get());
                }
            }
            if (failure instanceof InterruptedException) {
                Thread.currentThread().interrupt();
            }
            throw new ControlPlaneAdmissionException(ControlPlaneAdmissionDecision.deny(
                ControlPlaneAdmissionDecision.TENANT_TRANSITION_QUOTA_SATURATED,
                "Distributed transition admission temporarily unavailable for tenant '" + scopeTenant + "'"));
        }
    }

    /**
     * Releases a previously acquired decoupled distributed concurrency reservation.
     *
     * @param reservation reservation to release
     */
    public void releaseDecoupledDistributedReservation(AwaitAdmissionReservation reservation) {
        if (reservation == null) {
            return;
        }
        AwaitAdmissionStore store = resolveDistributedStore();
        if (store == null) {
            return;
        }
        try {
            store.release(reservation).toCompletableFuture().get(distributedIoTimeoutMs, TimeUnit.MILLISECONDS);
        } catch (Exception failure) {
            if (failure instanceof InterruptedException) {
                Thread.currentThread().interrupt();
            }
            LOG.warnf(failure, "Failed to release decoupled distributed transition slot=%d; lease will expire",
                reservation.slot());
        }
    }

    private CoordinatorStepUsageRecorder activeStepUsageRecorder() {
        return directStepUsageRecorder != null ? directStepUsageRecorder : stepUsageRecorder;
    }

    private AwaitAdmissionStore resolveDistributedStore() {
        if (directStore != null) {
            return directStore;
        }
        if (admissionStores == null) {
            return null;
        }
        String desired = configuredTransitionAdmissionStore();
        if (NON_SHARED_STORE_PROVIDER.equals(desired)) {
            LOG.warn("Distributed transition quota requires a shared AwaitAdmissionStore; rejecting non-shared 'in-memory' store");
            return null;
        }
        return admissionStores.stream()
            .filter(candidate -> desired.equals(candidate.providerName().toLowerCase(Locale.ROOT)))
            .filter(candidate -> !NON_SHARED_STORE_PROVIDER.equals(candidate.providerName().toLowerCase(Locale.ROOT)))
            .findFirst()
            .orElse(null);
    }

    private String configuredTransitionAdmissionStore() {
        PipelineOrchestratorConfig.QuotaConfig quotas = orchestratorConfig == null ? null : orchestratorConfig.quotas();
        if (quotas != null && quotas.transitionAdmissionStore() != null
            && quotas.transitionAdmissionStore().isPresent()
            && !quotas.transitionAdmissionStore().get().isBlank()) {
            return quotas.transitionAdmissionStore().get().trim().toLowerCase(Locale.ROOT);
        }
        if (stepConfig != null && stepConfig.awaitAdmission() != null
            && stepConfig.awaitAdmission().store() != null && !stepConfig.awaitAdmission().store().isBlank()) {
            return stepConfig.awaitAdmission().store().trim().toLowerCase(Locale.ROOT);
        }
        return "dynamo";
    }

    private boolean distributedTransitionAdmission() {
        PipelineOrchestratorConfig.QuotaConfig quotas = orchestratorConfig == null ? null : orchestratorConfig.quotas();
        return quotas != null && quotas.distributedTransitionAdmission();
    }

    private long transitionLeaseDurationMs() {
        PipelineOrchestratorConfig.QuotaConfig quotas = orchestratorConfig == null ? null : orchestratorConfig.quotas();
        Duration configured = quotas == null ? null : quotas.transitionLeaseDuration();
        if (configured == null || configured.isZero() || configured.isNegative()) {
            return DEFAULT_LEASE_MS;
        }
        return Math.max(MIN_LEASE_MS, configured.toMillis());
    }

    private static long maxActiveDurationMs(long leaseDurationMs) {
        long safetyMargin = Math.min(MAX_LEASE_SAFETY_MARGIN_MS, Math.max(500L, leaseDurationMs / 5L));
        return Math.max(500L, leaseDurationMs - safetyMargin);
    }

    private void releasePermit(String tenantId) {
        activeTransitionsByTenant.computeIfPresent(tenantId, (ignored, active) -> active <= 1 ? null : active - 1);
    }

    private String effectiveTenantId(ControlPlaneAdmissionRequest request) {
        String tenantId = request == null ? null : request.tenantId();
        return tenantId == null ? "" : tenantId.trim();
    }

    private boolean requireExplicitTenant() {
        PipelineOrchestratorConfig.TenancyConfig tenancy = orchestratorConfig == null ? null : orchestratorConfig.tenancy();
        return tenancy != null && tenancy.requireExplicitTenant();
    }

    private List<String> allowedTenants() {
        PipelineOrchestratorConfig.TenancyConfig tenancy = orchestratorConfig == null ? null : orchestratorConfig.tenancy();
        if (tenancy == null || tenancy.allowedTenants() == null) {
            return List.of();
        }
        return tenancy.allowedTenants().stream()
            .filter(value -> value != null && !value.isBlank())
            .map(String::trim)
            .toList();
    }

    private int maxInFlightTransitionsPerTenant() {
        PipelineOrchestratorConfig.QuotaConfig quotas = orchestratorConfig == null ? null : orchestratorConfig.quotas();
        return quotas == null ? 0 : Math.max(0, quotas.maxInFlightTransitionsPerTenant());
    }
}
