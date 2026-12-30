package org.pipelineframework;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletionStage;
import java.util.function.Supplier;

import io.smallrye.mutiny.Uni;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.inject.Instance;
import jakarta.inject.Inject;
import org.pipelineframework.config.PipelineResilienceConfig;
import org.pipelineframework.invocation.PipelineInvocationRuntime;
import org.pipelineframework.invocation.SharedCircuitStoreReadiness;
import org.pipelineframework.invocation.TransportBoundaryInvocation;
import org.pipelineframework.orchestrator.ExecutionRecord;
import org.pipelineframework.orchestrator.ExecutionStateStore;
import org.pipelineframework.orchestrator.ExecutionStatus;
import org.pipelineframework.orchestrator.ExecutionWorkItem;
import org.pipelineframework.orchestrator.MaintenanceHoldCommand;
import org.pipelineframework.orchestrator.MaintenanceHoldObservation;
import org.pipelineframework.orchestrator.MaintenanceHoldQuery;
import org.pipelineframework.orchestrator.MaintenanceHoldReleaseCommand;
import org.pipelineframework.orchestrator.PipelineOrchestratorConfig;
import org.pipelineframework.orchestrator.PipelineTransitionWorker;
import org.pipelineframework.orchestrator.WorkDispatcher;
import org.pipelineframework.runtime.core.resilience.CircuitBreaker;
import org.pipelineframework.runtime.core.resilience.CircuitDecision;
import org.pipelineframework.runtime.core.resilience.CircuitIdentity;
import org.pipelineframework.runtime.core.resilience.CircuitOpen;
import org.pipelineframework.runtime.core.resilience.CircuitOpenException;
import org.pipelineframework.runtime.core.resilience.CircuitOpenReason;
import org.pipelineframework.runtime.core.resilience.CircuitProtectionUnavailableException;
import org.pipelineframework.runtime.core.resilience.CircuitScope;
import org.pipelineframework.runtime.core.resilience.SharedCircuitMaintenanceSupport;
import org.pipelineframework.runtime.core.resilience.SharedCircuitSnapshot;
import org.pipelineframework.runtime.core.resilience.SharedCircuitStateStore;

/**
 * Coordinates proactive maintenance holds, pre-claim/post-claim dispatch deferral checks, and
 * authoritative drain-barrier observations over {@link SharedCircuitStateStore} and
 * {@link ExecutionStateStore}.
 */
@ApplicationScoped
class QueueAsyncMaintenanceHoldFlow {
    private static final Duration DEFAULT_MAX_STATE_STALENESS = Duration.ofSeconds(1);
    private static final Duration DEFAULT_BACKEND_RETRY_DELAY = Duration.ofSeconds(1);
    private static final Duration DEFAULT_MAINTENANCE_RETRY_DELAY = Duration.ofSeconds(3);
    private static final Duration DEFAULT_MAX_HOLD_TTL = Duration.ofMinutes(5);
    private static final Duration DEFAULT_DRAIN_CLOCK_SKEW_MARGIN = Duration.ofMillis(500);

    private final PipelineOrchestratorConfig orchestratorConfig;
    private final Optional<PipelineResilienceConfig> resilienceConfig;
    private final Optional<SharedCircuitStateStore> sharedCircuitStateStore;
    private final Optional<CircuitBreaker> circuitBreaker;
    private final Optional<PipelineInvocationRuntime> invocationRuntime;
    private volatile ExecutionStateStore executionStateStore;
    private final Clock clock;

    sealed interface HoldGateDecision permits HoldGateDecision.Proceed, HoldGateDecision.DeferCircuit,
        HoldGateDecision.RetryUnavailable {
        record Proceed() implements HoldGateDecision {
            static final Proceed INSTANCE = new Proceed();
        }
        record DeferCircuit(Throwable failure) implements HoldGateDecision {
        }
        record RetryUnavailable(Duration delay, Throwable failure) implements HoldGateDecision {
        }
    }

    @Inject
    QueueAsyncMaintenanceHoldFlow(
        PipelineOrchestratorConfig orchestratorConfig,
        Instance<PipelineResilienceConfig> resilienceConfigs,
        Instance<SharedCircuitStateStore> sharedCircuitStateStores,
        Instance<CircuitBreaker> circuitBreakers,
        Instance<PipelineInvocationRuntime> invocationRuntimes
    ) {
        this(
            orchestratorConfig,
            resolveOptional(resilienceConfigs),
            resolveOptional(sharedCircuitStateStores),
            resolveOptional(circuitBreakers),
            resolveOptional(invocationRuntimes),
            null,
            Clock.systemUTC());
    }

    QueueAsyncMaintenanceHoldFlow(
        PipelineOrchestratorConfig orchestratorConfig,
        Optional<PipelineResilienceConfig> resilienceConfig,
        Optional<SharedCircuitStateStore> sharedCircuitStateStore,
        Optional<CircuitBreaker> circuitBreaker,
        Optional<PipelineInvocationRuntime> invocationRuntime,
        ExecutionStateStore executionStateStore,
        Clock clock
    ) {
        this.orchestratorConfig = Objects.requireNonNull(orchestratorConfig, "orchestratorConfig must not be null");
        this.resilienceConfig = Objects.requireNonNull(resilienceConfig, "resilienceConfig must not be null");
        this.sharedCircuitStateStore = Objects.requireNonNull(
            sharedCircuitStateStore, "sharedCircuitStateStore must not be null");
        this.circuitBreaker = Objects.requireNonNull(circuitBreaker, "circuitBreaker must not be null");
        this.invocationRuntime = Objects.requireNonNull(invocationRuntime, "invocationRuntime must not be null");
        this.executionStateStore = executionStateStore;
        this.clock = Objects.requireNonNull(clock, "clock must not be null");
    }

    QueueAsyncMaintenanceHoldFlow bindExecutionStateStore(ExecutionStateStore store) {
        if (store != null) {
            this.executionStateStore = store;
        }
        return this;
    }

    private ExecutionStateStore requireExecutionStateStore() {
        ExecutionStateStore store = executionStateStore;
        if (store == null) {
            throw new IllegalStateException("ExecutionStateStore is not bound for proactive maintenance hold flow");
        }
        return store;
    }

    boolean isSharedStoreConfigured() {
        if (sharedCircuitStateStore.isEmpty()) {
            return false;
        }
        SharedCircuitStateStore store = sharedCircuitStateStore.orElseThrow();
        if (store instanceof SharedCircuitStoreReadiness readiness) {
            return readiness.isSharedCircuitStoreConfigured();
        }
        return true;
    }

    Uni<MaintenanceHoldObservation> placeMaintenanceHold(MaintenanceHoldCommand command) {
        Objects.requireNonNull(command, "command must not be null");
        return Uni.createFrom().deferred(() -> {
            SharedCircuitStateStore store = requireConfiguredStore();
            Duration maxCumulative = validateHoldBoundsAndMaxCumulative(command.ttl());
            CircuitIdentity target = command.targetCircuitIdentity();
            Instant now = clock.instant();
            return Uni.createFrom().completionStage(() ->
                    store.placeMaintenanceHold(target, command.toHoldRequest(maxCumulative), now))
                .invoke(snapshot -> propagateAuthoritativeSnapshot(target, snapshot, now))
                .chain(snapshot -> observeInFlightAndBuild(target, snapshot, clock.instant()));
        });
    }

    Uni<MaintenanceHoldObservation> releaseMaintenanceHold(MaintenanceHoldReleaseCommand command) {
        Objects.requireNonNull(command, "command must not be null");
        return Uni.createFrom().deferred(() -> {
            SharedCircuitStateStore store = requireConfiguredStore();
            CircuitIdentity target = command.targetCircuitIdentity();
            Instant now = clock.instant();
            return Uni.createFrom().completionStage(() ->
                    store.releaseMaintenanceHold(target, command.expectedHoldId(), now))
                .invoke(snapshot -> propagateAuthoritativeSnapshot(target, snapshot, now))
                .chain(snapshot -> observeInFlightAndBuild(target, snapshot, clock.instant()));
        });
    }

    Uni<MaintenanceHoldObservation> observeMaintenanceHold(MaintenanceHoldQuery query) {
        Objects.requireNonNull(query, "query must not be null");
        return Uni.createFrom().deferred(() -> {
            SharedCircuitStateStore store = requireConfiguredStore();
            CircuitIdentity target = query.targetCircuitIdentity();
            Instant now = clock.instant();
            return Uni.createFrom().completionStage(() -> store.readState(target, now))
                .invoke(snapshot -> propagateAuthoritativeSnapshot(target, snapshot, now))
                .chain(snapshot -> observeInFlightAndBuild(target, snapshot, clock.instant()));
        });
    }

    /**
     * Pre-claim maintenance gate: parks arriving {@code QUEUED} or due {@code WAIT_RETRY} work
     * directly into {@code WAIT_RETRY} without flickering {@code RUNNING}.
     */
    Uni<Void> guardPreClaim(
        ExecutionWorkItem workItem,
        PipelineTransitionWorker worker,
        WorkDispatcher workDispatcher,
        SegmentPerimeterGuard perimeterGuard,
        SegmentCommitEffects segmentCommitEffects,
        Supplier<Uni<Void>> proceed
    ) {
        if (!isSharedStoreConfigured()) {
            return proceed.get();
        }
        return requireExecutionStateStore().getExecution(workItem.tenantId(), workItem.executionId())
            .chain(found -> {
                if (found.isEmpty()) {
                    return Uni.createFrom().voidItem();
                }
                ExecutionRecord<Object, Object> current = found.orElseThrow();
                long now = System.currentTimeMillis();
                if (current.status().terminal()
                    || current.status() == ExecutionStatus.WAITING_EXTERNAL
                    || current.status() == ExecutionStatus.REMOTE_OUTCOME_UNKNOWN) {
                    return Uni.createFrom().voidItem();
                }
                if (current.status() == ExecutionStatus.RUNNING) {
                    if (current.leaseOwner() != null && !current.leaseOwner().isBlank()
                        && current.leaseExpiresEpochMs() > now) {
                        return Uni.createFrom().voidItem();
                    }
                    // Route expired-lease RUNNING records through claimLease -> guardPostClaim so
                    // deferCircuit only refunds the transition charged by the new claim, never the
                    // prior crashed worker's transition.
                    return proceed.get();
                }
                if (current.status() == ExecutionStatus.WAIT_RETRY && current.nextDueEpochMs() > now) {
                    return Uni.createFrom().voidItem();
                }
                return checkHoldGate(current, worker).chain(decision -> switch (decision) {
                    case HoldGateDecision.Proceed ignored -> proceed.get();
                    case HoldGateDecision.DeferCircuit defer ->
                        segmentCommitEffects.failPreClaim(
                            current, ClaimedSegment.from(current).transitionKey(), defer.failure());
                    case HoldGateDecision.RetryUnavailable unavailable ->
                        perimeterGuard.deferIfRunnable(
                            workItem, workDispatcher, unavailable.delay(), "shared-circuit-store-unavailable");
                });
            });
    }

    /**
     * Post-claim Dekker/Peterson barrier executed inside {@code runClaimed} right after
     * {@code claimLease} succeeds and before invoking the transition worker.
     */
    Uni<Void> guardPostClaim(
        ClaimedSegment segment,
        PipelineTransitionWorker worker,
        SegmentCommitEffects segmentCommitEffects,
        Supplier<Uni<Void>> proceed
    ) {
        if (!isSharedStoreConfigured()) {
            return proceed.get();
        }
        return checkHoldGate(segment.record(), worker).chain(decision -> switch (decision) {
            case HoldGateDecision.Proceed ignored -> proceed.get();
            case HoldGateDecision.DeferCircuit defer -> segmentCommitEffects.fail(segment, defer.failure());
            case HoldGateDecision.RetryUnavailable unavailable ->
                Uni.createFrom().failure(new IllegalStateException(
                    "Shared circuit store unavailable during post-claim maintenance barrier",
                    unavailable.failure()));
        });
    }

    /**
     * Checks whether any circuit identity governing this transition dispatch is actively in proactive
     * {@code HELD} state. Used both pre-claim (to prevent {@code RUNNING} flicker under live intake)
     * and post-claim inside {@code runClaimed} (Dekker/Peterson barrier eliminating pre-claim→claim
     * TOCTOU write leaks after {@code drained == true}).
     */
    Uni<HoldGateDecision> checkHoldGate(
        ExecutionRecord<Object, Object> record,
        PipelineTransitionWorker worker
    ) {
        if (!isSharedStoreConfigured() || record == null) {
            return Uni.createFrom().item(HoldGateDecision.Proceed.INSTANCE);
        }
        List<CircuitIdentity> identities = dispatchCircuitIdentities(record, worker);
        if (identities.isEmpty()) {
            return Uni.createFrom().item(HoldGateDecision.Proceed.INSTANCE);
        }
        return checkFirstHeldIdentity(identities, 0);
    }

    /**
     * Returns {@code true} when {@code circuitIdentity} is currently under an active proactive
     * maintenance hold so periodic sweeps avoid churning parked {@code WAIT_RETRY} executions.
     */
    Uni<Boolean> isActivelyHeldForSweep(String circuitIdentity) {
        if (!isSharedStoreConfigured() || circuitIdentity == null || circuitIdentity.isBlank()) {
            return Uni.createFrom().item(false);
        }
        CircuitIdentity identity = new CircuitIdentity(circuitIdentity);
        return Uni.createFrom().completionStage(() -> checkHoldDecision(identity))
            .map(decisionOpt -> decisionOpt
                .filter(decision -> decision instanceof CircuitDecision.Rejected rejected
                    && rejected.open().isMaintenanceHold())
                .isPresent())
            .onFailure().recoverWithItem(false);
    }

    private Uni<HoldGateDecision> checkFirstHeldIdentity(List<CircuitIdentity> identities, int index) {
        if (index >= identities.size()) {
            return Uni.createFrom().item(HoldGateDecision.Proceed.INSTANCE);
        }
        CircuitIdentity identity = identities.get(index);
        return Uni.createFrom().completionStage(() -> checkHoldDecision(identity))
            .chain(decisionOpt -> {
                if (decisionOpt.isPresent()) {
                    CircuitDecision decision = decisionOpt.orElseThrow();
                    if (decision instanceof CircuitDecision.Rejected rejected) {
                        return Uni.createFrom().item(
                            new HoldGateDecision.DeferCircuit(new CircuitOpenException(rejected.open())));
                    }
                    if (decision instanceof CircuitDecision.Unavailable unavailable) {
                        CircuitProtectionUnavailableException failure =
                            new CircuitProtectionUnavailableException(unavailable.protection());
                        if (hasFiniteCircuitDeferralBudget()) {
                            return Uni.createFrom().item(new HoldGateDecision.DeferCircuit(failure));
                        }
                        return Uni.createFrom().item(
                            new HoldGateDecision.RetryUnavailable(backendRetryDelay(), failure));
                    }
                }
                return checkFirstHeldIdentity(identities, index + 1);
            });
    }

    private List<CircuitIdentity> dispatchCircuitIdentities(
        ExecutionRecord<Object, Object> record,
        PipelineTransitionWorker worker
    ) {
        Set<CircuitIdentity> identities = new LinkedHashSet<>();
        if (hasText(record.tenantId()) && hasText(record.pipelineId())) {
            identities.add(CircuitIdentity.forExecutionScope(record.tenantId(), record.pipelineId()));
        }
        if (worker instanceof TransportBoundaryInvocation boundary && invocationRuntime.isPresent()) {
            invocationRuntime.orElseThrow().resolveBoundaryCircuitIdentity(boundary).ifPresent(identities::add);
        }
        return new ArrayList<>(identities);
    }

    private CompletionStage<Optional<CircuitDecision>> checkHoldDecision(CircuitIdentity identity) {
        if (circuitBreaker.isPresent()
            && circuitBreaker.orElseThrow() instanceof SharedCircuitMaintenanceSupport maintenanceSupport) {
            return maintenanceSupport.checkMaintenanceHold(identity);
        }
        SharedCircuitStateStore store = sharedCircuitStateStore.orElseThrow();
        Instant now = clock.instant();
        return store.readState(identity, now)
            .thenApply(snapshot -> {
                Instant decisionNow = clock.instant();
                if (snapshot.status() != org.pipelineframework.runtime.core.resilience.SharedCircuitStatus.HELD) {
                    return Optional.<CircuitDecision>empty();
                }
                if (!decisionNow.isBefore(snapshot.openUntil())) {
                    return Optional.<CircuitDecision>of(new CircuitDecision.Unavailable(
                        new org.pipelineframework.runtime.core.resilience.CircuitProtectionUnavailable(
                            identity, CircuitScope.SHARED_DEPENDENCY, decisionNow.plus(backendRetryDelay()))));
                }
                Instant base = decisionNow.plus(maintenanceRetryDelay());
                Instant notBefore = base.isBefore(snapshot.openUntil()) ? base : snapshot.openUntil();
                return Optional.<CircuitDecision>of(new CircuitDecision.Rejected(new CircuitOpen(
                    identity, CircuitScope.SHARED_DEPENDENCY, notBefore, CircuitOpenReason.MAINTENANCE_HOLD)));
            })
            .exceptionally(error -> Optional.of(new CircuitDecision.Unavailable(
                new org.pipelineframework.runtime.core.resilience.CircuitProtectionUnavailable(
                    identity, CircuitScope.SHARED_DEPENDENCY, clock.instant().plus(backendRetryDelay())))));
    }

    private Uni<MaintenanceHoldObservation> observeInFlightAndBuild(
        CircuitIdentity target,
        SharedCircuitSnapshot snapshot,
        Instant observedAt
    ) {
        Optional<CircuitIdentity.ExecutionScope> parsedScope = CircuitIdentity.parseExecutionScope(target);
        Optional<String> observeTenant = parsedScope.map(CircuitIdentity.ExecutionScope::tenantId);
        Optional<String> observePipeline = parsedScope.map(CircuitIdentity.ExecutionScope::pipelineId);
        return requireExecutionStateStore().observeInFlightExecutions(observeTenant, observePipeline, observedAt.toEpochMilli())
            .chain(inFlight -> {
                if (snapshot.status() == org.pipelineframework.runtime.core.resilience.SharedCircuitStatus.HELD
                    && inFlight.activeLeasedExecutions() == 0) {
                    Instant postCheckStartedAt = clock.instant();
                    return Uni.createFrom().completionStage(() -> requireConfiguredStore().readState(target, postCheckStartedAt))
                        .invoke(postSnapshot -> propagateAuthoritativeSnapshot(target, postSnapshot, postCheckStartedAt))
                        .map(postSnapshot -> {
                            Instant finalObservedAt = clock.instant();
                            MaintenanceHoldObservation candidate = MaintenanceHoldObservation.from(
                                target.value(), postSnapshot, inFlight, observedAt, finalObservedAt,
                                cachePropagationFence());
                            boolean sameActiveHold = postSnapshot.status()
                                    == org.pipelineframework.runtime.core.resilience.SharedCircuitStatus.HELD
                                && postSnapshot.epoch() == snapshot.epoch()
                                && snapshot.hold().isPresent()
                                && postSnapshot.hold().isPresent()
                                && snapshot.hold().orElseThrow().holdId()
                                    .equals(postSnapshot.hold().orElseThrow().holdId())
                                && snapshot.hold().orElseThrow().heldAt()
                                    .equals(postSnapshot.hold().orElseThrow().heldAt());
                            if (!sameActiveHold && candidate.drained()) {
                                return new MaintenanceHoldObservation(
                                    candidate.circuitIdentity(),
                                    candidate.status(),
                                    candidate.hold(),
                                    candidate.observedAt(),
                                    candidate.cacheFenceExpiresAt(),
                                    candidate.cacheFenceSatisfied(),
                                    candidate.activeInFlightExecutions(),
                                    candidate.expiredLeaseExecutions(),
                                    false);
                            }
                            return candidate;
                        });
                }
                return Uni.createFrom().item(MaintenanceHoldObservation.from(
                    target.value(), snapshot, inFlight, observedAt, observedAt, cachePropagationFence()));
            });
    }

    private void propagateAuthoritativeSnapshot(
        CircuitIdentity identity,
        SharedCircuitSnapshot snapshot,
        Instant observedAt
    ) {
        if (circuitBreaker.isPresent()
            && circuitBreaker.orElseThrow() instanceof SharedCircuitMaintenanceSupport maintenanceSupport) {
            maintenanceSupport.observeAuthoritativeState(identity, snapshot, observedAt);
        }
    }

    private SharedCircuitStateStore requireConfiguredStore() {
        if (!isSharedStoreConfigured()) {
            throw new IllegalStateException(
                "Proactive maintenance holds require a configured SharedCircuitStateStore "
                    + "(configure pipeline.resilience.shared.dynamo-table or provide a SharedCircuitStateStore bean)");
        }
        return sharedCircuitStateStore.orElseThrow();
    }

    private Duration validateHoldBoundsAndMaxCumulative(Duration requestedTtl) {
        Duration propagationFence = cachePropagationFence();
        if (requestedTtl.compareTo(propagationFence) <= 0) {
            throw new IllegalArgumentException(
                "Maintenance hold TTL " + requestedTtl
                    + " must be strictly greater than cache propagation fence " + propagationFence
                    + " (max-state-staleness + drain-clock-skew-margin)");
        }
        Duration maxHoldTtl = maxMaintenanceHoldTtl();
        if (requestedTtl.compareTo(maxHoldTtl) > 0) {
            throw new IllegalArgumentException(
                "Maintenance hold TTL " + requestedTtl + " exceeds maximum allowed " + maxHoldTtl);
        }
        Duration maxCircuitDeferral = orchestratorConfig.maxCircuitDeferral().orElse(Duration.ZERO);
        if (maxCircuitDeferral.isZero() || maxCircuitDeferral.isNegative()) {
            throw new IllegalArgumentException(
                "Proactive maintenance hold requires finite positive pipeline.orchestrator.max-circuit-deferral");
        }
        if (requestedTtl.compareTo(maxCircuitDeferral) >= 0) {
            throw new IllegalArgumentException(
                "Maintenance hold TTL " + requestedTtl
                    + " must be strictly less than pipeline.orchestrator.max-circuit-deferral "
                    + maxCircuitDeferral);
        }
        Duration deferralBound = maxCircuitDeferral.minusMillis(1);
        return maxHoldTtl.compareTo(deferralBound) <= 0 ? maxHoldTtl : deferralBound;
    }

    private boolean hasFiniteCircuitDeferralBudget() {
        return orchestratorConfig.maxCircuitDeferral()
            .filter(duration -> !duration.isZero() && !duration.isNegative())
            .isPresent();
    }

    private Duration cachePropagationFence() {
        return maxStateStaleness().plus(drainClockSkewMargin());
    }

    private Duration maxStateStaleness() {
        return resilienceConfig
            .map(PipelineResilienceConfig::shared)
            .map(PipelineResilienceConfig.SharedConfig::maxStateStaleness)
            .filter(duration -> !duration.isNegative())
            .orElse(DEFAULT_MAX_STATE_STALENESS);
    }

    private Duration backendRetryDelay() {
        return resilienceConfig
            .map(PipelineResilienceConfig::shared)
            .map(PipelineResilienceConfig.SharedConfig::backendRetryDelay)
            .filter(duration -> !duration.isZero() && !duration.isNegative())
            .orElse(DEFAULT_BACKEND_RETRY_DELAY);
    }

    private Duration maintenanceRetryDelay() {
        return resilienceConfig
            .map(PipelineResilienceConfig::shared)
            .map(PipelineResilienceConfig.SharedConfig::maintenanceRetryDelay)
            .filter(duration -> !duration.isZero() && !duration.isNegative())
            .orElse(DEFAULT_MAINTENANCE_RETRY_DELAY);
    }

    private Duration maxMaintenanceHoldTtl() {
        return resilienceConfig
            .map(PipelineResilienceConfig::shared)
            .map(PipelineResilienceConfig.SharedConfig::maxMaintenanceHoldTtl)
            .filter(duration -> !duration.isZero() && !duration.isNegative())
            .orElse(DEFAULT_MAX_HOLD_TTL);
    }

    private Duration drainClockSkewMargin() {
        return resilienceConfig
            .map(PipelineResilienceConfig::shared)
            .map(PipelineResilienceConfig.SharedConfig::drainClockSkewMargin)
            .filter(duration -> !duration.isNegative())
            .orElse(DEFAULT_DRAIN_CLOCK_SKEW_MARGIN);
    }

    private static <T> Optional<T> resolveOptional(Instance<T> instance) {
        if (instance == null || instance.isUnsatisfied() || instance.isAmbiguous()) {
            return Optional.empty();
        }
        return Optional.of(instance.get());
    }

    private static boolean hasText(String value) {
        return value != null && !value.isBlank();
    }
}
