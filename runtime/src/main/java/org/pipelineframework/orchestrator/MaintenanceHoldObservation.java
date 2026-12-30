package org.pipelineframework.orchestrator;

import java.time.Duration;
import java.time.Instant;
import java.util.Objects;
import java.util.Optional;

import org.pipelineframework.runtime.core.resilience.SharedCircuitHold;
import org.pipelineframework.runtime.core.resilience.SharedCircuitSnapshot;
import org.pipelineframework.runtime.core.resilience.SharedCircuitStatus;

/**
 * Authoritative observation of a proactive maintenance hold and its drain/quiesce barrier.
 *
 * <p>{@code drained} is {@code true} only when all three hold-barrier invariants hold at
 * {@code observedAt}: (1) the circuit is actively {@link SharedCircuitStatus#HELD} with an
 * unexpired lease, (2) the cross-replica cache propagation fence
 * ({@code heldAt + maxStateStaleness + drainClockSkewMargin}) has elapsed, and (3) zero unexpired
 * {@link ExecutionStatus#RUNNING} execution leases remain in the observed scope.</p>
 */
public record MaintenanceHoldObservation(
    String circuitIdentity,
    SharedCircuitStatus status,
    Optional<SharedCircuitHold> hold,
    Instant observedAt,
    Optional<Instant> cacheFenceExpiresAt,
    boolean cacheFenceSatisfied,
    int activeInFlightExecutions,
    int expiredLeaseExecutions,
    boolean drained
) {
    public MaintenanceHoldObservation {
        Objects.requireNonNull(circuitIdentity, "circuitIdentity must not be null");
        circuitIdentity = circuitIdentity.trim();
        if (circuitIdentity.isEmpty()) {
            throw new IllegalArgumentException("circuitIdentity must not be blank");
        }
        Objects.requireNonNull(status, "status must not be null");
        hold = Objects.requireNonNull(hold, "hold must not be null");
        Objects.requireNonNull(observedAt, "observedAt must not be null");
        cacheFenceExpiresAt = Objects.requireNonNull(cacheFenceExpiresAt, "cacheFenceExpiresAt must not be null");
        if (activeInFlightExecutions < 0 || expiredLeaseExecutions < 0) {
            throw new IllegalArgumentException("Execution counts must not be negative");
        }
    }

    public static MaintenanceHoldObservation from(
        String circuitIdentity,
        SharedCircuitSnapshot snapshot,
        InFlightExecutionObservation inFlight,
        Instant observedAt,
        Duration cachePropagationFence
    ) {
        return from(circuitIdentity, snapshot, inFlight, observedAt, observedAt, cachePropagationFence);
    }

    public static MaintenanceHoldObservation from(
        String circuitIdentity,
        SharedCircuitSnapshot snapshot,
        InFlightExecutionObservation inFlight,
        Instant countStartedAt,
        Instant observedAt,
        Duration cachePropagationFence
    ) {
        Objects.requireNonNull(snapshot, "snapshot must not be null");
        Objects.requireNonNull(inFlight, "inFlight must not be null");
        Objects.requireNonNull(countStartedAt, "countStartedAt must not be null");
        Objects.requireNonNull(observedAt, "observedAt must not be null");
        Objects.requireNonNull(cachePropagationFence, "cachePropagationFence must not be null");
        boolean activeHold = snapshot.isHeldAt(observedAt);
        Optional<Instant> fenceExpiresAt = activeHold
            ? snapshot.hold().map(h -> h.heldAt().plus(cachePropagationFence))
            : Optional.empty();
        boolean fenceSatisfied = activeHold
            && fenceExpiresAt.filter(fence -> !countStartedAt.isBefore(fence)).isPresent();
        boolean drained = activeHold && fenceSatisfied && inFlight.activeLeasedExecutions() == 0;
        return new MaintenanceHoldObservation(
            circuitIdentity,
            snapshot.status(),
            snapshot.hold(),
            observedAt,
            fenceExpiresAt,
            fenceSatisfied,
            inFlight.activeLeasedExecutions(),
            inFlight.expiredLeaseExecutions(),
            drained);
    }
}
