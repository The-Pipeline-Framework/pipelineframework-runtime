package org.pipelineframework.orchestrator;

import io.smallrye.mutiny.Uni;

/**
 * Internal SPI for local control-plane admission checks.
 */
public interface ControlPlaneAdmissionPolicy {

    /**
     * Admit or deny one control-plane operation.
     *
     * @param request admission request
     * @return admission decision
     */
    ControlPlaneAdmissionDecision admit(ControlPlaneAdmissionRequest request);

    /**
     * Reactive counterpart of {@link #admit(ControlPlaneAdmissionRequest)} safe for event-loop threads.
     *
     * @param request admission request
     * @return admission decision
     */
    default Uni<ControlPlaneAdmissionDecision> admitAsync(ControlPlaneAdmissionRequest request) {
        return Uni.createFrom().item(() -> admit(request));
    }

    /**
     * Admit or deny one transition and optionally acquire a tenant-scoped permit.
     *
     * @param request admission request
     * @return transition admission result
     */
    default ControlPlaneTransitionAdmission admitTransition(ControlPlaneAdmissionRequest request) {
        ControlPlaneAdmissionDecision decision = admit(request);
        if (!decision.allowed()) {
            return ControlPlaneTransitionAdmission.denied(decision);
        }
        return ControlPlaneTransitionAdmission.admitted(ControlPlaneTransitionPermit.noop());
    }

    /**
     * Reactive counterpart of {@link #admitTransition(ControlPlaneAdmissionRequest)} safe for event-loop threads.
     *
     * @param request admission request
     * @return transition admission result
     */
    default Uni<ControlPlaneTransitionAdmission> admitTransitionAsync(ControlPlaneAdmissionRequest request) {
        return Uni.createFrom().item(() -> admitTransition(request));
    }

    /**
     * Null-safe bridge for reactive callers when a test double or custom mock only stubs {@link #admit}.
     *
     * @param policy admission policy
     * @param request admission request
     * @return reactive admission decision
     */
    static Uni<ControlPlaneAdmissionDecision> admitOrFallback(
        ControlPlaneAdmissionPolicy policy,
        ControlPlaneAdmissionRequest request
    ) {
        Uni<ControlPlaneAdmissionDecision> uni = policy.admitAsync(request);
        return uni != null ? uni : Uni.createFrom().item(() -> policy.admit(request));
    }

    /**
     * Null-safe bridge for reactive callers when a test double or custom mock only stubs {@link #admitTransition}.
     *
     * @param policy admission policy
     * @param request admission request
     * @return reactive transition admission result
     */
    static Uni<ControlPlaneTransitionAdmission> admitTransitionOrFallback(
        ControlPlaneAdmissionPolicy policy,
        ControlPlaneAdmissionRequest request
    ) {
        Uni<ControlPlaneTransitionAdmission> uni = policy.admitTransitionAsync(request);
        return uni != null ? uni : Uni.createFrom().item(() -> policy.admitTransition(request));
    }
}
