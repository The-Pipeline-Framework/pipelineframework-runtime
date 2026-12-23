package org.pipelineframework.command;

import io.smallrye.mutiny.Uni;

/**
 * Coordinator-owned, app-free persistence backend for brokered {@link CommandEffectStore} operations.
 *
 * <p>Every method takes the {@code verifiedTenantId} derived strictly by the Coordinator from the
 * authenticated worker registration record rather than from caller-supplied payload fields.</p>
 */
public interface CoordinatorCommandEffectBackend {

    /** Whether a durable backend store and table are configured for Coordinator-brokered Command effects. */
    boolean isConfigured();

    Uni<CommandEffectResponse> find(String verifiedTenantId, CommandEffectFindRequest request);

    Uni<CommandEffectResponse> createPending(String verifiedTenantId, CommandEffectCreatePendingRequest request);

    Uni<CommandEffectResponse> createAttempt(String verifiedTenantId, CommandEffectCreateAttemptRequest request);

    Uni<CommandEffectResponse> claimPendingDispatch(String verifiedTenantId, CommandEffectClaimDispatchRequest request);

    Uni<CommandEffectResponse> reconcileSucceeded(String verifiedTenantId, CommandEffectReconcileSucceededRequest request);

    Uni<CommandEffectResponse> markDispatching(String verifiedTenantId, CommandEffectMarkDispatchingRequest request);

    Uni<CommandEffectResponse> markSucceeded(String verifiedTenantId, CommandEffectMarkSucceededRequest request);

    Uni<CommandEffectResponse> markOutcome(String verifiedTenantId, CommandEffectMarkOutcomeRequest request);
}
