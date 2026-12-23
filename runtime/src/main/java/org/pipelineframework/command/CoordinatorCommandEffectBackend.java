package org.pipelineframework.command;

import io.smallrye.mutiny.Uni;
import org.pipelineframework.orchestrator.RegisteredRestWorkerTargets;

/**
 * Coordinator-owned, app-free persistence backend for brokered {@link CommandEffectStore} operations.
 *
 * <p>Every method takes the server-verified {@link RegisteredRestWorkerTargets.AuthenticatedCommandWorker}
 * derived strictly from the registered worker target and retained release binding, enforcing both
 * {@code (tenantId, pipelineId)} partition isolation and active recovery-binding release ownership.</p>
 */
public interface CoordinatorCommandEffectBackend {

    /** Whether a durable backend store and table are configured for Coordinator-brokered Command effects. */
    boolean isConfigured();

    Uni<CommandEffectResponse> find(
        RegisteredRestWorkerTargets.AuthenticatedCommandWorker worker,
        CommandEffectFindRequest request);

    Uni<CommandEffectResponse> createPending(
        RegisteredRestWorkerTargets.AuthenticatedCommandWorker worker,
        CommandEffectCreatePendingRequest request);

    Uni<CommandEffectResponse> createAttempt(
        RegisteredRestWorkerTargets.AuthenticatedCommandWorker worker,
        CommandEffectCreateAttemptRequest request);

    Uni<CommandEffectResponse> claimPendingDispatch(
        RegisteredRestWorkerTargets.AuthenticatedCommandWorker worker,
        CommandEffectClaimDispatchRequest request);

    Uni<CommandEffectResponse> reconcileSucceeded(
        RegisteredRestWorkerTargets.AuthenticatedCommandWorker worker,
        CommandEffectReconcileSucceededRequest request);

    Uni<CommandEffectResponse> markDispatching(
        RegisteredRestWorkerTargets.AuthenticatedCommandWorker worker,
        CommandEffectMarkDispatchingRequest request);

    Uni<CommandEffectResponse> markSucceeded(
        RegisteredRestWorkerTargets.AuthenticatedCommandWorker worker,
        CommandEffectMarkSucceededRequest request);

    Uni<CommandEffectResponse> markOutcome(
        RegisteredRestWorkerTargets.AuthenticatedCommandWorker worker,
        CommandEffectMarkOutcomeRequest request);
}
