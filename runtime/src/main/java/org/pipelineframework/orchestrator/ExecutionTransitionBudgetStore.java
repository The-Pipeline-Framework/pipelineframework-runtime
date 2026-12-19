package org.pipelineframework.orchestrator;

import io.smallrye.mutiny.Uni;

/**
 * Optional extension interface for {@link ExecutionStateStore} implementations capable of
 * atomically fencing concurrent itemized Await item continuations against an execution's
 * maximum transition ceiling.
 */
public interface ExecutionTransitionBudgetStore {

    /**
     * Atomically reserves one transition slot against a suspended execution while its status is
     * {@link ExecutionStatus#WAITING_EXTERNAL} and {@code executedTransitions < maxTransitions}.
     *
     * @param tenantId tenant identifier
     * @param executionId parent execution identifier
     * @param maxTransitions inclusive maximum transitions permitted on the execution (must be positive)
     * @param nowEpochMs current timestamp in epoch milliseconds
     * @return {@code true} if the slot was reserved, {@code false} if exhausted or no longer waiting
     */
    Uni<Boolean> tryReserveWaitingExternalTransition(
        String tenantId,
        String executionId,
        int maxTransitions,
        long nowEpochMs);

    /**
     * Returns the 1-based retry attempt count for the current step of an execution, scoped to the
     * active step and reset when advancing across steps or Await boundaries.
     *
     * @param tenantId tenant identifier
     * @param executionId execution identifier
     * @return 1-based step-local retry attempt count ({@code 1} before the first retry on the step)
     */
    Uni<Integer> nextStepRetryAttempt(String tenantId, String executionId);
}
