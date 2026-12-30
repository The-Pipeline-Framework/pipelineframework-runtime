package org.pipelineframework.invocation;

/**
 * Optional readiness indicator for {@link org.pipelineframework.runtime.core.resilience.SharedCircuitStateStore}
 * implementations whose backing infrastructure is configured via runtime properties.
 */
public interface SharedCircuitStoreReadiness {

    /**
     * Returns {@code true} when the shared circuit backing store is configured and ready for use.
     */
    boolean isSharedCircuitStoreConfigured();
}
