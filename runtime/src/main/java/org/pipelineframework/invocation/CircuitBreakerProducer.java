package org.pipelineframework.invocation;

import java.time.Clock;
import java.time.Instant;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;

import jakarta.enterprise.inject.Instance;
import jakarta.enterprise.inject.Produces;
import jakarta.inject.Singleton;

import org.pipelineframework.config.PipelineResilienceConfig;
import org.pipelineframework.runtime.core.resilience.CircuitBreaker;
import org.pipelineframework.runtime.core.resilience.CircuitIdentity;
import org.pipelineframework.runtime.core.resilience.CircuitOutcome;
import org.pipelineframework.runtime.core.resilience.CircuitPolicy;
import org.pipelineframework.runtime.core.resilience.InMemoryCircuitBreaker;
import org.pipelineframework.runtime.core.resilience.ScopeRoutingCircuitBreaker;
import org.pipelineframework.runtime.core.resilience.SharedCircuitBreaker;
import org.pipelineframework.runtime.core.resilience.SharedCircuitProbe;
import org.pipelineframework.runtime.core.resilience.SharedCircuitProbeDecision;
import org.pipelineframework.runtime.core.resilience.SharedCircuitSnapshot;
import org.pipelineframework.runtime.core.resilience.SharedCircuitStateStore;

/**
 * Supplies scope-specific circuit implementations without presenting local protection as shared.
 */
@Singleton
final class CircuitBreakerProducer {

    @Produces
    @Singleton
    CircuitBreaker circuitBreaker(
        CircuitTelemetry telemetry,
        PipelineResilienceConfig resilienceConfig,
        Instance<SharedCircuitStateStore> sharedStores
    ) {
        Clock clock = Clock.systemUTC();
        CircuitBreaker local = new InMemoryCircuitBreaker(clock, telemetry);
        SharedCircuitStateStore sharedStore = resolveSharedStore(sharedStores);
        CircuitBreaker shared = new SharedCircuitBreaker(
            sharedStore,
            clock,
            resilienceConfig.shared().maxStateStaleness(),
            resilienceConfig.shared().backendRetryDelay(),
            resilienceConfig.shared().maintenanceRetryDelay(),
            telemetry);
        return new ScopeRoutingCircuitBreaker(local, shared);
    }

    private static SharedCircuitStateStore resolveSharedStore(Instance<SharedCircuitStateStore> sharedStores) {
        if (sharedStores == null || sharedStores.isUnsatisfied()) {
            return UnsupportedSharedCircuitStateStore.INSTANCE;
        }
        if (sharedStores.isAmbiguous()) {
            throw new IllegalStateException("Multiple SharedCircuitStateStore CDI beans found");
        }
        return sharedStores.get();
    }

    private enum UnsupportedSharedCircuitStateStore implements SharedCircuitStateStore, SharedCircuitStoreReadiness {
        INSTANCE;

        @Override
        public boolean isSharedCircuitStoreConfigured() {
            return false;
        }

        private static <T> CompletionStage<T> unsupported() {
            return CompletableFuture.failedStage(new IllegalStateException(
                "SHARED_DEPENDENCY circuit breaker requires org.pipelineframework:pipelineframework-runtime-aws "
                    + "or a custom SharedCircuitStateStore CDI bean"));
        }

        @Override
        public CompletionStage<SharedCircuitSnapshot> read(CircuitIdentity identity, CircuitPolicy policy) {
            return unsupported();
        }

        @Override
        public CompletionStage<SharedCircuitSnapshot> recordHealthFailures(
            CircuitIdentity identity,
            CircuitPolicy policy,
            int failures,
            Instant observedAt
        ) {
            return unsupported();
        }

        @Override
        public CompletionStage<SharedCircuitProbeDecision> acquireHalfOpenProbe(
            CircuitIdentity identity,
            CircuitPolicy policy,
            String owner,
            Instant now
        ) {
            return unsupported();
        }

        @Override
        public CompletionStage<Void> completeProbe(
            CircuitIdentity identity,
            CircuitPolicy policy,
            SharedCircuitProbe probe,
            CircuitOutcome outcome,
            Instant completedAt
        ) {
            return unsupported();
        }
    }
}
