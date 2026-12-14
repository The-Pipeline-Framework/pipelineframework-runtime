package org.pipelineframework.orchestrator;

import jakarta.enterprise.context.ApplicationScoped;

import io.smallrye.mutiny.Uni;

/**
 * Default no-op {@link StepUsageSink} used when no external usage metering sink is enabled.
 */
@ApplicationScoped
public class NoopStepUsageSink implements StepUsageSink {

    @Override
    public String providerName() {
        return "noop";
    }

    @Override
    public int priority() {
        return -100;
    }

    @Override
    public Uni<Void> publish(StepUsageRecord record) {
        return Uni.createFrom().voidItem();
    }
}
