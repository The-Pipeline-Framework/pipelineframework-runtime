package org.pipelineframework.invocation;

import java.time.Clock;

import jakarta.enterprise.inject.Disposes;
import jakarta.enterprise.inject.Produces;
import jakarta.inject.Singleton;

import io.quarkus.arc.DefaultBean;
import org.pipelineframework.config.PipelineResilienceConfig;
import org.pipelineframework.runtime.core.resilience.SharedCircuitStateStore;

/**
 * Produces the default DynamoDB-backed {@link SharedCircuitStateStore} when {@code pipelineframework-runtime-aws} is present.
 */
@Singleton
public final class AwsSharedCircuitStateStoreProducer {

    @Produces
    @Singleton
    @DefaultBean
    SharedCircuitStateStore sharedCircuitStateStore(PipelineResilienceConfig resilienceConfig) {
        return new DynamoSharedCircuitStateStore(resilienceConfig.shared(), Clock.systemUTC());
    }

    void close(@Disposes SharedCircuitStateStore store) {
        if (store instanceof DynamoSharedCircuitStateStore dynamoStore) {
            dynamoStore.close();
        }
    }
}
