package org.pipelineframework.orchestrator;

import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.inject.Instance;
import jakarta.inject.Inject;

import software.amazon.awssdk.services.dynamodb.DynamoDbClient;

/**
 * Registers the DynamoDB {@link ForeignDispatchIntentStore} backend when {@code pipelineframework-runtime-aws} is present.
 */
@ApplicationScoped
public class AwsForeignDispatchIntentStoreProvider implements ForeignDispatchIntentStoreProvider {

    @Inject
    Instance<DynamoDbClient> dynamoClients;

    public AwsForeignDispatchIntentStoreProvider() {
    }

    public AwsForeignDispatchIntentStoreProvider(Instance<DynamoDbClient> dynamoClients) {
        this.dynamoClients = dynamoClients;
    }

    @Override
    public String providerName() {
        return "dynamo";
    }

    @Override
    public ForeignDispatchIntentStore create(PolyglotRuntimeConfig runtimeConfig) {
        if (dynamoClients == null || dynamoClients.isUnsatisfied()) {
            throw new IllegalStateException(
                "pipeline.polyglot.dispatch-intent-store=dynamo requires a DynamoDbClient CDI bean");
        }
        if (dynamoClients.isAmbiguous()) {
            throw new IllegalStateException(
                "Multiple DynamoDbClient CDI beans found for pipeline.polyglot.dispatch-intent-store=dynamo");
        }
        return new DynamoForeignDispatchIntentStore(dynamoClients.get(), runtimeConfig.dispatchIntentTable());
    }
}
