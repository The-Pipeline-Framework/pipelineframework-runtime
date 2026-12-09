package org.pipelineframework;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;

import org.junit.jupiter.api.Test;
import org.pipelineframework.command.DynamoCommandEffectStore;
import org.pipelineframework.orchestrator.DurableStoreMetadata;
import org.pipelineframework.query.DynamoQueryCaptureStore;
import software.amazon.awssdk.services.dynamodb.DynamoDbClient;

class AwsQueueAsyncCoordinatorIdentityTest {

    @Test
    void dynamoStoresExposeDurableStoreMetadataForRuntimeIdentity() {
        DynamoDbClient client = mock(DynamoDbClient.class);
        var commandStore = new DynamoCommandEffectStore(client, "observed-effects");
        var queryStore = new DynamoQueryCaptureStore(client, "observed-captures");

        DurableStoreMetadata commandMetadata = assertInstanceOf(DurableStoreMetadata.class, commandStore);
        assertEquals("dynamo", commandMetadata.providerName());
        assertEquals("observed-effects", commandMetadata.tableName());
        assertTrue(commandStore.supportsRecovery());

        DurableStoreMetadata queryMetadata = assertInstanceOf(DurableStoreMetadata.class, queryStore);
        assertEquals("dynamo", queryMetadata.providerName());
        assertEquals("observed-captures", queryMetadata.tableName());
    }
}
