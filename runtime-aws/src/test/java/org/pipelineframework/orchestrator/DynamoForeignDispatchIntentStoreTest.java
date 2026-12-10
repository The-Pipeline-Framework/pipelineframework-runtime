package org.pipelineframework.orchestrator;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.util.List;

import jakarta.enterprise.inject.Instance;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import software.amazon.awssdk.services.dynamodb.DynamoDbClient;
import software.amazon.awssdk.services.dynamodb.model.ConditionalCheckFailedException;
import software.amazon.awssdk.services.dynamodb.model.PutItemRequest;
import software.amazon.awssdk.services.dynamodb.model.PutItemResponse;

class DynamoForeignDispatchIntentStoreTest {

    @Test
    void dynamoDispatchIntentStoreUsesConditionalPutItemOnly() {
        DynamoDbClient mockDynamo = mock(DynamoDbClient.class);
        when(mockDynamo.putItem(any(PutItemRequest.class)))
            .thenReturn(PutItemResponse.builder().build())
            .thenThrow(ConditionalCheckFailedException.builder().message("exists").build())
            .thenReturn(PutItemResponse.builder().build());

        var store = new DynamoForeignDispatchIntentStore(mockDynamo, "tpf-dispatch-intents");
        var intent = new ForeignDispatchIntent(
            "tenant-1", "exec-1", 1L, 0, "exec-1:0:0", 0, "approveInvoice",
            "https://worker.internal/tpf/functions/approveInvoice", "abc123", 1000L);

        assertEquals(ForeignDispatchIntentStore.ReservationOutcome.RESERVED, store.reserve(intent));
        assertEquals(ForeignDispatchIntentStore.ReservationOutcome.ALREADY_DISPATCHED_UNCERTAIN, store.reserve(intent));
        store.recordSettlement(intent, ForeignDispatchIntentStore.SettlementStatus.VALIDATED_SUCCEEDED, 2000L);

        ArgumentCaptor<PutItemRequest> captor = ArgumentCaptor.forClass(PutItemRequest.class);
        verify(mockDynamo, times(3)).putItem(captor.capture());
        List<PutItemRequest> requests = captor.getAllValues();
        for (PutItemRequest req : requests) {
            assertEquals("tpf-dispatch-intents", req.tableName());
            assertEquals("attribute_not_exists(#pk) AND attribute_not_exists(#sk)", req.conditionExpression());
        }
        assertEquals("RESERVE", requests.get(0).item().get("sk").s());
        assertEquals("SETTLE", requests.get(2).item().get("sk").s());
        assertEquals("VALIDATED_SUCCEEDED", requests.get(2).item().get("settlementStatus").s());
        assertFalse(requests.get(0).item().containsKey("sharedSecret"));
    }

    @Test
    @SuppressWarnings("unchecked")
    void awsProviderResolvesDynamoStoreViaPolyglotProducersSpi() {
        PolyglotRuntimeConfig dynamoCfg = mock(PolyglotRuntimeConfig.class);
        when(dynamoCfg.dispatchIntentStore()).thenReturn("dynamo");
        when(dynamoCfg.dispatchIntentTable()).thenReturn("tpf-dispatch-intents");

        PolyglotRuntimeProducers producers = new PolyglotRuntimeProducers();

        Instance<DynamoDbClient> emptyDynamo = mock(Instance.class);
        when(emptyDynamo.isUnsatisfied()).thenReturn(true);
        assertThrows(IllegalStateException.class,
            () -> producers.createIntentStore(dynamoCfg, List.of(new AwsForeignDispatchIntentStoreProvider(emptyDynamo))));

        Instance<DynamoDbClient> presentDynamo = mock(Instance.class);
        when(presentDynamo.isUnsatisfied()).thenReturn(false);
        when(presentDynamo.isAmbiguous()).thenReturn(false);
        when(presentDynamo.get()).thenReturn(mock(DynamoDbClient.class));
        assertInstanceOf(DynamoForeignDispatchIntentStore.class,
            producers.createIntentStore(dynamoCfg, List.of(new AwsForeignDispatchIntentStoreProvider(presentDynamo))));
    }
}
