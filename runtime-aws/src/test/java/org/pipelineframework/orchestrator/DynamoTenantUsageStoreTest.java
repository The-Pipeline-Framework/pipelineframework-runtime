package org.pipelineframework.orchestrator;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;

import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import software.amazon.awssdk.services.dynamodb.DynamoDbClient;
import software.amazon.awssdk.services.dynamodb.model.AttributeValue;
import software.amazon.awssdk.services.dynamodb.model.CancellationReason;
import software.amazon.awssdk.services.dynamodb.model.GetItemRequest;
import software.amazon.awssdk.services.dynamodb.model.GetItemResponse;
import software.amazon.awssdk.services.dynamodb.model.TransactWriteItemsRequest;
import software.amazon.awssdk.services.dynamodb.model.TransactWriteItemsResponse;
import software.amazon.awssdk.services.dynamodb.model.TransactionCanceledException;
import software.amazon.awssdk.services.dynamodb.model.UpdateItemRequest;
import software.amazon.awssdk.services.dynamodb.model.UpdateItemResponse;

/**
 * Verifies lean 1-WCU rollup-only default and opt-in 4-WCU TransactWriteItems step-ledger mode
 * in {@link DynamoTenantUsageStore}.
 */
class DynamoTenantUsageStoreTest {

    private static final long NOW_MS = Instant.parse("2026-12-14T10:00:00Z").toEpochMilli();

    @Test
    void leanRollupOnlyDefaultPerformsSingleUpdateItemWithoutStepLedgerWrite() {
        DynamoDbClient ddb = mock(DynamoDbClient.class);
        PipelineOrchestratorConfig config = mockConfig(false);
        DynamoTenantUsageStore store = new DynamoTenantUsageStore(ddb, config);

        when(ddb.updateItem(any(UpdateItemRequest.class))).thenReturn(UpdateItemResponse.builder()
            .attributes(Map.of(
                DynamoTenantUsageStore.WORKER_WALL_MS, AttributeValue.builder().n("2000").build(),
                DynamoTenantUsageStore.WORKER_MB_MS, AttributeValue.builder().n("1024000").build(),
                DynamoTenantUsageStore.TRANSITIONS, AttributeValue.builder().n("1").build(),
                DynamoTenantUsageStore.FINISHED_ITEMS, AttributeValue.builder().n("1").build(),
                DynamoTenantUsageStore.CONSECUTIVE_FAILURES, AttributeValue.builder().n("0").build(),
                DynamoTenantUsageStore.UPDATED_AT_EPOCH_MS, AttributeValue.builder().n(Long.toString(NOW_MS)).build()))
            .build());

        StepUsageRecord record = sampleRecord(StepUsageStatus.COMPLETED, 1L);
        TenantUsageRecordResult result = store.recordStepUsage(record, TenantBudgetPolicy.unbounded("t1"))
            .await().indefinitely();

        assertTrue(result.applied());
        assertFalse(result.autoPauseTriggered());
        assertEquals(1_024_000L, result.snapshot().workerMbMs());
        verify(ddb, times(1)).updateItem(any(UpdateItemRequest.class));
        verify(ddb, never()).transactWriteItems(any(TransactWriteItemsRequest.class));
    }

    @Test
    void optInLedgerModeUsesConditionalPutTransactWriteAndDeduplicatesReplays() {
        DynamoDbClient ddb = mock(DynamoDbClient.class);
        PipelineOrchestratorConfig config = mockConfig(true);
        DynamoTenantUsageStore store = new DynamoTenantUsageStore(ddb, config);

        when(ddb.transactWriteItems(any(TransactWriteItemsRequest.class)))
            .thenReturn(TransactWriteItemsResponse.builder().build())
            .thenThrow(TransactionCanceledException.builder()
                .cancellationReasons(List.of(
                    CancellationReason.builder().code("ConditionalCheckFailed").build(),
                    CancellationReason.builder().code("None").build()))
                .build());
        when(ddb.getItem(any(GetItemRequest.class))).thenReturn(GetItemResponse.builder()
            .item(Map.of(
                DynamoTenantUsageStore.WORKER_WALL_MS, AttributeValue.builder().n("2000").build(),
                DynamoTenantUsageStore.WORKER_MB_MS, AttributeValue.builder().n("1024000").build(),
                DynamoTenantUsageStore.TRANSITIONS, AttributeValue.builder().n("1").build(),
                DynamoTenantUsageStore.FINISHED_ITEMS, AttributeValue.builder().n("1").build(),
                DynamoTenantUsageStore.CONSECUTIVE_FAILURES, AttributeValue.builder().n("0").build(),
                DynamoTenantUsageStore.UPDATED_AT_EPOCH_MS, AttributeValue.builder().n(Long.toString(NOW_MS)).build()))
            .build());

        StepUsageRecord record = sampleRecord(StepUsageStatus.COMPLETED, 1L);
        TenantUsageRecordResult first = store.recordStepUsage(record, TenantBudgetPolicy.unbounded("t1"))
            .await().indefinitely();
        assertTrue(first.applied());

        ArgumentCaptor<TransactWriteItemsRequest> captor = ArgumentCaptor.forClass(TransactWriteItemsRequest.class);
        verify(ddb, times(1)).transactWriteItems(captor.capture());
        assertEquals(2, captor.getValue().transactItems().size());
        assertEquals("attribute_not_exists(pk)", captor.getValue().transactItems().get(0).put().conditionExpression());

        // Duplicate idempotencyKey returns applied=false cleanly
        TenantUsageRecordResult replay = store.recordStepUsage(record, TenantBudgetPolicy.unbounded("t1"))
            .await().indefinitely();
        assertFalse(replay.applied());
        assertEquals(1_024_000L, replay.snapshot().workerMbMs());
    }

    @Test
    void triggersAutoPauseUpdateWhenConsecutiveFailureThresholdIsReached() {
        DynamoDbClient ddb = mock(DynamoDbClient.class);
        PipelineOrchestratorConfig config = mockConfig(false);
        DynamoTenantUsageStore store = new DynamoTenantUsageStore(ddb, config);

        long expectedPauseUntil = NOW_MS + Duration.ofMinutes(15).toMillis();
        when(ddb.updateItem(any(UpdateItemRequest.class)))
            .thenReturn(UpdateItemResponse.builder()
                .attributes(Map.of(
                    DynamoTenantUsageStore.WORKER_WALL_MS, AttributeValue.builder().n("100").build(),
                    DynamoTenantUsageStore.WORKER_MB_MS, AttributeValue.builder().n("51200").build(),
                    DynamoTenantUsageStore.TRANSITIONS, AttributeValue.builder().n("3").build(),
                    DynamoTenantUsageStore.FINISHED_ITEMS, AttributeValue.builder().n("0").build(),
                    DynamoTenantUsageStore.CONSECUTIVE_FAILURES, AttributeValue.builder().n("3").build(),
                    DynamoTenantUsageStore.UPDATED_AT_EPOCH_MS, AttributeValue.builder().n(Long.toString(NOW_MS)).build()))
                .build())
            .thenReturn(UpdateItemResponse.builder()
                .attributes(Map.of(
                    DynamoTenantUsageStore.WORKER_WALL_MS, AttributeValue.builder().n("100").build(),
                    DynamoTenantUsageStore.WORKER_MB_MS, AttributeValue.builder().n("51200").build(),
                    DynamoTenantUsageStore.TRANSITIONS, AttributeValue.builder().n("3").build(),
                    DynamoTenantUsageStore.FINISHED_ITEMS, AttributeValue.builder().n("0").build(),
                    DynamoTenantUsageStore.CONSECUTIVE_FAILURES, AttributeValue.builder().n("3").build(),
                    DynamoTenantUsageStore.AUTO_PAUSED_UNTIL_EPOCH_MS,
                    AttributeValue.builder().n(Long.toString(expectedPauseUntil)).build(),
                    DynamoTenantUsageStore.UPDATED_AT_EPOCH_MS, AttributeValue.builder().n(Long.toString(NOW_MS)).build()))
                .build());

        TenantBudgetPolicy policy = TenantBudgetPolicy.builder("t1")
            .maxConsecutiveFailures(3)
            .consecutiveFailurePauseDuration(Duration.ofMinutes(15))
            .build();
        TenantUsageRecordResult result = store.recordStepUsage(sampleRecord(StepUsageStatus.FAILED, 0L), policy)
            .await().indefinitely();

        assertTrue(result.applied());
        assertTrue(result.autoPauseTriggered());
        assertEquals(expectedPauseUntil, result.snapshot().autoPausedUntilEpochMs().orElseThrow());
        verify(ddb, times(2)).updateItem(any(UpdateItemRequest.class));
    }

    private static StepUsageRecord sampleRecord(StepUsageStatus status, long finishedItems) {
        return new StepUsageRecord(
            StepUsageRecord.deterministicIdempotencyKey("t1", "exec-1", "tk-1", 0, "step-return"),
            "t1", Optional.empty(), "orders", "1.0.0", "1.0.0-r1", "exec-1", 0, Optional.empty(),
            0, "tk-1", 1, 2_000L, OptionalInt.of(512), 1_024_000L, 256L, 512L,
            status, finishedItems, "2026-12", NOW_MS);
    }

    private static PipelineOrchestratorConfig mockConfig(boolean stepLedgerEnabled) {
        PipelineOrchestratorConfig config = mock(PipelineOrchestratorConfig.class);
        PipelineOrchestratorConfig.DynamoConfig dynamo = mock(PipelineOrchestratorConfig.DynamoConfig.class);
        PipelineOrchestratorConfig.BudgetsConfig budgets = mock(PipelineOrchestratorConfig.BudgetsConfig.class);
        when(dynamo.tenantUsageTable()).thenReturn("tpf_tenant_usage");
        when(budgets.dynamoStepLedgerEnabled()).thenReturn(stepLedgerEnabled);
        when(budgets.usageTtlDays()).thenReturn(90);
        when(config.dynamo()).thenReturn(dynamo);
        when(config.budgets()).thenReturn(budgets);
        return config;
    }
}
