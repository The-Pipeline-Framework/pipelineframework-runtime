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
        DynamoTenantUsageStore store = newStore(ddb, false);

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
        DynamoTenantUsageStore store = newStore(ddb, true);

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
        DynamoTenantUsageStore store = newStore(ddb, false);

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

        ArgumentCaptor<UpdateItemRequest> pauseCaptor = ArgumentCaptor.forClass(UpdateItemRequest.class);
        verify(ddb, times(2)).updateItem(pauseCaptor.capture());
        UpdateItemRequest pauseReq = pauseCaptor.getAllValues().get(1);
        assertTrue(pauseReq.conditionExpression().contains(DynamoTenantUsageStore.PAUSE_GENERATION));
        assertFalse(pauseReq.conditionExpression().contains("consecutive_failures >="));
        assertTrue(pauseReq.updateExpression().contains(DynamoTenantUsageStore.TTL_EPOCH_S));
        assertTrue(pauseReq.updateExpression().contains(DynamoTenantUsageStore.SUMMARY_REV));
    }

    @Test
    void shortTtlIsExtendedPastLongerPauseDeadline() {
        DynamoDbClient ddb = mock(DynamoDbClient.class);
        PipelineOrchestratorConfig config = mock(PipelineOrchestratorConfig.class);
        PipelineOrchestratorConfig.DynamoConfig dynamo = mock(PipelineOrchestratorConfig.DynamoConfig.class);
        PipelineOrchestratorBudgetsConfig budgets = mock(PipelineOrchestratorBudgetsConfig.class);
        PipelineOrchestratorDynamoUsageConfig dynamoUsage = mock(PipelineOrchestratorDynamoUsageConfig.class);
        when(dynamoUsage.tenantUsageTable()).thenReturn("tpf_tenant_usage");
        when(budgets.dynamoStepLedgerEnabled()).thenReturn(false);
        when(budgets.usageTtlDays()).thenReturn(1);
        when(config.dynamo()).thenReturn(dynamo);
        DynamoTenantUsageStore store = new DynamoTenantUsageStore(ddb, config, budgets, dynamoUsage);

        long dec31Ms = Instant.parse("2026-12-31T12:00:00Z").toEpochMilli();
        long sevenDayPauseMs = dec31Ms + Duration.ofDays(7).toMillis();
        when(ddb.updateItem(any(UpdateItemRequest.class)))
            .thenReturn(UpdateItemResponse.builder()
                .attributes(Map.of(
                    DynamoTenantUsageStore.WORKER_WALL_MS, AttributeValue.builder().n("10").build(),
                    DynamoTenantUsageStore.WORKER_MB_MS, AttributeValue.builder().n("5120").build(),
                    DynamoTenantUsageStore.TRANSITIONS, AttributeValue.builder().n("1").build(),
                    DynamoTenantUsageStore.FINISHED_ITEMS, AttributeValue.builder().n("0").build(),
                    DynamoTenantUsageStore.CONSECUTIVE_FAILURES, AttributeValue.builder().n("1").build(),
                    DynamoTenantUsageStore.UPDATED_AT_EPOCH_MS, AttributeValue.builder().n(Long.toString(dec31Ms)).build()))
                .build())
            .thenReturn(UpdateItemResponse.builder()
                .attributes(Map.of(
                    DynamoTenantUsageStore.WORKER_WALL_MS, AttributeValue.builder().n("10").build(),
                    DynamoTenantUsageStore.WORKER_MB_MS, AttributeValue.builder().n("5120").build(),
                    DynamoTenantUsageStore.TRANSITIONS, AttributeValue.builder().n("1").build(),
                    DynamoTenantUsageStore.FINISHED_ITEMS, AttributeValue.builder().n("0").build(),
                    DynamoTenantUsageStore.CONSECUTIVE_FAILURES, AttributeValue.builder().n("1").build(),
                    DynamoTenantUsageStore.AUTO_PAUSED_UNTIL_EPOCH_MS,
                    AttributeValue.builder().n(Long.toString(sevenDayPauseMs)).build(),
                    DynamoTenantUsageStore.UPDATED_AT_EPOCH_MS, AttributeValue.builder().n(Long.toString(dec31Ms)).build()))
                .build());

        StepUsageRecord dec31Failure = new StepUsageRecord(
            StepUsageRecord.deterministicIdempotencyKey("t1", "exec-ttl", "tk-1", 0, "step-return"),
            "t1", Optional.empty(), "orders", "1.0.0", "1.0.0-r1", "exec-ttl", 0, Optional.empty(),
            0, "tk-1", 1, 10L, OptionalInt.of(512), 5120L, 64L, 64L,
            StepUsageStatus.FAILED, 0L, "2026-12", dec31Ms);
        TenantBudgetPolicy policy = TenantBudgetPolicy.builder("t1")
            .maxConsecutiveFailures(1)
            .consecutiveFailurePauseDuration(Duration.ofDays(7))
            .build();
        TenantUsageRecordResult result = store.recordStepUsage(dec31Failure, policy).await().indefinitely();
        assertTrue(result.autoPauseTriggered());

        ArgumentCaptor<UpdateItemRequest> captor = ArgumentCaptor.forClass(UpdateItemRequest.class);
        verify(ddb, times(2)).updateItem(captor.capture());
        UpdateItemRequest pauseWrite = captor.getAllValues().get(1);
        long writtenTtl = Long.parseLong(pauseWrite.expressionAttributeValues().get(":ttl").n());
        assertTrue(writtenTtl >= sevenDayPauseMs / 1000L,
            "Expected pause TTL >= pause end epoch seconds, got " + writtenTtl);
    }

    @Test
    void optInLedgerModeCommitsAutoPauseAtomicallyInsideThresholdTransaction() {
        DynamoDbClient ddb = mock(DynamoDbClient.class);
        DynamoTenantUsageStore store = newStore(ddb, true);

        long expectedPauseUntil = NOW_MS + Duration.ofMinutes(15).toMillis();
        when(ddb.getItem(any(GetItemRequest.class)))
            .thenReturn(GetItemResponse.builder().item(Map.of(
                DynamoTenantUsageStore.WORKER_WALL_MS, AttributeValue.builder().n("100").build(),
                DynamoTenantUsageStore.WORKER_MB_MS, AttributeValue.builder().n("51200").build(),
                DynamoTenantUsageStore.TRANSITIONS, AttributeValue.builder().n("2").build(),
                DynamoTenantUsageStore.FINISHED_ITEMS, AttributeValue.builder().n("0").build(),
                DynamoTenantUsageStore.CONSECUTIVE_FAILURES, AttributeValue.builder().n("2").build(),
                DynamoTenantUsageStore.SUMMARY_REV, AttributeValue.builder().n("2").build(),
                DynamoTenantUsageStore.UPDATED_AT_EPOCH_MS, AttributeValue.builder().n(Long.toString(NOW_MS)).build())).build())
            .thenReturn(GetItemResponse.builder().item(Map.of(
                DynamoTenantUsageStore.WORKER_WALL_MS, AttributeValue.builder().n("100").build(),
                DynamoTenantUsageStore.WORKER_MB_MS, AttributeValue.builder().n("51200").build(),
                DynamoTenantUsageStore.TRANSITIONS, AttributeValue.builder().n("3").build(),
                DynamoTenantUsageStore.FINISHED_ITEMS, AttributeValue.builder().n("0").build(),
                DynamoTenantUsageStore.CONSECUTIVE_FAILURES, AttributeValue.builder().n("3").build(),
                DynamoTenantUsageStore.AUTO_PAUSED_UNTIL_EPOCH_MS,
                AttributeValue.builder().n(Long.toString(expectedPauseUntil)).build(),
                DynamoTenantUsageStore.UPDATED_AT_EPOCH_MS, AttributeValue.builder().n(Long.toString(NOW_MS)).build())).build());
        when(ddb.transactWriteItems(any(TransactWriteItemsRequest.class)))
            .thenReturn(TransactWriteItemsResponse.builder().build());

        TenantBudgetPolicy policy = TenantBudgetPolicy.builder("t1")
            .maxConsecutiveFailures(3)
            .consecutiveFailurePauseDuration(Duration.ofMinutes(15))
            .build();
        TenantUsageRecordResult result = store.recordStepUsage(sampleRecord(StepUsageStatus.FAILED, 0L), policy)
            .await().indefinitely();

        assertTrue(result.applied());
        assertTrue(result.autoPauseTriggered());
        ArgumentCaptor<TransactWriteItemsRequest> captor = ArgumentCaptor.forClass(TransactWriteItemsRequest.class);
        verify(ddb, times(1)).transactWriteItems(captor.capture());
        String summaryUpdate = captor.getValue().transactItems().get(1).update().updateExpression();
        String summaryCond = captor.getValue().transactItems().get(1).update().conditionExpression();
        assertTrue(summaryUpdate.contains(DynamoTenantUsageStore.AUTO_PAUSED_UNTIL_EPOCH_MS));
        assertTrue(summaryCond.contains(DynamoTenantUsageStore.SUMMARY_REV));
        verify(ddb, never()).updateItem(any(UpdateItemRequest.class));
    }

    private static StepUsageRecord sampleRecord(StepUsageStatus status, long finishedItems) {
        return new StepUsageRecord(
            StepUsageRecord.deterministicIdempotencyKey("t1", "exec-1", "tk-1", 0, "step-return"),
            "t1", Optional.empty(), "orders", "1.0.0", "1.0.0-r1", "exec-1", 0, Optional.empty(),
            0, "tk-1", 1, 2_000L, OptionalInt.of(512), 1_024_000L, 256L, 512L,
            status, finishedItems, "2026-12", NOW_MS);
    }

    private static DynamoTenantUsageStore newStore(DynamoDbClient ddb, boolean stepLedgerEnabled) {
        PipelineOrchestratorConfig config = mock(PipelineOrchestratorConfig.class);
        PipelineOrchestratorConfig.DynamoConfig dynamo = mock(PipelineOrchestratorConfig.DynamoConfig.class);
        PipelineOrchestratorBudgetsConfig budgets = mock(PipelineOrchestratorBudgetsConfig.class);
        PipelineOrchestratorDynamoUsageConfig dynamoUsage = mock(PipelineOrchestratorDynamoUsageConfig.class);
        when(dynamoUsage.tenantUsageTable()).thenReturn("tpf_tenant_usage");
        when(budgets.dynamoStepLedgerEnabled()).thenReturn(stepLedgerEnabled);
        when(budgets.usageTtlDays()).thenReturn(90);
        when(config.dynamo()).thenReturn(dynamo);
        return new DynamoTenantUsageStore(ddb, config, budgets, dynamoUsage);
    }
}
