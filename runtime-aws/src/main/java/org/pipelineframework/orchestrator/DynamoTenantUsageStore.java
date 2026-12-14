package org.pipelineframework.orchestrator;

import java.net.URI;
import java.time.Duration;
import java.time.Instant;
import java.time.YearMonth;
import java.time.ZoneOffset;
import java.time.format.DateTimeParseException;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.function.Supplier;
import jakarta.annotation.PreDestroy;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;

import io.smallrye.mutiny.Uni;
import io.smallrye.mutiny.infrastructure.Infrastructure;
import software.amazon.awssdk.http.urlconnection.UrlConnectionHttpClient;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.dynamodb.DynamoDbClient;
import software.amazon.awssdk.services.dynamodb.model.AttributeValue;
import software.amazon.awssdk.services.dynamodb.model.CancellationReason;
import software.amazon.awssdk.services.dynamodb.model.ConditionalCheckFailedException;
import software.amazon.awssdk.services.dynamodb.model.GetItemRequest;
import software.amazon.awssdk.services.dynamodb.model.Put;
import software.amazon.awssdk.services.dynamodb.model.ReturnValue;
import software.amazon.awssdk.services.dynamodb.model.TransactWriteItem;
import software.amazon.awssdk.services.dynamodb.model.TransactWriteItemsRequest;
import software.amazon.awssdk.services.dynamodb.model.TransactionCanceledException;
import software.amazon.awssdk.services.dynamodb.model.Update;
import software.amazon.awssdk.services.dynamodb.model.UpdateItemRequest;

/**
 * DynamoDB implementation of {@link TenantUsageStore}.
 *
 * <p>Operates in two explicitly configured durability modes:
 * <ul>
 *   <li><b>Lean rollup-only default (1 WCU/step):</b> single atomic {@code UpdateItem} against
 *       {@code (pk = TENANT#&lt;tenant&gt;#WIN#&lt;window&gt;, sk = SUMMARY)}, keeping DynamoDB write cost minimal
 *       while {@link StepUsageSink} publishes the immutable {@link StepUsageRecord}.</li>
 *   <li><b>Opt-in strict step-ledger mode (4 WCU/step, {@code dynamo-step-ledger-enabled=true}):</b>
 *       atomic {@code TransactWriteItems} pairing an immutable conditional {@code Put} on
 *       {@code sk = STEP#&lt;idempotencyKey&gt;} ({@code attribute_not_exists(pk)}) with the derived
 *       {@code SUMMARY} update for exact-once DynamoDB deduplication and optional Streams ingestion.</li>
 * </ul>
 */
@ApplicationScoped
public class DynamoTenantUsageStore implements TenantUsageStore {

    static final String PK = "pk";
    static final String SK = "sk";
    static final String SUMMARY_SK = "SUMMARY";
    static final String STEP_SK_PREFIX = "STEP#";

    static final String WORKER_WALL_MS = "worker_wall_ms";
    static final String WORKER_MB_MS = "worker_mb_ms";
    static final String TRANSITIONS = "transitions";
    static final String FINISHED_ITEMS = "finished_items";
    static final String CONSECUTIVE_FAILURES = "consecutive_failures";
    static final String AUTO_PAUSED_UNTIL_EPOCH_MS = "auto_paused_until_epoch_ms";
    static final String UPDATED_AT_EPOCH_MS = "updated_at_epoch_ms";
    static final String TTL_EPOCH_S = "ttl_epoch_s";

    private static final Duration DEFAULT_AUTO_PAUSE_DURATION = Duration.ofMinutes(15);

    @Inject
    PipelineOrchestratorConfig orchestratorConfig;

    @Inject
    PipelineOrchestratorBudgetsConfig budgetsConfig;

    @Inject
    PipelineOrchestratorDynamoUsageConfig dynamoUsageConfig;

    private volatile DynamoDbClient client;

    public DynamoTenantUsageStore() {
    }

    DynamoTenantUsageStore(
        DynamoDbClient client,
        PipelineOrchestratorConfig orchestratorConfig,
        PipelineOrchestratorBudgetsConfig budgetsConfig,
        PipelineOrchestratorDynamoUsageConfig dynamoUsageConfig
    ) {
        this.client = client;
        this.orchestratorConfig = orchestratorConfig;
        this.budgetsConfig = budgetsConfig;
        this.dynamoUsageConfig = dynamoUsageConfig;
    }

    @Override
    public String providerName() {
        return "dynamo";
    }

    @Override
    public int priority() {
        return 100;
    }

    @Override
    public Optional<String> startupValidationError() {
        if (orchestratorConfig == null || orchestratorConfig.dynamo() == null) {
            return Optional.of("pipeline.orchestrator.dynamo configuration is required for DynamoTenantUsageStore.");
        }
        String table = tableName();
        if (table == null || table.isBlank()) {
            return Optional.of("pipeline.orchestrator.dynamo.tenant-usage-table must not be blank.");
        }
        return Optional.empty();
    }

    @Override
    public Uni<TenantUsageSnapshot> getWindowUsage(String tenantId, String usageWindowKey) {
        Objects.requireNonNull(tenantId, "tenantId must not be null");
        Objects.requireNonNull(usageWindowKey, "usageWindowKey must not be null");
        return blocking(() -> getWindowUsageBlocking(tenantId, usageWindowKey));
    }

    @Override
    public Uni<TenantUsageRecordResult> recordStepUsage(StepUsageRecord record, TenantBudgetPolicy policy) {
        Objects.requireNonNull(record, "record must not be null");
        Objects.requireNonNull(policy, "policy must not be null");
        return blocking(() -> stepLedgerEnabled()
            ? recordWithLedgerBlocking(record, policy)
            : recordRollupOnlyBlocking(record, policy));
    }

    @Override
    public Uni<Void> clearAutoPause(String tenantId, String usageWindowKey, long nowEpochMs) {
        Objects.requireNonNull(tenantId, "tenantId must not be null");
        Objects.requireNonNull(usageWindowKey, "usageWindowKey must not be null");
        return blocking(() -> {
            clearAutoPauseBlocking(tenantId, usageWindowKey, nowEpochMs);
            return Boolean.TRUE;
        }).replaceWithVoid();
    }

    private TenantUsageSnapshot getWindowUsageBlocking(String tenantId, String usageWindowKey) {
        Map<String, AttributeValue> item = dynamoClient().getItem(GetItemRequest.builder()
            .tableName(tableName())
            .key(summaryKey(tenantId, usageWindowKey))
            .consistentRead(true)
            .build()).item();
        if (item == null || item.isEmpty()) {
            return TenantUsageSnapshot.empty(tenantId, usageWindowKey);
        }
        return fromSummaryItem(tenantId, usageWindowKey, item);
    }

    private TenantUsageRecordResult recordRollupOnlyBlocking(StepUsageRecord record, TenantBudgetPolicy policy) {
        SummaryUpdateSpec spec = buildSummaryUpdate(record);
        Map<String, AttributeValue> updated = dynamoClient().updateItem(UpdateItemRequest.builder()
            .tableName(tableName())
            .key(summaryKey(record.tenantId(), record.usageWindowKey()))
            .updateExpression(spec.expression())
            .expressionAttributeValues(spec.values())
            .returnValues(ReturnValue.ALL_NEW)
            .build()).attributes();
        TenantUsageSnapshot snapshot = fromSummaryItem(record.tenantId(), record.usageWindowKey(), updated);
        return maybeActivateAutoPause(record, policy, snapshot, true);
    }

    private TenantUsageRecordResult recordWithLedgerBlocking(StepUsageRecord record, TenantBudgetPolicy policy) {
        SummaryUpdateSpec spec = buildSummaryUpdate(record);
        Put putStep = Put.builder()
            .tableName(tableName())
            .item(toStepLedgerItem(record))
            .conditionExpression("attribute_not_exists(pk)")
            .build();
        Update updateSummary = Update.builder()
            .tableName(tableName())
            .key(summaryKey(record.tenantId(), record.usageWindowKey()))
            .updateExpression(spec.expression())
            .expressionAttributeValues(spec.values())
            .build();
        try {
            dynamoClient().transactWriteItems(TransactWriteItemsRequest.builder()
                .transactItems(
                    TransactWriteItem.builder().put(putStep).build(),
                    TransactWriteItem.builder().update(updateSummary).build())
                .build());
        } catch (TransactionCanceledException canceled) {
            if (isDuplicateStepLedgerCancellation(canceled)) {
                TenantUsageSnapshot existing = getWindowUsageBlocking(record.tenantId(), record.usageWindowKey());
                return maybeActivateAutoPause(record, policy, existing, false);
            }
            throw canceled;
        }
        TenantUsageSnapshot snapshot = getWindowUsageBlocking(record.tenantId(), record.usageWindowKey());
        return maybeActivateAutoPause(record, policy, snapshot, true);
    }

    private TenantUsageRecordResult maybeActivateAutoPause(
        StepUsageRecord record,
        TenantBudgetPolicy policy,
        TenantUsageSnapshot snapshot,
        boolean applied
    ) {
        if (!record.status().countsAsConsecutiveFailure()
            || policy.maxConsecutiveFailures().isEmpty()
            || snapshot.consecutiveFailures() < policy.maxConsecutiveFailures().getAsInt()) {
            return new TenantUsageRecordResult(applied, snapshot, false);
        }
        int threshold = policy.maxConsecutiveFailures().getAsInt();
        Duration pauseDuration = policy.consecutiveFailurePauseDuration().orElse(DEFAULT_AUTO_PAUSE_DURATION);
        long pauseUntil = record.timestampEpochMs() + pauseDuration.toMillis();
        if (snapshot.autoPausedUntilEpochMs().isPresent()
            && snapshot.autoPausedUntilEpochMs().getAsLong() >= pauseUntil) {
            return new TenantUsageRecordResult(applied, snapshot, false);
        }
        try {
            Map<String, AttributeValue> attrs = dynamoClient().updateItem(UpdateItemRequest.builder()
                .tableName(tableName())
                .key(summaryKey(record.tenantId(), record.usageWindowKey()))
                .conditionExpression(CONSECUTIVE_FAILURES + " >= :threshold AND ("
                    + "attribute_not_exists(" + AUTO_PAUSED_UNTIL_EPOCH_MS + ") OR "
                    + AUTO_PAUSED_UNTIL_EPOCH_MS + " < :pauseUntil)")
                .updateExpression("SET " + AUTO_PAUSED_UNTIL_EPOCH_MS + " = :pauseUntil, "
                    + UPDATED_AT_EPOCH_MS + " = :now")
                .expressionAttributeValues(Map.of(
                    ":threshold", avN(threshold),
                    ":pauseUntil", avN(pauseUntil),
                    ":now", avN(record.timestampEpochMs())))
                .returnValues(ReturnValue.ALL_NEW)
                .build()).attributes();
            return new TenantUsageRecordResult(
                applied,
                fromSummaryItem(record.tenantId(), record.usageWindowKey(), attrs),
                true);
        } catch (ConditionalCheckFailedException ignored) {
            return new TenantUsageRecordResult(
                applied,
                getWindowUsageBlocking(record.tenantId(), record.usageWindowKey()),
                false);
        }
    }

    private void clearAutoPauseBlocking(String tenantId, String usageWindowKey, long nowEpochMs) {
        dynamoClient().updateItem(UpdateItemRequest.builder()
            .tableName(tableName())
            .key(summaryKey(tenantId, usageWindowKey))
            .updateExpression("SET " + CONSECUTIVE_FAILURES + " = :zero, "
                + UPDATED_AT_EPOCH_MS + " = :now REMOVE " + AUTO_PAUSED_UNTIL_EPOCH_MS)
            .expressionAttributeValues(Map.of(
                ":zero", avN(0L),
                ":now", avN(nowEpochMs)))
            .build());
    }

    private SummaryUpdateSpec buildSummaryUpdate(StepUsageRecord record) {
        long ttlEpochS = ttlEpochS(record.timestampEpochMs(), record.usageWindowKey());
        Map<String, AttributeValue> values = new HashMap<>();
        values.put(":wall", avN(record.workerWallMs()));
        values.put(":mbMs", avN(record.workerMbMs()));
        values.put(":tr", avN(record.transitions()));
        values.put(":items", avN(record.finishedItemDelta()));
        values.put(":now", avN(record.timestampEpochMs()));
        values.put(":ttl", avN(ttlEpochS));

        String addClause = "ADD " + WORKER_WALL_MS + " :wall, "
            + WORKER_MB_MS + " :mbMs, "
            + TRANSITIONS + " :tr, "
            + FINISHED_ITEMS + " :items";
        String setClause = " SET " + UPDATED_AT_EPOCH_MS + " = :now, " + TTL_EPOCH_S + " = :ttl";

        if (record.status().resetsConsecutiveFailureStreak()) {
            values.put(":zero", avN(0L));
            setClause = setClause + ", " + CONSECUTIVE_FAILURES + " = :zero";
        } else if (record.status().countsAsConsecutiveFailure()) {
            values.put(":one", avN(1L));
            addClause = addClause + ", " + CONSECUTIVE_FAILURES + " :one";
        }
        return new SummaryUpdateSpec(addClause + setClause, values);
    }

    private Map<String, AttributeValue> toStepLedgerItem(StepUsageRecord record) {
        Map<String, AttributeValue> item = new HashMap<>();
        item.put(PK, avS(partitionKey(record.tenantId(), record.usageWindowKey())));
        item.put(SK, avS(STEP_SK_PREFIX + record.idempotencyKey()));
        item.put("idempotency_key", avS(record.idempotencyKey()));
        item.put("tenant_id", avS(record.tenantId()));
        record.scopeId().ifPresent(scope -> item.put("scope_id", avS(scope)));
        item.put("pipeline_id", avS(record.pipelineId()));
        item.put("contract_version", avS(record.contractVersion()));
        item.put("release_version", avS(record.releaseVersion()));
        item.put("execution_id", avS(record.executionId()));
        item.put("step_index", avN(record.stepIndex()));
        record.stepId().ifPresent(step -> item.put("step_id", avS(step)));
        item.put("attempt", avN(record.attempt()));
        item.put("transition_key", avS(record.transitionKey()));
        item.put(TRANSITIONS, avN(record.transitions()));
        item.put(WORKER_WALL_MS, avN(record.workerWallMs()));
        if (record.workerMemoryMb().isPresent()) {
            item.put("worker_memory_mb", avN(record.workerMemoryMb().getAsInt()));
        }
        item.put(WORKER_MB_MS, avN(record.workerMbMs()));
        item.put("request_payload_bytes", avN(record.requestPayloadBytes()));
        item.put("response_payload_bytes", avN(record.responsePayloadBytes()));
        item.put("status", avS(record.status().name()));
        item.put(FINISHED_ITEMS, avN(record.finishedItemDelta()));
        item.put("usage_window_key", avS(record.usageWindowKey()));
        item.put("timestamp_epoch_ms", avN(record.timestampEpochMs()));
        item.put(TTL_EPOCH_S, avN(ttlEpochS(record.timestampEpochMs(), record.usageWindowKey())));
        return item;
    }

    private static boolean isDuplicateStepLedgerCancellation(TransactionCanceledException canceled) {
        List<CancellationReason> reasons = canceled.cancellationReasons();
        return reasons != null && !reasons.isEmpty()
            && "ConditionalCheckFailed".equals(reasons.get(0).code());
    }

    private static TenantUsageSnapshot fromSummaryItem(
        String tenantId,
        String usageWindowKey,
        Map<String, AttributeValue> item
    ) {
        long wallMs = readLong(item, WORKER_WALL_MS, 0L);
        long mbMs = readLong(item, WORKER_MB_MS, 0L);
        long transitions = readLong(item, TRANSITIONS, 0L);
        long finishedItems = readLong(item, FINISHED_ITEMS, 0L);
        int consecutiveFailures = (int) Math.min(Integer.MAX_VALUE, readLong(item, CONSECUTIVE_FAILURES, 0L));
        OptionalLong pausedUntil = item.containsKey(AUTO_PAUSED_UNTIL_EPOCH_MS)
            && item.get(AUTO_PAUSED_UNTIL_EPOCH_MS).n() != null
            ? OptionalLong.of(Long.parseLong(item.get(AUTO_PAUSED_UNTIL_EPOCH_MS).n()))
            : OptionalLong.empty();
        long updatedAt = readLong(item, UPDATED_AT_EPOCH_MS, 0L);
        return new TenantUsageSnapshot(
            tenantId,
            usageWindowKey,
            wallMs,
            mbMs,
            transitions,
            finishedItems,
            consecutiveFailures,
            pausedUntil,
            updatedAt);
    }

    private static long readLong(Map<String, AttributeValue> item, String name, long defaultValue) {
        AttributeValue attr = item == null ? null : item.get(name);
        if (attr == null || attr.n() == null || attr.n().isBlank()) {
            return defaultValue;
        }
        return Long.parseLong(attr.n());
    }

    static String partitionKey(String tenantId, String usageWindowKey) {
        return "TENANT#" + tenantId + "#WIN#" + usageWindowKey;
    }

    static Map<String, AttributeValue> summaryKey(String tenantId, String usageWindowKey) {
        return Map.of(
            PK, avS(partitionKey(tenantId, usageWindowKey)),
            SK, avS(SUMMARY_SK));
    }

    private long ttlEpochS(long nowEpochMs, String usageWindowKey) {
        int ttlDays = budgetsConfig != null
            ? Math.max(1, budgetsConfig.usageTtlDays())
            : 90;
        long configuredExpiry = Instant.ofEpochMilli(nowEpochMs).plus(Duration.ofDays(ttlDays)).getEpochSecond();
        long minWindowExpiry = minimumWindowExpiryEpochS(usageWindowKey);
        return Math.max(configuredExpiry, minWindowExpiry);
    }

    private static long minimumWindowExpiryEpochS(String usageWindowKey) {
        if (usageWindowKey == null || usageWindowKey.isBlank()) {
            return 0L;
        }
        try {
            YearMonth ym = YearMonth.parse(usageWindowKey);
            return ym.plusMonths(1).atDay(1).atStartOfDay(ZoneOffset.UTC).plusDays(1).toEpochSecond();
        } catch (DateTimeParseException ignored) {
            return 0L;
        }
    }

    private boolean stepLedgerEnabled() {
        return budgetsConfig != null && budgetsConfig.dynamoStepLedgerEnabled();
    }

    private String tableName() {
        return dynamoUsageConfig == null ? "" : dynamoUsageConfig.tenantUsageTable();
    }

    private DynamoDbClient dynamoClient() {
        DynamoDbClient current = client;
        if (current != null) {
            return current;
        }
        synchronized (this) {
            if (client == null) {
                var builder = DynamoDbClient.builder()
                    .httpClientBuilder(UrlConnectionHttpClient.builder());
                if (orchestratorConfig != null && orchestratorConfig.dynamo() != null) {
                    orchestratorConfig.dynamo().region()
                        .filter(r -> !r.isBlank())
                        .ifPresent(r -> builder.region(Region.of(r)));
                    orchestratorConfig.dynamo().endpointOverride()
                        .filter(e -> !e.isBlank())
                        .ifPresent(e -> builder.endpointOverride(URI.create(e)));
                }
                client = builder.build();
            }
            return client;
        }
    }

    private static <T> Uni<T> blocking(Supplier<T> action) {
        return Uni.createFrom().item(action).runSubscriptionOn(Infrastructure.getDefaultWorkerPool());
    }

    private static AttributeValue avS(String value) {
        return AttributeValue.builder().s(value).build();
    }

    private static AttributeValue avN(long value) {
        return AttributeValue.builder().n(Long.toString(value)).build();
    }

    @PreDestroy
    void close() {
        DynamoDbClient current = client;
        if (current != null) {
            current.close();
        }
    }

    private record SummaryUpdateSpec(String expression, Map<String, AttributeValue> values) {
    }
}
