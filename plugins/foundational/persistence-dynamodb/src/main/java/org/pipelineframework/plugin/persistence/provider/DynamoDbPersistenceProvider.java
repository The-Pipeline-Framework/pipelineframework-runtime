/*
 * Copyright (c) 2023-2026 Mariano Barcia
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.pipelineframework.plugin.persistence.provider;

import java.time.Duration;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.inject.CreationException;
import jakarta.enterprise.inject.Instance;
import jakarta.inject.Inject;

import io.quarkus.arc.ClientProxy;
import io.quarkus.arc.InactiveBeanException;
import io.quarkus.arc.Unremovable;
import io.smallrye.mutiny.Multi;
import io.smallrye.mutiny.Uni;
import org.pipelineframework.annotation.ParallelismHint;
import org.pipelineframework.parallelism.OrderingRequirement;
import org.pipelineframework.parallelism.ThreadSafety;
import org.pipelineframework.persistence.PersistenceFailureKind;
import org.pipelineframework.persistence.PersistenceProvider;
import org.pipelineframework.persistence.document.DocumentCollectionSpec;
import org.pipelineframework.persistence.document.DocumentFieldSpec;
import org.pipelineframework.persistence.document.SnapshotDocumentAdapter;
import org.pipelineframework.plugin.persistence.PartialBatchPersistenceException;
import software.amazon.awssdk.core.exception.SdkClientException;
import software.amazon.awssdk.services.dynamodb.DynamoDbAsyncClient;
import software.amazon.awssdk.services.dynamodb.model.AttributeValue;
import software.amazon.awssdk.services.dynamodb.model.BatchWriteItemRequest;
import software.amazon.awssdk.services.dynamodb.model.ProvisionedThroughputExceededException;
import software.amazon.awssdk.services.dynamodb.model.PutItemRequest;
import software.amazon.awssdk.services.dynamodb.model.PutRequest;
import software.amazon.awssdk.services.dynamodb.model.WriteRequest;

/**
 * Zero-ORM non-blocking AWS DynamoDB {@link PersistenceProvider} backed by AWS SDK v2
 * {@link DynamoDbAsyncClient} and compile-time-generated {@link SnapshotDocumentAdapter} beans
 * (ADR-0105).
 *
 * <p>Defaults to single-table placement with self-describing keys ({@code <entityType>#<id>}) and
 * resolves target tables through {@link DynamoDbTableResolver} so entities can be promoted to
 * dedicated tables via configuration with zero code changes.</p>
 */
@ApplicationScoped
@Unremovable
@ParallelismHint(ordering = OrderingRequirement.RELAXED, threadSafety = ThreadSafety.SAFE)
public class DynamoDbPersistenceProvider implements PersistenceProvider<Object> {

    private static final int BATCH_WRITE_LIMIT = 25;
    private static final long BASE_BACKOFF_MILLIS = 50L;
    private static final long MAX_BACKOFF_MILLIS = 2_000L;

    @Inject
    Instance<DynamoDbAsyncClient> dynamoClientInstance;

    @Inject
    SnapshotDocumentAdapterRegistry adapterRegistry;

    @Inject
    DynamoDbPersistenceConfig dynamoConfig;

    public DynamoDbPersistenceProvider() {
    }

    public DynamoDbPersistenceProvider(
        Instance<DynamoDbAsyncClient> dynamoClientInstance,
        SnapshotDocumentAdapterRegistry adapterRegistry,
        DynamoDbPersistenceConfig dynamoConfig
    ) {
        this.dynamoClientInstance = dynamoClientInstance;
        this.adapterRegistry = adapterRegistry;
        this.dynamoConfig = dynamoConfig;
    }

    @Override
    public Class<Object> type() {
        return Object.class;
    }

    @Override
    public boolean supports(Object entity) {
        return entity != null
            && isClientAvailable()
            && adapterRegistry != null
            && adapterRegistry.findFor(entity).isPresent();
    }

    @Override
    public boolean supportsBatch() {
        return true;
    }

    @Override
    public boolean supportsNativeIgnore() {
        return true;
    }

    @Override
    public boolean supportsNativeUpsert() {
        return true;
    }

    @Override
    public ThreadSafety threadSafety() {
        return ThreadSafety.SAFE;
    }

    @Override
    public boolean isBlocking() {
        return false;
    }

    @Override
    public PersistenceFailureKind classifyFailure(Throwable failure) {
        return DynamoDbFailureClassifier.classify(failure);
    }

    @Override
    public Uni<Object> persist(Object entity) {
        if (entity == null) {
            return Uni.createFrom().failure(new IllegalArgumentException("Cannot persist a null entity"));
        }
        return Uni.createFrom().deferred(() -> {
            DynamoDbAsyncClient client = requireClient();
            EncodedItem encoded = encodeEntity(entity);
            return executeConditionalPut(client, encoded).replaceWith(entity);
        });
    }

    @Override
    public Uni<Object> persistIgnore(Object entity) {
        if (entity == null) {
            return Uni.createFrom().failure(new IllegalArgumentException("Cannot persist a null entity"));
        }
        return Uni.createFrom().deferred(() -> {
            DynamoDbAsyncClient client = requireClient();
            EncodedItem encoded = encodeEntity(entity);
            return executeConditionalPut(client, encoded)
                .onFailure(DynamoDbFailureClassifier::isConditionalCheckFailed)
                .recoverWithNull()
                .replaceWith(entity);
        });
    }

    @Override
    public Uni<Object> persistOrUpdate(Object entity) {
        if (entity == null) {
            return Uni.createFrom().failure(new IllegalArgumentException("Cannot persist or update a null entity"));
        }
        return Uni.createFrom().deferred(() -> {
            DynamoDbAsyncClient client = requireClient();
            EncodedItem encoded = encodeEntity(entity);
            PutItemRequest request = PutItemRequest.builder()
                .tableName(encoded.tableName())
                .item(encoded.item())
                .build();
            return Uni.createFrom().completionStage(() -> client.putItem(request)).replaceWith(entity);
        });
    }

    @Override
    public Uni<List<Object>> persistBatch(List<Object> entities) {
        return validateBatch(entities).onItem().transformToUni(batch -> {
            if (batch.isEmpty()) {
                return Uni.createFrom().item(List.of());
            }
            if (batch.size() == 1) {
                return persist(batch.getFirst()).onItem().transform(List::of);
            }
            DynamoDbAsyncClient client = requireClient();
            List<EncodedItem> encoded = encodeAll(batch);
            List<Object> committed = new ArrayList<>(batch.size());
            return persistBatchSequentially(client, batch, encoded, 0, committed);
        });
    }

    private record TableKey(String tableName, String pk, String sk) {
        static TableKey of(EncodedItem item) {
            return new TableKey(item.tableName(), item.key().pk(), item.key().sk());
        }
    }

    private record IgnoreOutcome(TableKey key, Throwable failure) {
    }

    @Override
    public Uni<List<Object>> persistBatchIgnore(List<Object> entities) {
        return validateBatch(entities).onItem().transformToUni(batch -> {
            if (batch.isEmpty()) {
                return Uni.createFrom().item(List.of());
            }
            if (batch.size() == 1) {
                return persistIgnore(batch.getFirst()).onItem().transform(List::of);
            }
            DynamoDbAsyncClient client = requireClient();
            List<EncodedItem> encodedAll = encodeAll(batch);
            List<EncodedItem> uniqueFirst = deduplicateFirstWriteWins(encodedAll);
            int concurrency = Math.max(1, maxConcurrency());
            return Multi.createFrom().iterable(uniqueFirst)
                .onItem().transformToUni(item -> {
                    TableKey key = TableKey.of(item);
                    return executeConditionalPut(client, item)
                        .onFailure(DynamoDbFailureClassifier::isConditionalCheckFailed)
                        .recoverWithNull()
                        .onItemOrFailure().transform((ignored, failure) -> new IgnoreOutcome(key, failure));
                })
                .merge(concurrency)
                .collect().asList()
                .onItem().transformToUni(outcomes -> {
                    Set<TableKey> succeeded = ConcurrentHashMap.newKeySet();
                    Map<TableKey, Throwable> failures = new LinkedHashMap<>();
                    for (IgnoreOutcome outcome : outcomes) {
                        if (outcome.failure() == null) {
                            succeeded.add(outcome.key());
                        } else {
                            failures.putIfAbsent(outcome.key(), outcome.failure());
                        }
                    }
                    if (failures.isEmpty()) {
                        return Uni.createFrom().item(batch);
                    }
                    int confirmedPrefixEnd = 0;
                    while (confirmedPrefixEnd < batch.size()
                        && succeeded.contains(TableKey.of(encodedAll.get(confirmedPrefixEnd)))) {
                        confirmedPrefixEnd++;
                    }
                    TableKey failedKey = TableKey.of(encodedAll.get(confirmedPrefixEnd));
                    Throwable cause = failures.getOrDefault(failedKey, failures.values().iterator().next());
                    if (confirmedPrefixEnd > 0) {
                        return Uni.createFrom().failure(new PartialBatchPersistenceException(
                            List.copyOf(batch.subList(0, confirmedPrefixEnd)),
                            confirmedPrefixEnd,
                            cause));
                    }
                    return Uni.createFrom().failure(cause);
                });
        });
    }

    @Override
    public Uni<List<Object>> persistOrUpdateBatch(List<Object> entities) {
        return validateBatch(entities).onItem().transformToUni(batch -> {
            if (batch.isEmpty()) {
                return Uni.createFrom().item(List.of());
            }
            if (batch.size() == 1) {
                return persistOrUpdate(batch.getFirst()).onItem().transform(List::of);
            }
            DynamoDbAsyncClient client = requireClient();
            List<EncodedItem> encoded = encodeAll(batch);
            return executeBatchWriteChunks(client, batch, encoded, 0);
        });
    }

    private Uni<List<Object>> persistBatchSequentially(
        DynamoDbAsyncClient client,
        List<Object> batch,
        List<EncodedItem> encoded,
        int index,
        List<Object> committed
    ) {
        if (index >= batch.size()) {
            return Uni.createFrom().item(List.copyOf(committed));
        }
        return executeConditionalPut(client, encoded.get(index))
            .onItemOrFailure().transformToUni((ignored, failure) -> {
                if (failure != null) {
                    if (committed.isEmpty()) {
                        return Uni.createFrom().failure(failure);
                    }
                    return Uni.createFrom().failure(
                        new PartialBatchPersistenceException(List.copyOf(committed), index, failure));
                }
                committed.add(batch.get(index));
                return persistBatchSequentially(client, batch, encoded, index + 1, committed);
            });
    }

    private Uni<List<Object>> executeBatchWriteChunks(
        DynamoDbAsyncClient client,
        List<Object> batch,
        List<EncodedItem> encoded,
        int chunkStart
    ) {
        if (chunkStart >= encoded.size()) {
            return Uni.createFrom().item(batch);
        }
        int chunkEnd = Math.min(encoded.size(), chunkStart + BATCH_WRITE_LIMIT);
        List<EncodedItem> chunk = encoded.subList(chunkStart, chunkEnd);
        Map<String, List<WriteRequest>> requestItems = buildDeduplicatedChunk(chunk);
        Set<TableKey> unacknowledgedKeys = new HashSet<>();
        for (EncodedItem item : chunk) {
            unacknowledgedKeys.add(TableKey.of(item));
        }
        int maxAttempts = Math.max(1, batchRetryMaxAttempts());
        AtomicInteger attempt = new AtomicInteger(0);

        return executeBatchWriteWithRetries(client, requestItems, unacknowledgedKeys, attempt, maxAttempts)
            .onItemOrFailure().transformToUni((ignored, failure) -> {
                if (failure != null) {
                    int confirmedPrefixEnd = chunkStart;
                    while (confirmedPrefixEnd < chunkEnd
                        && !unacknowledgedKeys.contains(TableKey.of(encoded.get(confirmedPrefixEnd)))) {
                        confirmedPrefixEnd++;
                    }
                    if (confirmedPrefixEnd > 0) {
                        return Uni.createFrom().failure(new PartialBatchPersistenceException(
                            List.copyOf(batch.subList(0, confirmedPrefixEnd)),
                            confirmedPrefixEnd,
                            failure));
                    }
                    return Uni.createFrom().failure(failure);
                }
                return executeBatchWriteChunks(client, batch, encoded, chunkEnd);
            });
    }

    private Uni<Void> executeBatchWriteWithRetries(
        DynamoDbAsyncClient client,
        Map<String, List<WriteRequest>> pending,
        Set<TableKey> unacknowledgedKeys,
        AtomicInteger attemptCounter,
        int maxAttempts
    ) {
        if (pending.isEmpty()) {
            unacknowledgedKeys.clear();
            return Uni.createFrom().voidItem();
        }
        BatchWriteItemRequest request = BatchWriteItemRequest.builder()
            .requestItems(pending)
            .build();
        return Uni.createFrom().completionStage(() -> client.batchWriteItem(request))
            .onItem().transformToUni(response -> {
                Map<String, List<WriteRequest>> unprocessed = response.hasUnprocessedItems()
                    ? response.unprocessedItems()
                    : Map.of();
                Map<String, List<WriteRequest>> nonEmptyUnprocessed = new LinkedHashMap<>();
                Set<TableKey> stillUnprocessedKeys = new HashSet<>();
                String pkAttr = pkAttribute();
                String skAttr = skAttribute();
                for (Map.Entry<String, List<WriteRequest>> entry : unprocessed.entrySet()) {
                    if (entry.getValue() != null && !entry.getValue().isEmpty()) {
                        nonEmptyUnprocessed.put(entry.getKey(), entry.getValue());
                        for (WriteRequest wr : entry.getValue()) {
                            if (wr != null && wr.putRequest() != null && wr.putRequest().item() != null) {
                                Map<String, AttributeValue> itemMap = wr.putRequest().item();
                                AttributeValue pkVal = itemMap.get(pkAttr);
                                AttributeValue skVal = itemMap.get(skAttr);
                                if (pkVal != null && pkVal.s() != null && skVal != null && skVal.s() != null) {
                                    stillUnprocessedKeys.add(new TableKey(entry.getKey(), pkVal.s(), skVal.s()));
                                }
                            }
                        }
                    }
                }
                unacknowledgedKeys.retainAll(stillUnprocessedKeys);
                if (nonEmptyUnprocessed.isEmpty()) {
                    return Uni.createFrom().voidItem();
                }
                int attempt = attemptCounter.incrementAndGet();
                if (attempt >= maxAttempts) {
                    int remaining = nonEmptyUnprocessed.values().stream().mapToInt(List::size).sum();
                    return Uni.createFrom().failure(ProvisionedThroughputExceededException.builder()
                        .message("DynamoDB BatchWriteItem still had " + remaining
                            + " unprocessed item(s) after " + maxAttempts + " attempt(s)")
                        .build());
                }
                long delayMs = Math.min(MAX_BACKOFF_MILLIS, BASE_BACKOFF_MILLIS << Math.min(attempt - 1, 6));
                return Uni.createFrom().voidItem()
                    .onItem().delayIt().by(Duration.ofMillis(delayMs))
                    .onItem().transformToUni(v -> executeBatchWriteWithRetries(
                        client, nonEmptyUnprocessed, unacknowledgedKeys, attemptCounter, maxAttempts));
            });
    }

    private List<EncodedItem> deduplicateFirstWriteWins(List<EncodedItem> items) {
        // Keep first-write-wins for duplicate (table, pk, sk) within the same ignore batch so
        // concurrent conditional PutItems cannot race a later duplicate ahead of an earlier item.
        Map<TableKey, EncodedItem> firstByKey = new LinkedHashMap<>(items.size());
        for (EncodedItem item : items) {
            firstByKey.putIfAbsent(TableKey.of(item), item);
        }
        return List.copyOf(firstByKey.values());
    }

    private Map<String, List<WriteRequest>> buildDeduplicatedChunk(List<EncodedItem> chunk) {
        // DynamoDB rejects BatchWriteItem if two items in one request share (table, pk, sk).
        // Keep last-write-wins within each chunk while preserving deterministic table grouping.
        Map<TableKey, EncodedItem> deduped = new LinkedHashMap<>(chunk.size());
        for (EncodedItem item : chunk) {
            deduped.put(TableKey.of(item), item);
        }
        Map<String, List<WriteRequest>> byTable = new LinkedHashMap<>();
        for (EncodedItem item : deduped.values()) {
            byTable.computeIfAbsent(item.tableName(), ignored -> new ArrayList<>())
                .add(WriteRequest.builder()
                    .putRequest(PutRequest.builder().item(item.item()).build())
                    .build());
        }
        return byTable;
    }

    private Uni<Void> executeConditionalPut(DynamoDbAsyncClient client, EncodedItem encoded) {
        String pkAttr = pkAttribute();
        String skAttr = skAttribute();
        PutItemRequest request = PutItemRequest.builder()
            .tableName(encoded.tableName())
            .item(encoded.item())
            .conditionExpression("attribute_not_exists(#pk) AND attribute_not_exists(#sk)")
            .expressionAttributeNames(Map.of("#pk", pkAttr, "#sk", skAttr))
            .build();
        return Uni.createFrom().completionStage(() -> client.putItem(request)).replaceWithVoid();
    }

    private List<EncodedItem> encodeAll(List<Object> batch) {
        List<EncodedItem> encoded = new ArrayList<>(batch.size());
        for (Object entity : batch) {
            encoded.add(encodeEntity(entity));
        }
        return encoded;
    }

    EncodedItem encodeEntity(Object entity) {
        SnapshotDocumentAdapter<Object> adapter = requireAdapter(entity);
        DocumentCollectionSpec spec = adapter.collectionSpec();
        String tableName = DynamoDbTableResolver.requireTable(dynamoConfig, spec.collectionName());
        String pkAttr = pkAttribute();
        String skAttr = skAttribute();
        String entityTypeAttr = entityTypeAttribute();
        String ttlAttr = ttlAttribute();

        validateNoAttributeCollision(spec, pkAttr, skAttr, entityTypeAttr, ttlAttr);

        DynamoAttributeValueSink idSink = new DynamoAttributeValueSink();
        adapter.bindId(entity, idSink);
        Map<String, AttributeValue> idMap = idSink.toAttributeMap();
        DynamoDbKeyCodec.PartitionAndSortKey key = DynamoDbKeyCodec.encodeKey(spec, idMap);

        Optional<String> ttlTarget = spec.ttlField().isPresent() ? Optional.of(ttlAttr) : Optional.empty();
        DynamoAttributeValueSink fieldsSink = new DynamoAttributeValueSink(ttlTarget);
        adapter.bindFields(entity, fieldsSink);

        Map<String, AttributeValue> item = new LinkedHashMap<>();
        item.put(pkAttr, AttributeValue.fromS(key.pk()));
        item.put(skAttr, AttributeValue.fromS(key.sk()));
        item.put(entityTypeAttr, AttributeValue.fromS(spec.collectionName()));

        // Preserve canonical domain ID field when single conventional id/_id was emitted only via bindId.
        if (!spec.compositeId()) {
            String singleIdField = spec.idFields().getFirst();
            if ("id".equals(singleIdField) || SnapshotDocumentAdapter.ID_FIELD_NAME.equals(singleIdField)) {
                AttributeValue idAttr = idMap.get(SnapshotDocumentAdapter.ID_FIELD_NAME);
                if (idAttr != null) {
                    item.put(singleIdField, idAttr);
                }
            }
        }

        for (Map.Entry<String, AttributeValue> entry : fieldsSink.toAttributeMap().entrySet()) {
            if (!SnapshotDocumentAdapter.ID_FIELD_NAME.equals(entry.getKey()) || ttlAttr.equals(entry.getKey())) {
                item.put(entry.getKey(), entry.getValue());
            }
        }
        return new EncodedItem(tableName, key, Map.copyOf(item));
    }

    static void validateNoAttributeCollision(
        DocumentCollectionSpec spec,
        String pkAttr,
        String skAttr,
        String entityTypeAttr,
        String ttlAttr
    ) {
        Set<String> reserved = Set.of(pkAttr, skAttr, entityTypeAttr);
        Optional<String> declaredTtl = spec.ttlField();
        for (DocumentFieldSpec field : spec.fields()) {
            String fieldName = field.fieldName();
            if (reserved.contains(fieldName)) {
                throw new IllegalStateException(
                    "Snapshot collection '" + spec.collectionName() + "' declares field '" + fieldName
                        + "' which collides with DynamoDB key/discriminator attribute '" + fieldName
                        + "'. Rename the field via @SnapshotField or change persistence.dynamodb.*-attribute.");
            }
            if (declaredTtl.isPresent()
                && !declaredTtl.get().equals(ttlAttr)
                && ttlAttr.equals(fieldName)) {
                throw new IllegalStateException(
                    "Snapshot collection '" + spec.collectionName() + "' declares field '" + fieldName
                        + "' which collides with configured DynamoDB TTL attribute '" + ttlAttr
                        + "' while @SnapshotTtl is on '" + declaredTtl.get()
                        + "'. Change persistence.dynamodb.ttl-attribute or rename the field.");
            }
        }
    }

    private static Uni<List<Object>> validateBatch(List<Object> entities) {
        if (entities == null) {
            return Uni.createFrom().failure(new IllegalArgumentException("Cannot persist a null entity batch"));
        }
        if (entities.isEmpty()) {
            return Uni.createFrom().item(List.of());
        }
        try {
            return Uni.createFrom().item(List.copyOf(entities));
        } catch (NullPointerException e) {
            return Uni.createFrom().failure(
                new IllegalArgumentException("Cannot persist a batch containing null entities", e));
        }
    }

    record EncodedItem(
        String tableName,
        DynamoDbKeyCodec.PartitionAndSortKey key,
        Map<String, AttributeValue> item
    ) {
    }

    boolean isClientAvailable() {
        if (dynamoClientInstance == null || !dynamoClientInstance.isResolvable()) {
            return false;
        }
        try {
            DynamoDbAsyncClient client = dynamoClientInstance.get();
            if (client == null) {
                return false;
            }
            ClientProxy.unwrap(client);
            return true;
        } catch (InactiveBeanException | IllegalStateException | CreationException | SdkClientException e) {
            return false;
        }
    }

    DynamoDbAsyncClient requireClient() {
        if (!isClientAvailable()) {
            throw new IllegalStateException(
                "No DynamoDbAsyncClient available for DynamoDbPersistenceProvider. "
                    + "Configure quarkus.dynamodb.* credentials/region/endpoint.");
        }
        return dynamoClientInstance.get();
    }

    DynamoDbPersistenceConfig config() {
        return dynamoConfig;
    }

    String pkAttribute() {
        return dynamoConfig != null && dynamoConfig.pkAttribute() != null
            ? dynamoConfig.pkAttribute().trim()
            : "pk";
    }

    String skAttribute() {
        return dynamoConfig != null && dynamoConfig.skAttribute() != null
            ? dynamoConfig.skAttribute().trim()
            : "sk";
    }

    String entityTypeAttribute() {
        return dynamoConfig != null && dynamoConfig.entityTypeAttribute() != null
            ? dynamoConfig.entityTypeAttribute().trim()
            : "_entityType";
    }

    String ttlAttribute() {
        return dynamoConfig != null && dynamoConfig.ttlAttribute() != null
            ? dynamoConfig.ttlAttribute().trim()
            : "ttl";
    }

    private int maxConcurrency() {
        return dynamoConfig != null ? dynamoConfig.maxConcurrency() : 16;
    }

    private int batchRetryMaxAttempts() {
        return dynamoConfig != null ? dynamoConfig.batchRetryMaxAttempts() : 5;
    }

    private SnapshotDocumentAdapter<Object> requireAdapter(Object entity) {
        Objects.requireNonNull(entity, "entity must not be null");
        if (adapterRegistry == null) {
            throw new IllegalStateException("SnapshotDocumentAdapterRegistry is not available");
        }
        return adapterRegistry.requireFor(entity);
    }
}
