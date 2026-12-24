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

import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.inject.Instance;
import jakarta.inject.Inject;

import com.mongodb.MongoBulkWriteException;
import com.mongodb.bulk.BulkWriteError;
import com.mongodb.client.model.BulkWriteOptions;
import com.mongodb.client.model.Filters;
import com.mongodb.client.model.InsertManyOptions;
import com.mongodb.client.model.ReplaceOneModel;
import com.mongodb.client.model.ReplaceOptions;
import com.mongodb.client.model.UpdateOneModel;
import com.mongodb.client.model.UpdateOptions;
import com.mongodb.client.model.WriteModel;
import io.quarkus.arc.ClientProxy;
import io.quarkus.arc.InactiveBeanException;
import io.quarkus.arc.Unremovable;
import io.quarkus.mongodb.reactive.ReactiveMongoClient;
import io.quarkus.mongodb.reactive.ReactiveMongoCollection;
import io.smallrye.mutiny.Uni;
import org.bson.Document;
import org.eclipse.microprofile.config.ConfigProvider;
import org.pipelineframework.annotation.ParallelismHint;
import org.pipelineframework.parallelism.OrderingRequirement;
import org.pipelineframework.parallelism.ThreadSafety;
import org.pipelineframework.persistence.PersistenceFailureKind;
import org.pipelineframework.persistence.PersistenceProvider;
import org.pipelineframework.persistence.document.SnapshotDocumentAdapter;
import org.pipelineframework.plugin.persistence.PartialBatchPersistenceException;

/**
 * Zero-ORM reactive MongoDB {@link PersistenceProvider} backed by Quarkus
 * {@link ReactiveMongoClient} and compile-time-generated {@link SnapshotDocumentAdapter} beans
 * (ADR-0104).
 *
 * <p>Supports demand-driven intra-execution batching ({@code insertMany} / {@code bulkWrite}),
 * native single-round-trip upsert ({@code replaceOne(..., upsert=true)}), and atomic primary-key
 * duplicate ignore ({@code updateOne(eq("_id", id), $setOnInsert, upsert=true)}) without
 * suppressing secondary unique index violations.</p>
 */
@ApplicationScoped
@Unremovable
@ParallelismHint(ordering = OrderingRequirement.RELAXED, threadSafety = ThreadSafety.SAFE)
public class MongoPersistenceProvider implements PersistenceProvider<Object> {

    @Inject
    Instance<ReactiveMongoClient> mongoClientInstance;

    @Inject
    SnapshotDocumentAdapterRegistry adapterRegistry;

    @Inject
    MongoPersistenceConfig mongoConfig;

    public MongoPersistenceProvider() {
    }

    public MongoPersistenceProvider(
        Instance<ReactiveMongoClient> mongoClientInstance,
        SnapshotDocumentAdapterRegistry adapterRegistry,
        MongoPersistenceConfig mongoConfig
    ) {
        this.mongoClientInstance = mongoClientInstance;
        this.adapterRegistry = adapterRegistry;
        this.mongoConfig = mongoConfig;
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
        return MongoFailureClassifier.classify(failure);
    }

    @Override
    public Uni<Object> persist(Object entity) {
        if (entity == null) {
            return Uni.createFrom().failure(new IllegalArgumentException("Cannot persist a null entity"));
        }
        return Uni.createFrom().deferred(() -> {
            SnapshotDocumentAdapter<Object> adapter = requireAdapter(entity);
            ReactiveMongoCollection<Document> collection = resolveCollection(adapter);
            EncodedDocument encoded = encode(adapter, entity);
            return collection.insertOne(encoded.fullDocument()).replaceWith(entity);
        });
    }

    @Override
    public Uni<Object> persistIgnore(Object entity) {
        if (entity == null) {
            return Uni.createFrom().failure(new IllegalArgumentException("Cannot persist a null entity"));
        }
        return Uni.createFrom().deferred(() -> {
            SnapshotDocumentAdapter<Object> adapter = requireAdapter(entity);
            ReactiveMongoCollection<Document> collection = resolveCollection(adapter);
            EncodedDocument encoded = encode(adapter, entity);
            return collection.updateOne(
                Filters.eq(SnapshotDocumentAdapter.ID_FIELD_NAME, encoded.idValue()),
                buildSetOnInsertUpdate(encoded),
                new UpdateOptions().upsert(true)
            ).replaceWith(entity);
        });
    }

    @Override
    public Uni<Object> persistOrUpdate(Object entity) {
        if (entity == null) {
            return Uni.createFrom().failure(new IllegalArgumentException("Cannot persist or update a null entity"));
        }
        return Uni.createFrom().deferred(() -> {
            SnapshotDocumentAdapter<Object> adapter = requireAdapter(entity);
            ReactiveMongoCollection<Document> collection = resolveCollection(adapter);
            EncodedDocument encoded = encode(adapter, entity);
            return collection.replaceOne(
                Filters.eq(SnapshotDocumentAdapter.ID_FIELD_NAME, encoded.idValue()),
                encoded.fullDocument(),
                new ReplaceOptions().upsert(true)
            ).replaceWith(entity);
        });
    }

    @Override
    public Uni<List<Object>> persistBatch(List<Object> entities) {
        return executeBatch(entities, WriteMode.INSERT);
    }

    @Override
    public Uni<List<Object>> persistBatchIgnore(List<Object> entities) {
        return executeBatch(entities, WriteMode.IGNORE);
    }

    @Override
    public Uni<List<Object>> persistOrUpdateBatch(List<Object> entities) {
        return executeBatch(entities, WriteMode.UPSERT);
    }

    private enum WriteMode {
        INSERT,
        IGNORE,
        UPSERT
    }

    private record EncodedDocument(Object idValue, Document fieldsDocument, Document fullDocument) {
    }

    private Uni<List<Object>> executeBatch(List<Object> entities, WriteMode mode) {
        if (entities == null) {
            return Uni.createFrom().failure(new IllegalArgumentException("Cannot persist a null entity batch"));
        }
        if (entities.isEmpty()) {
            return Uni.createFrom().item(List.of());
        }
        List<Object> batch;
        try {
            batch = List.copyOf(entities);
        } catch (NullPointerException e) {
            return Uni.createFrom().failure(
                new IllegalArgumentException("Cannot persist a batch containing null entities", e));
        }
        if (batch.size() == 1) {
            Object single = batch.getFirst();
            Uni<Object> op = switch (mode) {
                case INSERT -> persist(single);
                case IGNORE -> persistIgnore(single);
                case UPSERT -> persistOrUpdate(single);
            };
            return op.onItem().transform(List::of);
        }
        return Uni.createFrom().deferred(() -> {
            SnapshotDocumentAdapter<Object> firstAdapter = requireAdapter(batch.getFirst());
            for (int i = 1; i < batch.size(); i++) {
                SnapshotDocumentAdapter<Object> next = requireAdapter(batch.get(i));
                if (next != firstAdapter) {
                    return Uni.createFrom().failure(new IllegalArgumentException(
                        "Homogeneous MongoDB batch required; mixed types "
                            + firstAdapter.type().getName() + " and " + next.type().getName()));
                }
            }
            ReactiveMongoCollection<Document> collection = resolveCollection(firstAdapter);
            if (mode == WriteMode.INSERT) {
                List<Document> docs = new ArrayList<>(batch.size());
                for (Object item : batch) {
                    docs.add(encode(firstAdapter, item).fullDocument());
                }
                return collection.insertMany(docs, new InsertManyOptions().ordered(true))
                    .replaceWith(batch)
                    .onFailure(MongoBulkWriteException.class)
                    .transform(failure -> wrapPartialBulkFailure(batch, (MongoBulkWriteException) failure));
            }

            List<WriteModel<Document>> models = new ArrayList<>(batch.size());
            for (Object item : batch) {
                EncodedDocument encoded = encode(firstAdapter, item);
                if (mode == WriteMode.IGNORE) {
                    models.add(new UpdateOneModel<>(
                        Filters.eq(SnapshotDocumentAdapter.ID_FIELD_NAME, encoded.idValue()),
                        buildSetOnInsertUpdate(encoded),
                        new UpdateOptions().upsert(true)));
                } else {
                    models.add(new ReplaceOneModel<>(
                        Filters.eq(SnapshotDocumentAdapter.ID_FIELD_NAME, encoded.idValue()),
                        encoded.fullDocument(),
                        new ReplaceOptions().upsert(true)));
                }
            }
            return collection.bulkWrite(models, new BulkWriteOptions().ordered(true))
                .replaceWith(batch)
                .onFailure(MongoBulkWriteException.class)
                .transform(failure -> wrapPartialBulkFailure(batch, (MongoBulkWriteException) failure));
        });
    }

    private static Throwable wrapPartialBulkFailure(List<Object> batch, MongoBulkWriteException failure) {
        if (failure.getWriteConcernError() != null) {
            // Write concern errors leave the prefix unconfirmed at the requested durability level.
            return failure;
        }
        List<BulkWriteError> errors = failure.getWriteErrors();
        if (errors == null || errors.isEmpty()) {
            return failure;
        }
        int firstFailedIndex = errors.stream()
            .mapToInt(BulkWriteError::getIndex)
            .filter(idx -> idx >= 0 && idx < batch.size())
            .min()
            .orElse(0);
        if (firstFailedIndex > 0) {
            return new PartialBatchPersistenceException(
                List.copyOf(batch.subList(0, firstFailedIndex)),
                firstFailedIndex,
                failure);
        }
        return failure;
    }

    private static EncodedDocument encode(SnapshotDocumentAdapter<Object> adapter, Object entity) {
        BsonDocumentSink idSink = new BsonDocumentSink();
        adapter.bindId(entity, idSink);
        Document idDoc = idSink.toDocument();
        if (!idDoc.containsKey(SnapshotDocumentAdapter.ID_FIELD_NAME)
            || idDoc.get(SnapshotDocumentAdapter.ID_FIELD_NAME) == null) {
            throw new IllegalStateException(
                "SnapshotDocumentAdapter for '" + adapter.type().getName()
                    + "' did not emit a non-null '_id' value.");
        }
        Object idValue = idDoc.get(SnapshotDocumentAdapter.ID_FIELD_NAME);

        BsonDocumentSink fieldsSink = new BsonDocumentSink();
        adapter.bindFields(entity, fieldsSink);
        Document fieldsDoc = fieldsSink.toDocument();
        fieldsDoc.remove(SnapshotDocumentAdapter.ID_FIELD_NAME);

        Document fullDoc = new Document();
        fullDoc.put(SnapshotDocumentAdapter.ID_FIELD_NAME, idValue);
        fullDoc.putAll(fieldsDoc);
        return new EncodedDocument(idValue, fieldsDoc, fullDoc);
    }

    private static Document buildSetOnInsertUpdate(EncodedDocument encoded) {
        Document payload = encoded.fieldsDocument().isEmpty()
            ? new Document(SnapshotDocumentAdapter.ID_FIELD_NAME, encoded.idValue())
            : encoded.fieldsDocument();
        return new Document("$setOnInsert", payload);
    }

    private ReactiveMongoCollection<Document> resolveCollection(SnapshotDocumentAdapter<Object> adapter) {
        ReactiveMongoClient client = requireClient();
        String database = resolveDatabaseName().orElseThrow(() -> new IllegalStateException(
            "No MongoDB database configured for MongoPersistenceProvider. "
                + "Set persistence.mongodb.database or quarkus.mongodb.database."));
        String prefix = mongoConfig != null && mongoConfig.collectionPrefix() != null
            ? mongoConfig.collectionPrefix().map(String::trim).orElse("")
            : "";
        String collectionName = prefix + adapter.collectionSpec().collectionName();
        return client.getDatabase(database).getCollection(collectionName);
    }

    Optional<String> resolveDatabaseName() {
        if (mongoConfig != null && mongoConfig.database() != null && mongoConfig.database().isPresent()) {
            String configured = mongoConfig.database().get().trim();
            if (!configured.isBlank()) {
                return Optional.of(configured);
            }
        }
        try {
            return ConfigProvider.getConfig()
                .getOptionalValue("quarkus.mongodb.database", String.class)
                .map(String::trim)
                .filter(v -> !v.isBlank());
        } catch (IllegalStateException | ExceptionInInitializerError ignored) {
            return Optional.empty();
        }
    }

    boolean isClientAvailable() {
        if (mongoClientInstance == null || !mongoClientInstance.isResolvable()) {
            return false;
        }
        try {
            ReactiveMongoClient client = mongoClientInstance.get();
            if (client == null) {
                return false;
            }
            ClientProxy.unwrap(client);
            return true;
        } catch (InactiveBeanException | IllegalStateException e) {
            return false;
        }
    }

    private ReactiveMongoClient requireClient() {
        if (!isClientAvailable()) {
            throw new IllegalStateException(
                "No ReactiveMongoClient available for MongoPersistenceProvider. "
                    + "Configure quarkus.mongodb.connection-string.");
        }
        return mongoClientInstance.get();
    }

    private SnapshotDocumentAdapter<Object> requireAdapter(Object entity) {
        Objects.requireNonNull(entity, "entity must not be null");
        if (adapterRegistry == null) {
            throw new IllegalStateException("SnapshotDocumentAdapterRegistry is not available");
        }
        return adapterRegistry.requireFor(entity);
    }
}
