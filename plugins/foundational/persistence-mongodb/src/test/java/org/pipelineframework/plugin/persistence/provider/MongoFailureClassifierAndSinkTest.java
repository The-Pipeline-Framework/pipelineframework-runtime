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

import java.math.BigDecimal;
import java.nio.file.Path;
import java.time.Instant;
import java.time.LocalDate;
import java.util.Currency;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

import com.mongodb.MongoBulkWriteException;
import com.mongodb.MongoException;
import com.mongodb.MongoNotPrimaryException;
import com.mongodb.MongoSocketException;
import com.mongodb.MongoTimeoutException;
import com.mongodb.MongoWriteException;
import com.mongodb.ServerAddress;
import com.mongodb.WriteError;
import com.mongodb.bulk.BulkWriteError;
import com.mongodb.bulk.BulkWriteResult;
import org.bson.BsonDocument;
import org.bson.Document;
import org.bson.types.Binary;
import org.bson.types.Decimal128;
import org.junit.jupiter.api.Test;
import org.pipelineframework.persistence.PersistenceFailureKind;
import org.pipelineframework.persistence.document.BuiltInDocumentCodecs;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class MongoFailureClassifierAndSinkTest {

    @Test
    void bsonDocumentSinkEncodesCanonicalTypesLosslessly() {
        UUID id = UUID.randomUUID();
        Instant now = Instant.parse("2026-12-23T18:00:00Z");
        BsonDocumentSink sink = new BsonDocumentSink();
        sink.putUuid("_id", id);
        sink.putDecimal("amount", new BigDecimal("199.95"));
        sink.putInstant("createdAt", now);
        sink.putLocalDate("businessDate", LocalDate.of(2026, 12, 23));
        sink.putBytes("checksum", new byte[] {1, 2, 3});
        BuiltInDocumentCodecs.putCurrency(sink, "currency", Currency.getInstance("USD"));
        BuiltInDocumentCodecs.putPath(sink, "sourceFile", Path.of("/data/in.csv"));
        sink.putNull("nullableField");
        sink.putDocument("nested", child -> child.putString("city", "Madrid"));
        sink.putArray("tags", arr -> {
            arr.addString("vip");
            arr.addInt(42);
        });

        Document doc = sink.toDocument();
        assertEquals(id.toString(), doc.getString("_id"));
        assertEquals(new Decimal128(new BigDecimal("199.95")), doc.get("amount"));
        assertEquals(now, doc.getDate("createdAt").toInstant());
        assertEquals("2026-12-23", doc.getString("businessDate"));
        assertArrayEquals(new byte[] {1, 2, 3}, ((Binary) doc.get("checksum")).getData());
        assertEquals("USD", doc.getString("currency"));
        assertEquals("/data/in.csv", doc.getString("sourceFile"));
        assertTrue(doc.containsKey("nullableField"));
        assertEquals(null, doc.get("nullableField"));
        assertEquals("Madrid", doc.get("nested", Document.class).getString("city"));
        assertEquals(List.of("vip", 42), doc.getList("tags", Object.class));
    }

    @Test
    void classifiesMongoPrimaryDuplicateSecondaryDuplicateAndTransientErrors() {
        ServerAddress addr = new ServerAddress("localhost", 27017);

        MongoWriteException pkDup = new MongoWriteException(
            new WriteError(
                11000,
                "E11000 duplicate key error collection: app.orders index: _id_ dup key: { _id: \"abc\" }",
                new BsonDocument()),
            addr);
        assertEquals(PersistenceFailureKind.PRIMARY_KEY_DUPLICATE, MongoFailureClassifier.classify(pkDup));

        MongoWriteException secondaryDup = new MongoWriteException(
            new WriteError(
                11000,
                "E11000 duplicate key error collection: app.orders index: uk_email_1 dup key: { email: \"a@b.c\" }",
                new BsonDocument()),
            addr);
        assertEquals(PersistenceFailureKind.SECONDARY_UNIQUE_VIOLATION, MongoFailureClassifier.classify(secondaryDup));

        MongoWriteException ambiguousDup = new MongoWriteException(
            new WriteError(11000, "E11000 duplicate key error", new BsonDocument()),
            addr);
        assertEquals(PersistenceFailureKind.SECONDARY_UNIQUE_VIOLATION, MongoFailureClassifier.classify(ambiguousDup));

        // Payload text containing "index: _id_" after "dup key:" must never spoof a primary-key duplicate.
        MongoWriteException spoofedDup = new MongoWriteException(
            new WriteError(
                11000,
                "E11000 duplicate key error collection: app.orders index: uk_code_1 dup key: { code: \"index: _id_ foo\" }",
                new BsonDocument()),
            addr);
        assertEquals(PersistenceFailureKind.SECONDARY_UNIQUE_VIOLATION, MongoFailureClassifier.classify(spoofedDup));

        MongoBulkWriteException mixedBulk = new MongoBulkWriteException(
            BulkWriteResult.unacknowledged(),
            List.of(
                new BulkWriteError(121, "Document failed validation", new BsonDocument(), 0),
                new BulkWriteError(11000, "E11000 collection: app.orders index: uk_email_1 dup key: { email: \"x\" }", new BsonDocument(), 1)),
            null,
            addr,
            java.util.Set.of());
        assertEquals(PersistenceFailureKind.SECONDARY_UNIQUE_VIOLATION, MongoFailureClassifier.classify(mixedBulk));

        MongoBulkWriteException bulkSecondary = new MongoBulkWriteException(
            BulkWriteResult.unacknowledged(),
            List.of(
                new BulkWriteError(11000, "E11000 collection: app.orders index: _id_ dup key", new BsonDocument(), 0),
                new BulkWriteError(11000, "E11000 collection: app.orders index: uk_email_1 dup key", new BsonDocument(), 1)),
            null,
            addr,
            java.util.Set.of());
        assertEquals(PersistenceFailureKind.SECONDARY_UNIQUE_VIOLATION, MongoFailureClassifier.classify(bulkSecondary));

        assertEquals(PersistenceFailureKind.TRANSIENT,
            MongoFailureClassifier.classify(new MongoTimeoutException("timed out")));
        assertEquals(PersistenceFailureKind.TRANSIENT,
            MongoFailureClassifier.classify(new MongoSocketException("socket closed", addr)));
        assertEquals(PersistenceFailureKind.TRANSIENT,
            MongoFailureClassifier.classify(new MongoNotPrimaryException(new BsonDocument(), addr)));

        MongoException retryableWrite = new MongoException("stepdown");
        retryableWrite.addLabel("RetryableWriteError");
        assertEquals(PersistenceFailureKind.TRANSIENT, MongoFailureClassifier.classify(retryableWrite));

        assertEquals(PersistenceFailureKind.NON_RETRYABLE,
            MongoFailureClassifier.classify(new IllegalArgumentException("bad document")));
    }

    @Test
    void configurationGuardRejectsMissingDatabaseWhenMongoSelected() {
        MongoPersistenceConfig emptyConfig = new MongoPersistenceConfig() {
            @Override
            public Optional<String> database() {
                return Optional.empty();
            }

            @Override
            public Optional<String> collectionPrefix() {
                return Optional.empty();
            }
        };
        MongoPersistenceProvider provider = new MongoPersistenceProvider(null, new SnapshotDocumentAdapterRegistry(List.of()), emptyConfig);
        MongoPersistenceConfigurationGuard guard = new MongoPersistenceConfigurationGuard();
        guard.mongoProvider = provider;
        guard.adapterRegistry = new SnapshotDocumentAdapterRegistry(List.of());
        guard.persistenceConfig = new org.pipelineframework.plugin.persistence.PersistenceConfig() {
            @Override public String duplicateKey() { return "ignore"; }
            @Override public Optional<String> providerClass() { return Optional.of(MongoPersistenceProvider.class.getName()); }
            @Override public int vertxContextTimeoutSeconds() { return 30; }
            @Override public boolean batchEnabled() { return true; }
            @Override public int batchMaxSize() { return 64; }
            @Override public Optional<String> ordering() { return Optional.empty(); }
        };

        IllegalStateException failure = assertThrows(IllegalStateException.class, guard::validate);
        assertTrue(failure.getMessage().contains("persistence.mongodb.database"));
        assertFalse(provider.isBlocking());

        guard.readOnlyHost = true;
        guard.validate();
    }
}
