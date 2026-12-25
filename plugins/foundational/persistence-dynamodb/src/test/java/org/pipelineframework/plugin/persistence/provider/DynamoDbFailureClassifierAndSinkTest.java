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
import java.time.Instant;
import java.time.LocalDate;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletionException;
import java.util.concurrent.TimeoutException;

import org.junit.jupiter.api.Test;
import org.pipelineframework.persistence.PersistenceFailureKind;
import org.pipelineframework.persistence.document.DocumentCollectionSpec;
import org.pipelineframework.persistence.document.DocumentFieldSpec;
import software.amazon.awssdk.awscore.exception.AwsErrorDetails;
import software.amazon.awssdk.core.exception.SdkClientException;
import software.amazon.awssdk.services.dynamodb.model.AttributeValue;
import software.amazon.awssdk.services.dynamodb.model.CancellationReason;
import software.amazon.awssdk.services.dynamodb.model.ConditionalCheckFailedException;
import software.amazon.awssdk.services.dynamodb.model.DynamoDbException;
import software.amazon.awssdk.services.dynamodb.model.ProvisionedThroughputExceededException;
import software.amazon.awssdk.services.dynamodb.model.ResourceNotFoundException;
import software.amazon.awssdk.services.dynamodb.model.TransactionCanceledException;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class DynamoDbFailureClassifierAndSinkTest {

    @Test
    void classifiesDynamoDbFailureKindsDeterministically() {
        assertEquals(PersistenceFailureKind.PRIMARY_KEY_DUPLICATE,
            DynamoDbFailureClassifier.classify(ConditionalCheckFailedException.builder().message("dup").build()));
        assertEquals(PersistenceFailureKind.PRIMARY_KEY_DUPLICATE,
            DynamoDbFailureClassifier.classify(new CompletionException(
                ConditionalCheckFailedException.builder().message("wrapped").build())));

        TransactionCanceledException txDup = TransactionCanceledException.builder()
            .cancellationReasons(CancellationReason.builder().code("ConditionalCheckFailed").build())
            .build();
        assertEquals(PersistenceFailureKind.PRIMARY_KEY_DUPLICATE, DynamoDbFailureClassifier.classify(txDup));

        assertEquals(PersistenceFailureKind.TRANSIENT,
            DynamoDbFailureClassifier.classify(ProvisionedThroughputExceededException.builder().message("throttle").build()));
        assertEquals(PersistenceFailureKind.TRANSIENT,
            DynamoDbFailureClassifier.classify(SdkClientException.create("connection reset")));
        assertEquals(PersistenceFailureKind.TRANSIENT,
            DynamoDbFailureClassifier.classify(new TimeoutException("timed out")));

        DynamoDbException validation = (DynamoDbException) DynamoDbException.builder()
            .statusCode(400)
            .awsErrorDetails(AwsErrorDetails.builder().errorCode("ValidationException").build())
            .build();
        assertEquals(PersistenceFailureKind.NON_RETRYABLE, DynamoDbFailureClassifier.classify(validation));
        assertEquals(PersistenceFailureKind.NON_RETRYABLE,
            DynamoDbFailureClassifier.classify(ResourceNotFoundException.builder().message("missing table").build()));

        assertEquals(PersistenceFailureKind.UNKNOWN,
            DynamoDbFailureClassifier.classify(new RuntimeException("unclassified")));
    }

    @Test
    void encodesKeysSelfDescribinglyAndEscapesDelimiterCharacters() {
        DocumentCollectionSpec singleSpec = new DocumentCollectionSpec(
            "payment_record",
            List.of("id"),
            List.of(new DocumentFieldSpec("id", true, false)));
        DynamoDbKeyCodec.PartitionAndSortKey singleKey = DynamoDbKeyCodec.encodeKey(
            singleSpec, Map.of("_id", AttributeValue.fromS("ord#100%raw")));
        assertEquals("payment_record#ord%23100%25raw", singleKey.pk());
        assertEquals("payment_record#ord%23100%25raw", singleKey.sk());

        DocumentCollectionSpec compositeSpec = new DocumentCollectionSpec(
            "tenant_ledger",
            List.of("tenantId", "entryId", "seq"),
            List.of(
                new DocumentFieldSpec("tenantId", true, false),
                new DocumentFieldSpec("entryId", true, false),
                new DocumentFieldSpec("seq", true, false)));
        DynamoDbKeyCodec.PartitionAndSortKey compositeKey = DynamoDbKeyCodec.encodeKey(
            compositeSpec,
            Map.of("_id", AttributeValue.fromM(Map.of(
                "tenantId", AttributeValue.fromS("acme#1"),
                "entryId", AttributeValue.fromS("e-9"),
                "seq", AttributeValue.fromN("42")))));
        assertEquals("tenant_ledger#acme%231", compositeKey.pk());
        assertEquals("e-9#42", compositeKey.sk());
    }

    @Test
    void resolvesSharedAndPerEntityTablesWithOptionalPrefix() {
        DynamoDbPersistenceConfig config = testConfig(
            Optional.of("tpf-app-snapshots"),
            Optional.of("prod-"),
            Map.of("payment_record", "payments-dedicated"));

        assertEquals("prod-tpf-app-snapshots",
            DynamoDbTableResolver.requireTable(config, "order_snapshot"));
        assertEquals("prod-payments-dedicated",
            DynamoDbTableResolver.requireTable(config, "payment_record"));

        DynamoDbPersistenceConfig unconfigured = testConfig(Optional.empty(), Optional.empty(), Map.of());
        assertThrows(IllegalStateException.class,
            () -> DynamoDbTableResolver.requireTable(unconfigured, "order_snapshot"));
    }

    @Test
    void encodesAttributeValuesTtlAndRejectsNonFiniteDoublesOrUnsupportedCodecs() {
        DynamoAttributeValueSink sink = new DynamoAttributeValueSink(Optional.of("ttl"));
        UUID uuid = UUID.randomUUID();
        Instant now = Instant.parse("2026-12-25T10:15:30Z");
        sink.putUuid("id", uuid);
        sink.putString("status", "APPROVED");
        sink.putDecimal("amount", new BigDecimal("123.45"));
        sink.putInstant("createdAt", now);
        sink.putLocalDate("businessDate", LocalDate.of(2026, 12, 25));
        sink.putBoolean("verified", true);
        sink.putBytes("digest", new byte[] {1, 2, 3});
        sink.putNull("explicitNull");
        sink.putTtlEpochSeconds("expiresAt", 1_800_000_000L);
        sink.putTtlEpochSeconds("omittedTtl", null);
        sink.putDocument("nested", n -> n.putString("city", "Madrid"));
        sink.putArray("tags", a -> {
            a.addString("vip");
            a.addInt(7);
        });

        Map<String, AttributeValue> attrs = sink.toAttributeMap();
        assertEquals(uuid.toString(), attrs.get("id").s());
        assertEquals("123.45", attrs.get("amount").n());
        assertEquals(now.toString(), attrs.get("createdAt").s());
        assertEquals("2026-12-25", attrs.get("businessDate").s());
        assertTrue(attrs.get("verified").bool());
        assertArrayEquals(new byte[] {1, 2, 3}, attrs.get("digest").b().asByteArray());
        assertTrue(attrs.get("explicitNull").nul());
        assertEquals("1800000000", attrs.get("expiresAt").n());
        assertEquals("1800000000", attrs.get("ttl").n());
        assertFalse(attrs.containsKey("omittedTtl"));
        assertEquals("Madrid", attrs.get("nested").m().get("city").s());
        assertEquals(2, attrs.get("tags").l().size());

        assertThrows(IllegalArgumentException.class, () -> sink.putDouble("bad", Double.NaN));
        assertThrows(IllegalArgumentException.class, () -> sink.putValue("unsupported", new Object()));
    }

    @Test
    void detectsReservedAttributeCollisionOnSnapshotFields() {
        DocumentCollectionSpec colliding = new DocumentCollectionSpec(
            "bad_doc",
            List.of("id"),
            List.of(
                new DocumentFieldSpec("id", true, false),
                new DocumentFieldSpec("pk", false, true)));
        assertThrows(IllegalStateException.class,
            () -> DynamoDbPersistenceProvider.validateNoAttributeCollision(
                colliding, "pk", "sk", "_entityType", "ttl"));

        DocumentCollectionSpec ttlCollision = new DocumentCollectionSpec(
            "bad_ttl_doc",
            List.of("id"),
            List.of(
                new DocumentFieldSpec("id", true, false),
                new DocumentFieldSpec("expiresAt", false, true),
                new DocumentFieldSpec("ttl", false, true)),
            Optional.of("expiresAt"));
        assertThrows(IllegalStateException.class,
            () -> DynamoDbPersistenceProvider.validateNoAttributeCollision(
                ttlCollision, "pk", "sk", "_entityType", "ttl"));
    }

    @Test
    void readOnlyHostSkipsDynamoDbStartupValidationAndTableBootstrap() {
        DynamoDbPersistenceProvider provider = new DynamoDbPersistenceProvider();
        DynamoDbPersistenceConfigurationGuard guard = new DynamoDbPersistenceConfigurationGuard();
        guard.dynamoProvider = provider;
        guard.persistenceConfig = new org.pipelineframework.plugin.persistence.PersistenceConfig() {
            @Override public String duplicateKey() { return "ignore"; }
            @Override public Optional<String> providerClass() {
                return Optional.of(DynamoDbPersistenceProvider.class.getName());
            }
            @Override public int vertxContextTimeoutSeconds() { return 30; }
            @Override public boolean batchEnabled() { return true; }
            @Override public int batchMaxSize() { return 25; }
            @Override public Optional<String> ordering() { return Optional.empty(); }
        };

        // Without read-only host mode, missing config fails closed.
        assertThrows(IllegalStateException.class, guard::validateAndBootstrap);

        // In read-only host mode, startup validation and table bootstrap are skipped cleanly.
        guard.readOnlyHost = true;
        guard.validateAndBootstrap();
    }

    static DynamoDbPersistenceConfig testConfig(
        Optional<String> table,
        Optional<String> tablePrefix,
        Map<String, String> entityTables
    ) {
        return new DynamoDbPersistenceConfig() {
            @Override public Optional<String> table() { return table; }
            @Override public Optional<String> tablePrefix() { return tablePrefix; }
            @Override public Map<String, String> entityTables() { return entityTables; }
            @Override public String pkAttribute() { return "pk"; }
            @Override public String skAttribute() { return "sk"; }
            @Override public String entityTypeAttribute() { return "_entityType"; }
            @Override public String ttlAttribute() { return "ttl"; }
            @Override public boolean autoCreateTable() { return false; }
            @Override public int maxConcurrency() { return 16; }
            @Override public int batchRetryMaxAttempts() { return 5; }
        };
    }
}
