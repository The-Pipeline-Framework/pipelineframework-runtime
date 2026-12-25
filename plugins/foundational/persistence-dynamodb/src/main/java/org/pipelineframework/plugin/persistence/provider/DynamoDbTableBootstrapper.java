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

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.CompletionException;

import org.jboss.logging.Logger;
import org.pipelineframework.persistence.document.DocumentCollectionSpec;
import org.pipelineframework.persistence.document.SnapshotDocumentAdapter;
import software.amazon.awssdk.services.dynamodb.DynamoDbAsyncClient;
import software.amazon.awssdk.services.dynamodb.model.AttributeDefinition;
import software.amazon.awssdk.services.dynamodb.model.BillingMode;
import software.amazon.awssdk.services.dynamodb.model.CreateTableRequest;
import software.amazon.awssdk.services.dynamodb.model.DescribeTableRequest;
import software.amazon.awssdk.services.dynamodb.model.DescribeTimeToLiveRequest;
import software.amazon.awssdk.services.dynamodb.model.DynamoDbException;
import software.amazon.awssdk.services.dynamodb.model.KeySchemaElement;
import software.amazon.awssdk.services.dynamodb.model.KeyType;
import software.amazon.awssdk.services.dynamodb.model.ResourceInUseException;
import software.amazon.awssdk.services.dynamodb.model.ResourceNotFoundException;
import software.amazon.awssdk.services.dynamodb.model.ScalarAttributeType;
import software.amazon.awssdk.services.dynamodb.model.TableStatus;
import software.amazon.awssdk.services.dynamodb.model.TimeToLiveSpecification;
import software.amazon.awssdk.services.dynamodb.model.TimeToLiveStatus;
import software.amazon.awssdk.services.dynamodb.model.UpdateTimeToLiveRequest;

/**
 * Opt-in dev/test bootstrapper that ensures configured DynamoDB snapshot tables exist (with
 * {@code PAY_PER_REQUEST} billing) and activates DynamoDB TTL when any snapshot adapter mapped to
 * the table declares {@code @SnapshotTtl} (ADR-0105).
 */
final class DynamoDbTableBootstrapper {

    private static final Logger LOG = Logger.getLogger(DynamoDbTableBootstrapper.class);

    private DynamoDbTableBootstrapper() {
    }

    static void ensureTables(
        DynamoDbAsyncClient client,
        DynamoDbPersistenceConfig config,
        List<SnapshotDocumentAdapter<?>> adapters
    ) {
        Objects.requireNonNull(client, "client must not be null");
        Objects.requireNonNull(config, "config must not be null");
        Objects.requireNonNull(adapters, "adapters must not be null");

        Map<String, Boolean> tablesToTtlEnabled = new LinkedHashMap<>();
        for (SnapshotDocumentAdapter<?> adapter : adapters) {
            DocumentCollectionSpec spec = adapter.collectionSpec();
            String tableName = DynamoDbTableResolver.requireTable(config, spec.collectionName());
            boolean needsTtl = spec.ttlField().isPresent();
            tablesToTtlEnabled.merge(tableName, needsTtl, Boolean::logicalOr);
        }

        String pkAttr = config.pkAttribute().trim();
        String skAttr = config.skAttribute().trim();
        String ttlAttr = config.ttlAttribute().trim();

        for (Map.Entry<String, Boolean> entry : tablesToTtlEnabled.entrySet()) {
            String tableName = entry.getKey();
            boolean enableTtl = entry.getValue();
            ensureTableExists(client, tableName, pkAttr, skAttr);
            if (enableTtl) {
                ensureTtlEnabled(client, tableName, ttlAttr);
            }
        }
    }

    private static void ensureTableExists(
        DynamoDbAsyncClient client,
        String tableName,
        String pkAttr,
        String skAttr
    ) {
        boolean exists;
        boolean active = false;
        try {
            var described = client.describeTable(DescribeTableRequest.builder().tableName(tableName).build()).join();
            exists = true;
            active = described.table() != null && TableStatus.ACTIVE == described.table().tableStatus();
        } catch (CompletionException e) {
            if (e.getCause() instanceof ResourceNotFoundException) {
                exists = false;
            } else {
                throw e;
            }
        }
        if (!exists) {
            LOG.infof("Auto-creating DynamoDB snapshot table '%s' (pk=%s, sk=%s, PAY_PER_REQUEST)",
                tableName, pkAttr, skAttr);
            try {
                client.createTable(CreateTableRequest.builder()
                    .tableName(tableName)
                    .billingMode(BillingMode.PAY_PER_REQUEST)
                    .attributeDefinitions(
                        AttributeDefinition.builder()
                            .attributeName(pkAttr)
                            .attributeType(ScalarAttributeType.S)
                            .build(),
                        AttributeDefinition.builder()
                            .attributeName(skAttr)
                            .attributeType(ScalarAttributeType.S)
                            .build())
                    .keySchema(
                        KeySchemaElement.builder().attributeName(pkAttr).keyType(KeyType.HASH).build(),
                        KeySchemaElement.builder().attributeName(skAttr).keyType(KeyType.RANGE).build())
                    .build()).join();
            } catch (CompletionException e) {
                if (!(e.getCause() instanceof ResourceInUseException)) {
                    throw e;
                }
            }
        }
        if (!active) {
            client.waiter().waitUntilTableExists(
                DescribeTableRequest.builder().tableName(tableName).build()).join();
        }
    }

    private static void ensureTtlEnabled(
        DynamoDbAsyncClient client,
        String tableName,
        String ttlAttr
    ) {
        if (verifyExistingTtl(client, tableName, ttlAttr)) {
            return;
        }

        LOG.infof("Enabling DynamoDB TTL on table '%s' using attribute '%s'", tableName, ttlAttr);
        try {
            client.updateTimeToLive(UpdateTimeToLiveRequest.builder()
                .tableName(tableName)
                .timeToLiveSpecification(TimeToLiveSpecification.builder()
                    .enabled(true)
                    .attributeName(ttlAttr)
                    .build())
                .build()).join();
        } catch (CompletionException e) {
            if (e.getCause() instanceof DynamoDbException ddb
                && ddb.getMessage() != null
                && ddb.getMessage().contains("TimeToLive is already enabled")) {
                if (verifyExistingTtl(client, tableName, ttlAttr)) {
                    return;
                }
                throw new IllegalStateException(
                    "DynamoDB table '" + tableName + "' already has TimeToLive enabled on a different attribute than "
                        + "configured persistence.dynamodb.ttl-attribute='" + ttlAttr + "'.",
                    ddb);
            }
            throw e;
        }
    }

    private static boolean verifyExistingTtl(
        DynamoDbAsyncClient client,
        String tableName,
        String ttlAttr
    ) {
        try {
            var current = client.describeTimeToLive(
                DescribeTimeToLiveRequest.builder().tableName(tableName).build()).join();
            var desc = current.timeToLiveDescription();
            if (desc != null
                && (desc.timeToLiveStatus() == TimeToLiveStatus.ENABLED
                    || desc.timeToLiveStatus() == TimeToLiveStatus.ENABLING)) {
                if (ttlAttr.equals(desc.attributeName())) {
                    return true;
                }
                throw new IllegalStateException(
                    "DynamoDB table '" + tableName + "' already has TimeToLive enabled on attribute '"
                        + desc.attributeName() + "', which conflicts with persistence.dynamodb.ttl-attribute='"
                        + ttlAttr + "'.");
            }
        } catch (CompletionException e) {
            LOG.debugf(e.getCause(), "Unable to describe TTL for table '%s'; attempting UpdateTimeToLive", tableName);
        }
        return false;
    }
}
