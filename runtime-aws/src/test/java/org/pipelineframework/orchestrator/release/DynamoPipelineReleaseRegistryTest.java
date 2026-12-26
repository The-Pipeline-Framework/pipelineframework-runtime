package org.pipelineframework.orchestrator.release;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.Test;
import org.pipelineframework.config.pipeline.PipelineJson;
import org.pipelineframework.orchestrator.PipelineBundleCapabilities;
import org.pipelineframework.orchestrator.PipelineBundleStepDescriptor;
import org.pipelineframework.orchestrator.PipelineOrchestratorConfig;
import software.amazon.awssdk.services.dynamodb.DynamoDbClient;
import software.amazon.awssdk.services.dynamodb.model.AttributeValue;
import software.amazon.awssdk.services.dynamodb.model.GetItemRequest;
import software.amazon.awssdk.services.dynamodb.model.GetItemResponse;
import software.amazon.awssdk.services.dynamodb.model.PutItemRequest;
import software.amazon.awssdk.services.dynamodb.model.PutItemResponse;
import software.amazon.awssdk.services.dynamodb.model.QueryRequest;
import software.amazon.awssdk.services.dynamodb.model.QueryResponse;
import software.amazon.awssdk.services.dynamodb.model.TransactWriteItemsRequest;
import software.amazon.awssdk.services.dynamodb.model.TransactWriteItemsResponse;

class DynamoPipelineReleaseRegistryTest {

    @Test
    void dynamoRegistryRegistersReleaseWithConditionalPut() {
        DynamoDbClient client = mock(DynamoDbClient.class);
        PipelineReleaseRecord record = releaseRecord();
        PipelineReleaseRegistry registry = new DynamoPipelineReleaseRegistry(client, dynamoConfig());
        when(client.getItem(any(GetItemRequest.class)))
            .thenReturn(GetItemResponse.builder().item(Map.of()).build());
        when(client.query(any(QueryRequest.class)))
            .thenReturn(QueryResponse.builder().items(List.of()).build());
        when(client.putItem(any(PutItemRequest.class)))
            .thenReturn(PutItemResponse.builder().build());

        PipelineReleaseRecord registered = registry.register(record).await().indefinitely();

        assertEquals(record.releaseVersion(), registered.releaseVersion());
        verify(client).putItem(argThat((PutItemRequest request) ->
            "tpf_release_registry".equals(request.tableName())
                && request.conditionExpression().contains("attribute_not_exists")));
    }

    @Test
    void dynamoRegistryDuplicateRegistrationIsIdempotentWhenMetadataMatches() {
        DynamoDbClient client = mock(DynamoDbClient.class);
        PipelineReleaseRecord record = releaseRecord();
        PipelineReleaseRegistry registry = new DynamoPipelineReleaseRegistry(client, dynamoConfig());
        when(client.getItem(any(GetItemRequest.class)))
            .thenAnswer(invocation -> {
                GetItemRequest request = invocation.getArgument(0);
                return GetItemResponse.builder().item(request.key().get("registry_sort").s().startsWith("release:")
                    ? dynamoReleaseItem(record) : Map.of()).build();
            });
        when(client.query(any(QueryRequest.class)))
            .thenReturn(QueryResponse.builder().items(List.of()).build());

        PipelineReleaseRecord registered = registry.register(record).await().indefinitely();

        assertEquals(record.releaseVersion(), registered.releaseVersion());
        verify(client, never()).putItem(any(PutItemRequest.class));
    }

    @Test
    void dynamoRegistryReadsLegacyPrimaryArtifactPathRows() {
        DynamoDbClient client = mock(DynamoDbClient.class);
        PipelineReleaseRecord record = releaseRecord();
        PipelineReleaseRegistry registry = new DynamoPipelineReleaseRegistry(client, dynamoConfig());
        when(client.query(any(QueryRequest.class)))
            .thenReturn(QueryResponse.builder().items(List.of()).build());
        when(client.getItem(any(GetItemRequest.class)))
            .thenAnswer(invocation -> {
                GetItemRequest request = invocation.getArgument(0);
                return GetItemResponse.builder().item(request.key().get("registry_sort").s().startsWith("release:")
                    ? legacyDynamoReleaseItem(record) : Map.of()).build();
            });

        PipelineReleaseRecord read = registry.get(record.tenantId(), record.pipelineId(), record.releaseVersion())
            .await().indefinitely()
            .orElseThrow();

        assertEquals(record.primaryArtifactUri(), read.primaryArtifactUri());
    }

    @Test
    void dynamoRegistryRejectsDuplicateRegistrationWithDifferentMetadata() {
        DynamoDbClient client = mock(DynamoDbClient.class);
        PipelineReleaseRecord existing = releaseRecord();
        PipelineReleaseRecord conflicting = new PipelineReleaseRecord(
            existing.tenantId(),
            existing.pipelineId(),
            existing.contractVersion(),
            existing.releaseVersion(),
            existing.status(),
            existing.descriptor(),
            existing.primaryArtifactId(),
            existing.primaryArtifactDigest(),
            existing.primaryArtifactUri(),
            existing.primaryArtifactSizeBytes(),
            "different-checksum",
            existing.contract(),
            existing.createdAtEpochMs(),
            existing.updatedAtEpochMs(),
            existing.activatedAtEpochMs());
        PipelineReleaseRegistry registry = new DynamoPipelineReleaseRegistry(client, dynamoConfig());
        when(client.getItem(any(GetItemRequest.class)))
            .thenAnswer(invocation -> {
                GetItemRequest request = invocation.getArgument(0);
                return GetItemResponse.builder().item(request.key().get("registry_sort").s().startsWith("release:")
                    ? dynamoReleaseItem(existing) : Map.of()).build();
            });
        when(client.query(any(QueryRequest.class)))
            .thenReturn(QueryResponse.builder().items(List.of()).build());

        IllegalStateException failure = assertThrows(IllegalStateException.class,
            () -> registry.register(conflicting).await().indefinitely());
        assertEquals("Release version is already registered with different metadata", failure.getMessage());
        verify(client, never()).putItem(any(PutItemRequest.class));
    }

    @Test
    void dynamoRegistryActivationAppendsActivationEvent() {
        DynamoDbClient client = mock(DynamoDbClient.class);
        PipelineReleaseRecord record = releaseRecord();
        PipelineReleaseRegistry registry = new DynamoPipelineReleaseRegistry(client, dynamoConfig());
        when(client.getItem(any(GetItemRequest.class)))
            .thenAnswer(invocation -> {
                GetItemRequest request = invocation.getArgument(0);
                return GetItemResponse.builder().item(request.key().get("registry_sort").s().startsWith("release:")
                    ? dynamoReleaseItem(record) : Map.of()).build();
            });
        when(client.query(any(QueryRequest.class)))
            .thenReturn(QueryResponse.builder().items(List.of()).build());
        when(client.transactWriteItems(any(TransactWriteItemsRequest.class)))
            .thenReturn(TransactWriteItemsResponse.builder().build());

        PipelineReleaseRecord active = registry.activate(
                record.tenantId(),
                record.pipelineId(),
                record.releaseVersion(),
                3000L)
            .await().indefinitely()
            .orElseThrow();

        assertEquals(PipelineReleaseStatus.ACTIVE, active.status());
        assertEquals(3000L, active.activatedAtEpochMs());
        verify(client).transactWriteItems(argThat((TransactWriteItemsRequest request) ->
            request.transactItems().size() == 3
                && request.transactItems().get(0).conditionCheck() != null
                && request.transactItems().get(1).put() != null
                && request.transactItems().get(1).put().conditionExpression().contains("attribute_not_exists")
                && request.transactItems().get(2).put() != null
                && request.transactItems().get(2).put().item().get("registry_sort").s().equals("activation-head:v1")
                && request.transactItems().get(2).put().conditionExpression().contains("attribute_not_exists")
                && request.transactItems().get(2).put().item().get("activation_sequence").n().equals("1")));
    }

    @Test
    void dynamoActivationRetriesProviderContentionButNeverFailedReleaseCondition() {
        for (String reason : List.of("TransactionConflict", "ThrottlingError", "ReleaseCondition", "Mixed", "Persistent")) {
            DynamoDbClient client = mock(DynamoDbClient.class);
            PipelineReleaseRecord record = releaseRecord();
            var registry = new DynamoPipelineReleaseRegistry(client, dynamoConfig());
            when(client.getItem(any(GetItemRequest.class))).thenAnswer(invocation -> {
                GetItemRequest request = invocation.getArgument(0);
                return GetItemResponse.builder().item(request.key().get("registry_sort").s().startsWith("release:")
                    ? dynamoReleaseItem(record) : Map.of()).build();
            });
            when(client.query(any(QueryRequest.class))).thenReturn(QueryResponse.builder().items(List.of()).build());
            var failure = software.amazon.awssdk.services.dynamodb.model.TransactionCanceledException.builder()
                .cancellationReasons(
                    software.amazon.awssdk.services.dynamodb.model.CancellationReason.builder()
                        .code(reason.equals("ReleaseCondition") || reason.equals("Mixed") ? "ConditionalCheckFailed" : "None").build(),
                    software.amazon.awssdk.services.dynamodb.model.CancellationReason.builder()
                        .code(reason.equals("ReleaseCondition") ? "None"
                            : reason.equals("Mixed") || reason.equals("Persistent") ? "TransactionConflict" : reason).build())
                .build();
            if (reason.equals("Persistent")) {
                when(client.transactWriteItems(any(TransactWriteItemsRequest.class))).thenThrow(failure);
                var exhausted = assertThrows(IllegalStateException.class,
                    () -> registry.activate(record.tenantId(), record.pipelineId(), record.releaseVersion(), 3000L).await().indefinitely());
                assertEquals("Activation head remained contended; no effect inferred", exhausted.getMessage());
                verify(client, times(32)).transactWriteItems(any(TransactWriteItemsRequest.class));
            } else {
                when(client.transactWriteItems(any(TransactWriteItemsRequest.class))).thenThrow(failure)
                    .thenReturn(TransactWriteItemsResponse.builder().build());
            }
            if (reason.equals("ReleaseCondition") || reason.equals("Mixed")) {
                assertThrows(software.amazon.awssdk.services.dynamodb.model.TransactionCanceledException.class,
                    () -> registry.activate(record.tenantId(), record.pipelineId(), record.releaseVersion(), 3000L).await().indefinitely());
                verify(client, times(1)).transactWriteItems(any(TransactWriteItemsRequest.class));
            } else if (!reason.equals("Persistent")) {
                assertEquals(PipelineReleaseStatus.ACTIVE, registry.activate(record.tenantId(), record.pipelineId(), record.releaseVersion(), 3000L)
                    .await().indefinitely().orElseThrow().status());
                verify(client, times(2)).transactWriteItems(any(TransactWriteItemsRequest.class));
            }
        }
    }

    @Test
    void dynamoRegistryActiveReadsLatestActivationEvent() {
        DynamoDbClient client = mock(DynamoDbClient.class);
        PipelineReleaseRecord record = releaseRecord();
        PipelineReleaseRegistry registry = new DynamoPipelineReleaseRegistry(client, dynamoConfig());
        when(client.query(any(QueryRequest.class)))
            .thenAnswer(invocation -> {
                QueryRequest request = invocation.getArgument(0);
                return QueryResponse.builder().items("activation:".equals(request.expressionAttributeValues().get(":prefix").s())
                    ? List.of(dynamoActivationItem(record, 4000L)) : List.of()).build();
            });
        when(client.getItem(any(GetItemRequest.class)))
            .thenAnswer(invocation -> {
                GetItemRequest request = invocation.getArgument(0);
                return GetItemResponse.builder().item(request.key().get("registry_sort").s().startsWith("release:")
                    ? dynamoReleaseItem(record) : Map.of()).build();
            });

        PipelineReleaseRecord active = registry.active(record.tenantId(), record.pipelineId())
            .await().indefinitely()
            .orElseThrow();

        assertEquals(record.releaseVersion(), active.releaseVersion());
        assertEquals(PipelineReleaseStatus.ACTIVE, active.status());
        assertEquals(4000L, active.activatedAtEpochMs());
        verify(client).query(argThat((QueryRequest request) ->
            "activation:".equals(request.expressionAttributeValues().get(":prefix").s())
                && Boolean.FALSE.equals(request.scanIndexForward())));
    }

    @Test
    void dynamoRegistryImplementationDoesNotUseUpdatesOrReturnNull() throws Exception {
        Path source = Path.of(System.getProperty("user.dir"))
            .resolve("src/main/java/org/pipelineframework/orchestrator/release/DynamoPipelineReleaseRegistry.java");
        String content = Files.readString(source);

        assertFalse(content.contains("UpdateItemRequest"), "Dynamo release registry must not use UpdateItemRequest");
        assertFalse(content.contains(".updateItem("), "Dynamo release registry must not call updateItem");
        assertFalse(content.contains("DeleteItemRequest"), "Dynamo release registry must not use DeleteItemRequest");
        assertFalse(content.contains(".deleteItem("), "Dynamo release registry must not call deleteItem");
        assertFalse(content.contains("return null"), "Dynamo release registry must not return null");
    }

    @Test
    void dynamoDeactivationRetriesProviderContentionAndExhaustsWithoutInferringEffect() {
        for (String reason : List.of("TransactionConflict", "ThrottlingError", "Persistent")) {
            DynamoDbClient client = mock(DynamoDbClient.class);
            PipelineReleaseRecord record = releaseRecord();
            var registry = new DynamoPipelineReleaseRegistry(client, dynamoConfig());
            Map<String, AttributeValue> activeHead = Map.of(
                "registry_key", avS(record.tenantId() + "#" + record.pipelineId()),
                "registry_sort", avS("activation-head:v1"),
                "record_type", avS("ACTIVATION_HEAD_V1"),
                "tenant_id", avS(record.tenantId()),
                "pipeline_id", avS(record.pipelineId()),
                "release_version", avS(record.releaseVersion()),
                "activation_id", avS("act-1"),
                "activation_sequence", avN(1L),
                "activated_at_epoch_ms", avN(2000L));
            Map<String, AttributeValue> orderedEvent = Map.of(
                "registry_key", avS(record.tenantId() + "#" + record.pipelineId()),
                "registry_sort", avS("activation-v2:0000000000000000001"),
                "record_type", avS("ACTIVATION"),
                "tenant_id", avS(record.tenantId()),
                "pipeline_id", avS(record.pipelineId()),
                "release_version", avS(record.releaseVersion()),
                "activation_id", avS("act-1"),
                "activation_sequence", avN(1L),
                "activated_at_epoch_ms", avN(2000L));
            when(client.getItem(any(GetItemRequest.class))).thenAnswer(invocation -> {
                GetItemRequest request = invocation.getArgument(0);
                String sort = request.key().get("registry_sort").s();
                if ("activation-head:v1".equals(sort)) {
                    return GetItemResponse.builder().item(activeHead).build();
                }
                if ("activation-v2:0000000000000000001".equals(sort)) {
                    return GetItemResponse.builder().item(orderedEvent).build();
                }
                if (sort.startsWith("release:")) {
                    return GetItemResponse.builder().item(dynamoReleaseItem(record)).build();
                }
                return GetItemResponse.builder().item(Map.of()).build();
            });
            when(client.query(any(QueryRequest.class))).thenReturn(QueryResponse.builder().items(List.of()).build());
            var failure = software.amazon.awssdk.services.dynamodb.model.TransactionCanceledException.builder()
                .cancellationReasons(
                    software.amazon.awssdk.services.dynamodb.model.CancellationReason.builder().code("None").build(),
                    software.amazon.awssdk.services.dynamodb.model.CancellationReason.builder()
                        .code(reason.equals("Persistent") ? "TransactionConflict" : reason).build())
                .build();
            var expected = new CurrentActivationObservation(1, record.tenantId(), record.pipelineId(),
                CurrentActivationObservation.State.IDENTIFIED, java.util.Optional.of(new CurrentActivationEvent(
                    "act-1", record.contractVersion(), record.releaseVersion(),
                    PipelineReleaseEvidence.from(record), 2000L)));
            var command = new DeactivationOperationCommand("deact-1", record.tenantId(), record.pipelineId(), 3000L);
            if (reason.equals("Persistent")) {
                when(client.transactWriteItems(any(TransactWriteItemsRequest.class))).thenThrow(failure);
                var exhausted = assertThrows(IllegalStateException.class,
                    () -> registry.deactivateOnceIfCurrent(command, expected).await().indefinitely());
                assertEquals("Activation head remained contended; no effect inferred", exhausted.getMessage());
                verify(client, times(32)).transactWriteItems(any(TransactWriteItemsRequest.class));
            } else {
                when(client.transactWriteItems(any(TransactWriteItemsRequest.class))).thenThrow(failure)
                    .thenReturn(TransactWriteItemsResponse.builder().build());
                var receipt = registry.deactivateOnceIfCurrent(command, expected).await().indefinitely();
                assertEquals("act-1", receipt.deactivatedActivationId());
                verify(client, times(2)).transactWriteItems(any(TransactWriteItemsRequest.class));
            }
        }
    }

    private PipelineReleaseRecord releaseRecord() {
        PipelineContractDescriptor contract = contract();
        PipelineReleaseDescriptor descriptor = descriptor("/tmp/restaurant.jar", "sha256:artifact", contract);
        return new PipelineReleaseRecord(
            "tenant-1",
            "org.example.restaurant",
            "sha256:contract",
            "sha256:contract",
            PipelineReleaseStatus.REGISTERED,
            descriptor,
            "restaurant",
            "sha256:artifact",
            Path.of("/tmp/restaurant.jar").toUri().toString(),
            100L,
            "artifact",
            contract,
            1000L,
            1000L,
            0L);
    }

    private PipelineOrchestratorConfig dynamoConfig() {
        PipelineOrchestratorConfig config = mock(PipelineOrchestratorConfig.class);
        PipelineOrchestratorConfig.DynamoConfig dynamo = mock(PipelineOrchestratorConfig.DynamoConfig.class);
        when(config.dynamo()).thenReturn(dynamo);
        when(dynamo.releaseTable()).thenReturn("tpf_release_registry");
        when(dynamo.region()).thenReturn(java.util.Optional.empty());
        when(dynamo.endpointOverride()).thenReturn(java.util.Optional.empty());
        return config;
    }

    private Map<String, AttributeValue> dynamoReleaseItem(PipelineReleaseRecord record) {
        return Map.ofEntries(
            Map.entry("registry_key", avS(record.tenantId() + "#" + record.pipelineId())),
            Map.entry("registry_sort", avS("release:" + record.releaseVersion())),
            Map.entry("record_type", avS("RELEASE")),
            Map.entry("tenant_id", avS(record.tenantId())),
            Map.entry("pipeline_id", avS(record.pipelineId())),
            Map.entry("contract_version", avS(record.contractVersion())),
            Map.entry("release_version", avS(record.releaseVersion())),
            Map.entry("primary_artifact_id", avS(record.primaryArtifactId())),
            Map.entry("primary_artifact_digest", avS(record.primaryArtifactDigest())),
            Map.entry("primary_artifact_uri", avS(record.primaryArtifactUri())),
            Map.entry("primary_artifact_size_bytes", avN(record.primaryArtifactSizeBytes())),
            Map.entry("primary_artifact_checksum", avS(record.primaryArtifactChecksum())),
            Map.entry("descriptor_json", avS(writeJson(record.descriptor()))),
            Map.entry("contract_json", avS(writeJson(record.contract()))),
            Map.entry("created_at_epoch_ms", avN(record.createdAtEpochMs())),
            Map.entry("updated_at_epoch_ms", avN(record.updatedAtEpochMs())),
            Map.entry("activated_at_epoch_ms", avN(record.activatedAtEpochMs())));
    }

    private Map<String, AttributeValue> legacyDynamoReleaseItem(PipelineReleaseRecord record) {
        Map<String, AttributeValue> item = new HashMap<>(dynamoReleaseItem(record));
        item.remove("primary_artifact_uri");
        item.put("primary_artifact_path", avS(record.primaryArtifactUri()));
        return item;
    }

    private Map<String, AttributeValue> dynamoActivationItem(PipelineReleaseRecord record, long activatedAtEpochMs) {
        return Map.ofEntries(
            Map.entry("registry_key", avS(record.tenantId() + "#" + record.pipelineId())),
            Map.entry("registry_sort", avS("activation:0000000000000004000:" + record.releaseVersion())),
            Map.entry("record_type", avS("ACTIVATION")),
            Map.entry("tenant_id", avS(record.tenantId())),
            Map.entry("pipeline_id", avS(record.pipelineId())),
            Map.entry("release_version", avS(record.releaseVersion())),
            Map.entry("activated_at_epoch_ms", avN(activatedAtEpochMs)));
    }

    private AttributeValue avS(String value) {
        return AttributeValue.builder().s(value).build();
    }

    private AttributeValue avN(long value) {
        return AttributeValue.builder().n(Long.toString(value)).build();
    }

    private String writeJson(Object value) {
        try {
            return PipelineJson.mapper().writeValueAsString(value);
        } catch (Exception e) {
            throw new IllegalStateException("Failed serializing test value", e);
        }
    }

    private PipelineReleaseDescriptor descriptor(String uri, String digest, PipelineContractDescriptor contract) {
        return new PipelineReleaseDescriptor(
            PipelineReleaseDescriptor.CURRENT_SCHEMA_VERSION,
            contract.pipelineId(),
            contract.contractVersion(),
            contract.contractVersion(),
            "restaurant",
            List.of(new PipelineReleaseArtifactDescriptor(
                "restaurant",
                "jar",
                uri,
                digest,
                List.of("Validate"),
                List.of("local", "rest", "grpc", "sqs"))));
    }

    private PipelineContractDescriptor contract() {
        return new PipelineContractDescriptor(
            PipelineContractDescriptor.CURRENT_SCHEMA_VERSION,
            "org.example.restaurant",
            "sha256:contract",
            "contract",
            "COMPUTE",
            "REST",
            "monolith-svc",
            false,
            "monolith",
            List.of(new PipelineBundleStepDescriptor(
                0,
                "Validate",
                "service",
                "ONE_TO_ONE",
                String.class.getName(),
                "Output",
                "Runtime",
                "Client",
                null)),
            PipelineBundleCapabilities.defaults());
    }
}
