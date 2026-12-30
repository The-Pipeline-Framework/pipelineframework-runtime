package org.pipelineframework.orchestrator;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.time.Duration;
import java.util.Arrays;
import java.util.Base64;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;

import com.google.protobuf.DescriptorProtos;
import com.google.protobuf.Message;
import com.google.protobuf.Timestamp;
import jakarta.enterprise.inject.Instance;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.pipelineframework.cache.ProtobufMessageParser;
import org.pipelineframework.config.pipeline.PipelineJson;
import org.pipelineframework.context.PipelineContext;
import org.pipelineframework.awaitable.AwaitUnitOccurrence;
import software.amazon.awssdk.services.dynamodb.DynamoDbClient;
import software.amazon.awssdk.services.dynamodb.model.AttributeValue;
import software.amazon.awssdk.services.dynamodb.model.BatchGetItemRequest;
import software.amazon.awssdk.services.dynamodb.model.BatchGetItemResponse;
import software.amazon.awssdk.services.dynamodb.model.ConditionalCheckFailedException;
import software.amazon.awssdk.services.dynamodb.model.GetItemRequest;
import software.amazon.awssdk.services.dynamodb.model.GetItemResponse;
import software.amazon.awssdk.services.dynamodb.model.PutItemRequest;
import software.amazon.awssdk.services.dynamodb.model.TransactWriteItemsRequest;
import software.amazon.awssdk.services.dynamodb.model.TransactWriteItemsResponse;
import software.amazon.awssdk.services.dynamodb.model.UpdateItemRequest;
import software.amazon.awssdk.services.dynamodb.model.UpdateItemResponse;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.Mockito.*;

class DynamoExecutionStateStoreTest {
    @Test
    void expiredKeyReadCannotDeleteAReplacementAdmission() {
        var client = mock(DynamoDbClient.class);
        var store = new DynamoExecutionStateStore(client, mockConfig("tpf_execution", "tpf_execution_key"));
        var current = new java.util.concurrent.atomic.AtomicReference<>("expired");
        when(client.getItem(any(GetItemRequest.class))).thenAnswer(call -> {
            GetItemRequest request = call.getArgument(0);
            assertTrue(request.consistentRead());
            if (request.tableName().equals("tpf_execution_key"))
                return GetItemResponse.builder().item(executionKeyItem(request.key(), current.get())).build();
            String id = request.key().get("execution_id").s();
            if (id.equals("expired")) current.set("replacement"); // A concurrent submit replaces the observed key.
            return GetItemResponse.builder().item(executionItem("tenant", id, "client-key",
                    id.equals("expired") ? 1 : System.currentTimeMillis() / 1000 + 3600)).build();
        });
        when(client.deleteItem(any(software.amazon.awssdk.services.dynamodb.model.DeleteItemRequest.class)))
                .thenAnswer(call -> {
                    software.amazon.awssdk.services.dynamodb.model.DeleteItemRequest request = call.getArgument(0);
                    if (request.tableName().equals("tpf_execution_key")) current.set("deleted");
                    return software.amazon.awssdk.services.dynamodb.model.DeleteItemResponse.builder().build();
                });

        assertTrue(store.getExecutionByKey("tenant", "client-key").await().indefinitely().isEmpty());
        assertEquals("replacement", current.get(), "An observation must preserve the concurrent replacement key");
        assertEquals("replacement", store.getExecutionByKey("tenant", "client-key").await().indefinitely()
                .orElseThrow().executionId());
        verify(client, never()).deleteItem(any(software.amazon.awssdk.services.dynamodb.model.DeleteItemRequest.class));
        verify(client, never()).transactWriteItems(any(TransactWriteItemsRequest.class));
    }

    @Test
    void cancelExecutionUsesConditionalOptimisticLockAndFencesStaleTransitions() {
        var client = mock(DynamoDbClient.class);
        var store = new DynamoExecutionStateStore(client, mockConfig("tpf_execution", "tpf_execution_key"));
        long now = 1_700_000_000_000L;
        Map<String, AttributeValue> runningItem = new HashMap<>(executionItem("tenant-1", "exec-1", "key-1", now / 1000 + 3600));
        runningItem.put("status", AttributeValue.builder().s(ExecutionStatus.RUNNING.name()).build());
        runningItem.put("version", AttributeValue.builder().n("3").build());

        Map<String, AttributeValue> cancelledItem = new HashMap<>(runningItem);
        cancelledItem.put("status", AttributeValue.builder().s(ExecutionStatus.CANCELLED.name()).build());
        cancelledItem.put("version", AttributeValue.builder().n("4").build());
        cancelledItem.put("error_code", AttributeValue.builder().s(ExecutionStatus.CANCELLED.name()).build());
        cancelledItem.put("error_message", AttributeValue.builder().s("operator cancel").build());
        cancelledItem.remove("lease_owner");
        cancelledItem.remove("lease_expires_epoch_ms");
        cancelledItem.remove("next_due_epoch_ms");

        when(client.getItem(any(GetItemRequest.class)))
            .thenReturn(GetItemResponse.builder().item(runningItem).build())
            .thenReturn(GetItemResponse.builder().item(runningItem).build());
        when(client.updateItem(any(UpdateItemRequest.class)))
            .thenReturn(UpdateItemResponse.builder().attributes(cancelledItem).build())
            .thenThrow(ConditionalCheckFailedException.builder().message("version changed").build());

        ExecutionRecord<Object, Object> cancelled = store.cancelExecution(
            "tenant-1", "exec-1", 3L, "operator cancel", now).await().indefinitely().orElseThrow();
        assertEquals(ExecutionStatus.CANCELLED, cancelled.status());
        assertEquals(4L, cancelled.version());
        assertEquals("CANCELLED", cancelled.errorCode());
        assertEquals("operator cancel", cancelled.errorMessage());

        ArgumentCaptor<UpdateItemRequest> captor = ArgumentCaptor.forClass(UpdateItemRequest.class);
        verify(client).updateItem(captor.capture());
        UpdateItemRequest request = captor.getValue();
        assertTrue(request.conditionExpression().contains("attribute_exists(tenant_id)"));
        assertTrue(request.conditionExpression().contains("attribute_exists(execution_id)"));
        assertTrue(request.conditionExpression().contains("#version = :expectedVersion"));
        assertTrue(request.conditionExpression().contains("#status IN (:queued, :running, :waitingExternal, :waitRetry)"));
        assertTrue(request.updateExpression().contains("#status = :cancelled"));
        assertTrue(request.updateExpression().contains("#version = :nextVersion"));
        assertTrue(request.updateExpression().contains("REMOVE #leaseOwner, #leaseExpires, #nextDue"));
        assertEquals("3", request.expressionAttributeValues().get(":expectedVersion").n());
        assertEquals("4", request.expressionAttributeValues().get(":nextVersion").n());
        assertEquals("CANCELLED", request.expressionAttributeValues().get(":cancelled").s());
        assertEquals("CANCELLED", request.expressionAttributeValues().get(":errorCode").s());
        assertEquals("operator cancel", request.expressionAttributeValues().get(":reason").s());

        // Stale worker transition or second conditional update fails closed with empty Optional.
        assertTrue(store.cancelExecution("tenant-1", "exec-1", 3L, "operator cancel", now + 1)
            .await().indefinitely().isEmpty());
    }

    @Test
    void cancelWaitingExternalWritesAwaitUnitReleaseAcknowledgementAtomically() {
        var client = mock(DynamoDbClient.class);
        var store = new DynamoExecutionStateStore(client, mockConfig("tpf_execution", "tpf_execution_key"));
        long now = 1_700_000_000_000L;
        Map<String, AttributeValue> waitingItem = new HashMap<>(executionItem("tenant-1", "exec-await", "key-await", now / 1000 + 3600));
        waitingItem.put("status", AttributeValue.builder().s(ExecutionStatus.WAITING_EXTERNAL.name()).build());
        waitingItem.put("version", AttributeValue.builder().n("2").build());
        waitingItem.put("await_unit_id", AttributeValue.builder().s("unit-1").build());

        Map<String, AttributeValue> cancelledItem = new HashMap<>(waitingItem);
        cancelledItem.put("status", AttributeValue.builder().s(ExecutionStatus.CANCELLED.name()).build());
        cancelledItem.put("version", AttributeValue.builder().n("3").build());
        cancelledItem.put("error_code", AttributeValue.builder().s(ExecutionStatus.CANCELLED.name()).build());
        cancelledItem.put("error_message", AttributeValue.builder().s("abort wait").build());

        when(client.getItem(any(GetItemRequest.class))).thenAnswer(call -> {
            GetItemRequest req = call.getArgument(0);
            if ("tpf_execution".equals(req.tableName())) {
                return GetItemResponse.builder().item(waitingItem).build();
            }
            return GetItemResponse.builder().item(Map.of()).build();
        });
        when(client.transactWriteItems(any(TransactWriteItemsRequest.class)))
            .thenReturn(software.amazon.awssdk.services.dynamodb.model.TransactWriteItemsResponse.builder().build());
        // After commitAwaitRelease, DynamoExecutionStateStore reloads the updated execution item.
        when(client.getItem(argThat((GetItemRequest req) -> req != null && "tpf_execution".equals(req.tableName()))))
            .thenReturn(GetItemResponse.builder().item(waitingItem).build())
            .thenReturn(GetItemResponse.builder().item(cancelledItem).build());

        ExecutionRecord<Object, Object> cancelled = store.cancelExecution(
            "tenant-1", "exec-await", 2L, "abort wait", now).await().indefinitely().orElseThrow();
        assertEquals(ExecutionStatus.CANCELLED, cancelled.status());
        assertEquals(3L, cancelled.version());
        verify(client).transactWriteItems(any(TransactWriteItemsRequest.class));
        verify(client, never()).updateItem(any(UpdateItemRequest.class));
    }

    @Test
    void orphanKeyReadRemainsAbsentWithoutCleanupWrites() {
        var client = mock(DynamoDbClient.class);
        var store = new DynamoExecutionStateStore(client, mockConfig("tpf_execution", "tpf_execution_key"));
        when(client.getItem(any(GetItemRequest.class))).thenAnswer(call -> {
            GetItemRequest request = call.getArgument(0);
            if (request.tableName().equals("tpf_execution_key"))
                return GetItemResponse.builder().item(executionKeyItem(request.key(), "missing")).build();
            return GetItemResponse.builder().item(request.key().get("execution_id").s().equals("missing")
                    ? Map.of() : executionItem("tenant", "expired", "client-key", 1)).build();
        });

        assertTrue(store.getExecutionByKey("tenant", "client-key").await().indefinitely().isEmpty());
        verify(client, never()).deleteItem(any(software.amazon.awssdk.services.dynamodb.model.DeleteItemRequest.class));
        verify(client, never()).transactWriteItems(any(TransactWriteItemsRequest.class));
    }

    @Test
    void executionCreationPersistsDispatchPinAndFreshReaderRejectsPartialPin() {
        var client = mock(DynamoDbClient.class);
        var config = mockConfig("tpf_execution", "tpf_execution_key");
        when(client.getItem(any(GetItemRequest.class))).thenReturn(GetItemResponse.builder().build());
        when(client.transactWriteItems(any(TransactWriteItemsRequest.class)))
            .thenReturn(TransactWriteItemsResponse.builder().build());
        var created = new DynamoExecutionStateStore(client, config).createOrGetExecution(
            ExecutionDispatchPinPersistenceTest.command("persisted-pin", ExecutionDispatchPinPersistenceTest.PIN))
            .await().indefinitely().record();
        assertEquals(Optional.of(ExecutionDispatchPinPersistenceTest.PIN), created.dispatchPin());
        var writes = ArgumentCaptor.forClass(TransactWriteItemsRequest.class);
        verify(client).transactWriteItems(writes.capture());
        var persisted = new HashMap<>(writes.getValue().transactItems().stream().filter(item -> item.put() != null)
            .map(item -> item.put()).filter(put -> "tpf_execution".equals(put.tableName())).findFirst().orElseThrow().item());
        assertEquals("entry-original", persisted.get("dispatch_entry_id").s());
        assertEquals("deployment-original", persisted.get("dispatch_deployment_operation_id").s());
        when(client.getItem(any(GetItemRequest.class))).thenAnswer(ignored -> GetItemResponse.builder().item(persisted).build());
        assertEquals(created.dispatchPin(), new DynamoExecutionStateStore(client, config)
            .getExecution("tenant", created.executionId()).await().indefinitely().orElseThrow().dispatchPin());
        persisted.remove("dispatch_deployment_operation_id");
        assertThrows(IllegalStateException.class, () -> new DynamoExecutionStateStore(client, config)
            .getExecution("tenant", created.executionId()).await().indefinitely());
        persisted.remove("dispatch_entry_id");
        assertTrue(new DynamoExecutionStateStore(client, config).getExecution("tenant", created.executionId())
            .await().indefinitely().orElseThrow().dispatchPin().isEmpty());
    }


    @Test
    void terminalSingleCommitUsesRealPinnedCodecAtUnchangedCursorAndRestoresRemoteResults() {
        DynamoDbClient client = mock(DynamoDbClient.class);
        DynamoExecutionStateStore store = new DynamoExecutionStateStore(client, mockConfig("tpf_execution", "tpf_execution_key"));
        var registry = new org.pipelineframework.orchestrator.release.InMemoryPipelineReleaseRegistry();
        var contract = new org.pipelineframework.orchestrator.release.PipelineContractDescriptor(2, "org.example.pipeline", "3",
            "sha256:contract", null, null, null, false, null, List.of(
                new PipelineBundleStepDescriptor(0, "input", "object", "ONE_TO_ONE", PaymentRecord.class.getName(), PaymentStatus.class.getName(), null, null, null),
                new PipelineBundleStepDescriptor(1, "terminal", "object", "ONE_TO_ONE", PaymentStatus.class.getName(), PaymentOutput.class.getName(), null, null, null)),
            PipelineBundleCapabilities.defaults(), Map.of(
                "PaymentRecord", Map.of("runtimeClass", PaymentRecord.class.getName(), "definitionFingerprint", "record-fingerprint"),
                "PaymentStatus", Map.of("runtimeClass", PaymentStatus.class.getName(), "definitionFingerprint", "status-fingerprint"),
                "PaymentOutput", Map.of("runtimeClass", PaymentOutput.class.getName(), "definitionFingerprint", "output-fingerprint")), "catalog");
        var artifact = new org.pipelineframework.orchestrator.release.PipelineReleaseArtifactDescriptor("archive", "application-archive",
            "file:///external-fixture/application.jar", "sha256:" + "a".repeat(64), List.of("input", "terminal"), List.of("local"));
        var descriptor = new org.pipelineframework.orchestrator.release.PipelineReleaseDescriptor(1, "org.example.pipeline", "sha256:contract",
            "sha256:release", "archive", List.of(artifact));
        registry.register(new org.pipelineframework.orchestrator.release.PipelineReleaseRecord("tenant-a", "org.example.pipeline", "sha256:contract",
            "sha256:release", org.pipelineframework.orchestrator.release.PipelineReleaseStatus.REGISTERED, descriptor, "archive", artifact.digest(),
            artifact.uri(), 1, artifact.digest(), contract, 1, 1, 0)).await().indefinitely();
        ExecutionDurablePayloadResolver payloads = new ExecutionDurablePayloadResolver();
        payloads.releaseRegistry = registry;
        payloads.codec = new JsonDurablePayloadCodec();
        store.durablePayloadResolver = payloads;
        long now = 10_000;
        long ttl = System.currentTimeMillis() / 1000 + 3600;
        var persisted = new java.util.concurrent.atomic.AtomicReference<Map<String, AttributeValue>>(new HashMap<>(
            executionItem("tenant-a", "exec-terminal", "key-terminal", ttl, ExecutionStatus.RUNNING)));
        persisted.get().put("current_step_index", AttributeValue.builder().n("1").build());
        when(client.getItem(any(GetItemRequest.class))).thenAnswer(ignored -> GetItemResponse.builder().item(persisted.get()).build());
        when(client.updateItem(any(UpdateItemRequest.class))).thenAnswer(invocation -> {
            UpdateItemRequest request = invocation.getArgument(0);
            Map<String, AttributeValue> completed = new HashMap<>(persisted.get());
            completed.put("status", request.expressionAttributeValues().get(":succeeded"));
            completed.put("version", AttributeValue.builder().n("1").build());
            completed.put("result_payload_json", request.expressionAttributeValues().get(":result"));
            persisted.set(completed);
            return UpdateItemResponse.builder().attributes(completed).build();
        });
        PaymentOutput output = new PaymentOutput("payment-1", "approved");
        SerializedTransitionPayload remote = store.transitionPayloadCodec.encode(output);
        ExecutionRecord<Object, Object> completed = store.markSucceeded("tenant-a", "exec-terminal", 0, "terminal-key", List.of(remote), now)
            .await().indefinitely().orElseThrow();
        assertEquals(ExecutionStatus.SUCCEEDED, completed.status());
        assertEquals(1, completed.currentStepIndex());
        assertEquals(1, completed.version());
        assertEquals(List.of(output), completed.resultPayload());
        assertEquals(List.of(output), store.getExecution("tenant-a", "exec-terminal").await().indefinitely().orElseThrow().resultPayload());
        ArgumentCaptor<UpdateItemRequest> update = ArgumentCaptor.forClass(UpdateItemRequest.class);
        verify(client, times(1)).updateItem(update.capture());
        assertTrue(update.getValue().conditionExpression().contains("#version = :expected"));
        assertEquals("0", update.getValue().expressionAttributeValues().get(":expected").n());
        assertFalse(update.getValue().updateExpression().contains("#currentStep"));
        assertTrue(update.getValue().expressionAttributeValues().get(":result").s().contains("\"canonicalTypeId\":\"List<PaymentOutput>\""));
    }

    @Test
    void writesAndRestoresAsyncPipelineContextWithTheExecutionInput() {
        DynamoDbClient client = mock(DynamoDbClient.class);
        DynamoExecutionStateStore store = new DynamoExecutionStateStore(
            client, mockConfig("tpf_execution", "tpf_execution_key"));
        long now = System.currentTimeMillis();
        long ttl = now / 1000 + 3600;
        ExecutionInputSnapshot input = new ExecutionInputSnapshot(
            ExecutionInputShape.UNI,
            new PaymentRecord("payment-1"),
            PipelineContext.fromHeaders("release-17", "true", "require-cache"));
        when(client.getItem(any(GetItemRequest.class))).thenReturn(GetItemResponse.builder().build());

        store.createOrGetExecution(new ExecutionCreateCommand(
            "tenant-a", "context-key", input, ExecutionResultShape.SINGLE, now, ttl)).await().indefinitely();

        ArgumentCaptor<TransactWriteItemsRequest> created = ArgumentCaptor.forClass(TransactWriteItemsRequest.class);
        verify(client).transactWriteItems(created.capture());
        Map<String, AttributeValue> createdItem = created.getValue().transactItems().getFirst().put().item();
        assertEquals("release-17", createdItem.get("input_pipeline_version").s());
        assertEquals("true", createdItem.get("input_pipeline_replay_mode").s());
        assertEquals("require-cache", createdItem.get("input_pipeline_cache_policy").s());
        assertEquals(createdItem.get("input_payload_json"), createdItem.get("initial_input_payload_json"));
        assertEquals(createdItem.get("input_shape"), createdItem.get("initial_input_shape"));
        assertEquals(createdItem.get("input_pipeline_version"), createdItem.get("initial_input_pipeline_version"));
        assertEquals(createdItem.get("input_pipeline_replay_mode"), createdItem.get("initial_input_pipeline_replay_mode"));
        assertEquals(createdItem.get("input_pipeline_cache_policy"), createdItem.get("initial_input_pipeline_cache_policy"));

        Map<String, AttributeValue> persisted = new HashMap<>(executionItem(
            "tenant-a", "execution-context", "context-key", ttl, ExecutionStatus.RUNNING));
        persisted.put("input_payload_json", createdItem.get("input_payload_json"));
        persisted.put("input_payload_type_id", createdItem.get("input_payload_type_id"));
        persisted.put("input_payload_encoding", createdItem.get("input_payload_encoding"));
        persisted.put("input_shape", createdItem.get("input_shape"));
        persisted.put("input_pipeline_version", createdItem.get("input_pipeline_version"));
        persisted.put("input_pipeline_replay_mode", createdItem.get("input_pipeline_replay_mode"));
        persisted.put("input_pipeline_cache_policy", createdItem.get("input_pipeline_cache_policy"));
        when(client.getItem(any(GetItemRequest.class)))
            .thenReturn(GetItemResponse.builder().item(persisted).build());

        ExecutionInputSnapshot restored = assertInstanceOf(
            ExecutionInputSnapshot.class,
            store.getExecution("tenant-a", "execution-context").await().indefinitely().orElseThrow().inputPayload());
        assertEquals(input.payload(), restored.payload());
        assertEquals(input.pipelineContext(), restored.pipelineContext());
    }

    @Test
    void writesAndRestoresTypedExecutionInputAndMaterializedChildResults() {
        DynamoDbClient client = mock(DynamoDbClient.class);
        PipelineOrchestratorConfig config = mockConfig("tpf_execution", "tpf_execution_key");
        DynamoExecutionStateStore store = new DynamoExecutionStateStore(client, config);
        ExecutionDurablePayloadResolver payloads = mock(ExecutionDurablePayloadResolver.class);
        store.durablePayloadResolver = payloads;
        String typedInput = typed("PaymentRecord");
        String typedChildren = typed("List<PaymentOutput>");
        PaymentRecord input = new PaymentRecord("payment-1");
        List<PaymentOutput> outputs = List.of(new PaymentOutput("payment-1", "approved"));
        long now = System.currentTimeMillis();
        long ttl = now / 1000 + 3600;
        when(client.getItem(any(GetItemRequest.class))).thenReturn(GetItemResponse.builder().build());
        when(payloads.supportsTypedPayloads(any())).thenReturn(true);
        when(payloads.encode(any(), eq(ExecutionDurablePayloadResolver.Slot.INPUT), eq(input))).thenReturn(typedInput);

        store.createOrGetExecution(new ExecutionCreateCommand(
            "tenant-a", "key-typed", "org.example.pipeline", "sha256:contract", "sha256:release", input,
            ExecutionResultShape.SINGLE, now, ttl)).await().indefinitely();

        ArgumentCaptor<TransactWriteItemsRequest> created = ArgumentCaptor.forClass(TransactWriteItemsRequest.class);
        verify(client).transactWriteItems(created.capture());
        assertEquals(typedInput, created.getValue().transactItems().getFirst().put().item().get("input_payload_json").s());

        Map<String, AttributeValue> inputRecord = new java.util.HashMap<>(executionItem(
            "tenant-a", "exec-typed", "key-typed", ttl, ExecutionStatus.RUNNING));
        inputRecord.put("input_payload_json", AttributeValue.builder().s(typedInput).build());
        inputRecord.put("input_payload_type_id", AttributeValue.builder().s("typed-durable").build());
        inputRecord.put("input_payload_encoding", AttributeValue.builder().s("application/tpf-canonical+json").build());
        when(client.getItem(any(GetItemRequest.class))).thenReturn(GetItemResponse.builder().item(inputRecord).build());
        when(payloads.decode(any(), eq(ExecutionDurablePayloadResolver.Slot.INPUT), eq(typedInput))).thenReturn(input);
        assertEquals(input, store.getExecution("tenant-a", "exec-typed").await().indefinitely().orElseThrow().inputPayload());

        Map<String, AttributeValue> persisted = new java.util.HashMap<>(executionItem(
            "tenant-a", "exec-typed", "key-typed", ttl, ExecutionStatus.RUNNING));
        persisted.put("current_step_index", AttributeValue.builder().n("1").build());
        Map<String, AttributeValue> completed = new java.util.HashMap<>(persisted);
        completed.put("status", AttributeValue.builder().s(ExecutionStatus.SUCCEEDED.name()).build());
        completed.put("result_payload_json", AttributeValue.builder().s(typedChildren).build());
        when(client.getItem(any(GetItemRequest.class))).thenReturn(GetItemResponse.builder().item(persisted).build());
        when(client.updateItem(any(UpdateItemRequest.class))).thenReturn(UpdateItemResponse.builder().attributes(completed).build());
        when(payloads.encode(any(), eq(ExecutionDurablePayloadResolver.Slot.RESULT), eq(outputs))).thenReturn(typedChildren);
        when(payloads.decodeResultItems(any(), eq(typedChildren))).thenReturn(outputs);

        Optional<ExecutionRecord<Object, Object>> restored = store.markSucceeded(
            "tenant-a", "exec-typed", 0L, "typed-transition", outputs, now).await().indefinitely();

        assertEquals(outputs, restored.orElseThrow().resultPayload());
        assertInstanceOf(PaymentOutput.class, ((List<?>) restored.orElseThrow().resultPayload()).getFirst());
        ArgumentCaptor<UpdateItemRequest> update = ArgumentCaptor.forClass(UpdateItemRequest.class);
        verify(client).updateItem(update.capture());
        assertEquals(typedChildren, update.getValue().expressionAttributeValues().get(":result").s());
        verify(payloads).decodeResultItems(any(), eq(typedChildren));
    }

    @Test
    void readsTheRetainedTypedInitialInputAfterTheExecutionCursorMoves() {
        DynamoDbClient client = mock(DynamoDbClient.class);
        var store = new DynamoExecutionStateStore(client, mockConfig("tpf_execution", "tpf_execution_key"));
        store.durablePayloadResolver = mock(ExecutionDurablePayloadResolver.class);
        String initialJson = typed("PaymentRecord");
        var initial = new PaymentRecord("initial");
        long ttl = System.currentTimeMillis() / 1000 + 3600;
        var persisted = new HashMap<>(executionItem("tenant-a", "execution", "key", ttl, ExecutionStatus.RUNNING));
        persisted.put("current_step_index", AttributeValue.builder().n("1").build());
        persisted.put("input_shape", AttributeValue.builder().s("UNI").build());
        persisted.put("input_payload_json", AttributeValue.builder().s("\"continuation\"").build());
        persisted.put("input_payload_type_id", AttributeValue.builder().s("java.lang.String").build());
        persisted.put("input_payload_encoding", AttributeValue.builder().s(JsonTransitionPayloadCodec.ENCODING).build());
        persisted.put("initial_input_shape", AttributeValue.builder().s("UNI").build());
        persisted.put("initial_input_payload_json", AttributeValue.builder().s(initialJson).build());
        persisted.put("initial_input_payload_type_id", AttributeValue.builder().s("typed-durable").build());
        persisted.put("initial_input_payload_encoding", AttributeValue.builder().s("application/tpf-canonical+json").build());
        when(client.getItem(any(GetItemRequest.class))).thenReturn(GetItemResponse.builder().item(persisted).build());
        when(store.durablePayloadResolver.decode(argThat(execution -> execution.currentStepIndex() == 0),
            eq(ExecutionDurablePayloadResolver.Slot.INPUT), eq(initialJson))).thenReturn(initial);

        var execution = store.getExecution("tenant-a", "execution").await().indefinitely().orElseThrow();
        assertEquals(1, execution.currentStepIndex());
        assertEquals("continuation", assertInstanceOf(ExecutionInputSnapshot.class, execution.inputPayload()).payload());
        var retained = assertInstanceOf(ExecutionInputSnapshot.class,
            store.getInitialExecutionInput(execution).await().indefinitely().orElseThrow());
        assertEquals(initial, retained.payload());
    }

    @Test
    void decodesRemoteTransitionResultsBeforeTypedDurablePersistence() {
        DynamoDbClient client = mock(DynamoDbClient.class);
        DynamoExecutionStateStore store = new DynamoExecutionStateStore(
            client, mockConfig("tpf_execution", "tpf_execution_key"));
        ExecutionDurablePayloadResolver payloads = mock(ExecutionDurablePayloadResolver.class);
        store.durablePayloadResolver = payloads;
        long now = System.currentTimeMillis();
        long ttl = now / 1000 + 3600;
        PaymentOutput output = new PaymentOutput("payment-1", "approved");
        SerializedTransitionPayload remoteOutput = store.transitionPayloadCodec.encode(output);
        List<PaymentOutput> canonicalOutputs = List.of(output);
        String typedResult = typed("List<PaymentOutput>");

        Map<String, AttributeValue> running = new java.util.HashMap<>(executionItem(
            "tenant-a", "exec-remote-result", "key-remote-result", ttl, ExecutionStatus.RUNNING));
        Map<String, AttributeValue> completed = new java.util.HashMap<>(running);
        completed.put("status", AttributeValue.builder().s(ExecutionStatus.SUCCEEDED.name()).build());
        completed.put("result_payload_json", AttributeValue.builder().s(typedResult).build());
        when(client.getItem(any(GetItemRequest.class))).thenReturn(GetItemResponse.builder().item(running).build());
        when(client.updateItem(any(UpdateItemRequest.class)))
            .thenReturn(UpdateItemResponse.builder().attributes(completed).build());
        when(payloads.supportsTypedPayloads(any())).thenReturn(true);
        when(payloads.encode(any(), eq(ExecutionDurablePayloadResolver.Slot.RESULT), eq(canonicalOutputs)))
            .thenReturn(typedResult);
        when(payloads.decodeResultItems(any(), eq(typedResult)))
            .thenReturn(canonicalOutputs);

        Optional<ExecutionRecord<Object, Object>> restored = store.markSucceeded(
            "tenant-a", "exec-remote-result", 0L, "remote-transition", List.of(remoteOutput), now)
            .await().indefinitely();

        assertEquals(canonicalOutputs, restored.orElseThrow().resultPayload());
        verify(payloads).encode(any(), eq(ExecutionDurablePayloadResolver.Slot.RESULT), eq(canonicalOutputs));
    }

    @Test
    void writesAnAwaitItemChildInputUsingItsContinuationContract() {
        DynamoDbClient client = mock(DynamoDbClient.class);
        DynamoExecutionStateStore store = new DynamoExecutionStateStore(client, mockConfig("tpf_execution", "tpf_execution_key"));
        ExecutionDurablePayloadResolver payloads = mock(ExecutionDurablePayloadResolver.class);
        store.durablePayloadResolver = payloads;
        PaymentStatus continuation = new PaymentStatus("payment-1", "approved");
        ExecutionInputSnapshot input = new ExecutionInputSnapshot(ExecutionInputShape.UNI, continuation);
        long now = System.currentTimeMillis();
        long ttl = now / 1000 + 3600;
        when(client.getItem(any(GetItemRequest.class))).thenReturn(GetItemResponse.builder().build());
        when(payloads.supportsTypedPayloads(any())).thenReturn(true);
        when(payloads.encode(any(), eq(PaymentStatus.class.getName()), eq(continuation)))
            .thenReturn(typed("PaymentStatus"));

        store.createOrGetExecution(new ExecutionCreateCommand(
            "tenant-a", "await-item-child", "org.example.pipeline", "sha256:contract", "sha256:release", input,
            ExecutionResultShape.MATERIALIZED_MULTI, Optional.of(PaymentStatus.class.getName()), 3, now, ttl)).await().indefinitely();

        ArgumentCaptor<TransactWriteItemsRequest> created = ArgumentCaptor.forClass(TransactWriteItemsRequest.class);
        verify(client).transactWriteItems(created.capture());
        Map<String, AttributeValue> item = created.getValue().transactItems().getFirst().put().item();
        assertEquals("3", item.get("current_step_index").n());
        assertEquals(typed("PaymentStatus"), item.get("input_payload_json").s());
        verify(payloads).encode(any(), eq(PaymentStatus.class.getName()), eq(continuation));
        verify(payloads, never()).encode(any(), eq(ExecutionDurablePayloadResolver.Slot.INPUT), eq(continuation));
    }

    @Test
    void writesLegacyAwaitItemContinuationWithLegacyPayloadMetadata() {
        DynamoDbClient client = mock(DynamoDbClient.class);
        DynamoExecutionStateStore store = new DynamoExecutionStateStore(client, mockConfig("tpf_execution", "tpf_execution_key"));
        long now = System.currentTimeMillis();
        long ttl = now / 1000 + 3600;
        PaymentStatus continuation = new PaymentStatus("payment-1", "approved");
        Map<String, AttributeValue> waiting = new HashMap<>(executionItem(
            "tenant-a", "legacy-await-child", "legacy-key", ttl, ExecutionStatus.WAITING_EXTERNAL));
        waiting.put("current_step_index", AttributeValue.builder().n("2").build());
        waiting.put("await_unit_id", AttributeValue.builder().s("await-unit").build());
        waiting.put("input_payload_json", AttributeValue.builder().s("\"previous\"").build());
        waiting.put("input_shape", AttributeValue.builder().s(ExecutionInputShape.RAW.name()).build());
        waiting.put("input_payload_type_id", AttributeValue.builder().s(String.class.getName()).build());
        waiting.put("input_payload_encoding", AttributeValue.builder().s(JsonTransitionPayloadCodec.ENCODING).build());
        var current = new java.util.concurrent.atomic.AtomicReference<Map<String, AttributeValue>>(waiting);
        when(client.getItem(any(GetItemRequest.class))).thenAnswer(invocation -> {
            GetItemRequest request = invocation.getArgument(0);
            return "tpf_await_completion_lifecycle".equals(request.tableName())
                ? GetItemResponse.builder().build()
                : GetItemResponse.builder().item(current.get()).build();
        });
        when(client.transactWriteItems(any(TransactWriteItemsRequest.class))).thenAnswer(invocation -> {
            TransactWriteItemsRequest transaction = invocation.getArgument(0);
            var request = transaction.transactItems().getFirst().update();
            Map<String, AttributeValue> values = request.expressionAttributeValues();
            Map<String, AttributeValue> updated = new HashMap<>(waiting);
            updated.put("status", values.get(":queued"));
            updated.put("version", AttributeValue.builder().n("1").build());
            updated.put("current_step_index", values.get(":step"));
            updated.put("input_payload_json", values.get(":inputPayload"));
            updated.put("input_payload_type_id", values.get(":inputPayloadTypeId"));
            updated.put("input_payload_encoding", values.get(":inputPayloadEncoding"));
            updated.put("input_shape", values.get(":inputShape"));
            updated.remove("await_unit_id");
            current.set(updated);
            return TransactWriteItemsResponse.builder().build();
        });

        Optional<ExecutionRecord<Object, Object>> released = store.markAwaitItemContinuationsCompleted(
            "tenant-a",
            "legacy-await-child",
            "await-unit",
            3,
            new ExecutionInputSnapshot(ExecutionInputShape.UNI, continuation),
            now).await().indefinitely();

        ExecutionRecord<Object, Object> record = released.orElseThrow();
        ExecutionInputSnapshot restored = assertInstanceOf(ExecutionInputSnapshot.class, record.inputPayload());
        assertEquals(continuation, restored.payload());
        ArgumentCaptor<TransactWriteItemsRequest> transactions = ArgumentCaptor.forClass(TransactWriteItemsRequest.class);
        verify(client).transactWriteItems(transactions.capture());
        var transaction = transactions.getValue();
        assertEquals(2, transaction.transactItems().size());
        var update = transaction.transactItems().getFirst().update();
        assertEquals(PaymentStatus.class.getName(), update.expressionAttributeValues().get(":inputPayloadTypeId").s());
        assertEquals(JsonTransitionPayloadCodec.ENCODING,
            update.expressionAttributeValues().get(":inputPayloadEncoding").s());
        var acknowledgement = transaction.transactItems().get(1).put();
        assertEquals("await-unit", acknowledgement.item().get("unit_id").s());
        assertEquals("CONTINUATION_QUEUED", acknowledgement.item().get("disposition").s());
    }

    @Test
    void qualifiedRecurrentAwaitReleaseRetainsTheInvocationScopeInItsAcknowledgement() {
        for (boolean itemized : java.util.List.of(false, true)) {
            var client = mock(DynamoDbClient.class);
            var store = new DynamoExecutionStateStore(client, mockConfig("tpf_execution", "tpf_execution_key"));
            long now = System.currentTimeMillis();
            var occurrence = new org.pipelineframework.awaitable.AwaitUnitOccurrence("tenant-a", "execution-a",
                "execution-a", "Review", 2, "initial-v1").withInvocationPath(
                    org.pipelineframework.invocation.PipelineInvocationContext.root(3).atStep(0).enterRecursive("$root", "Continue").atStep(1).path());
            var waiting = new HashMap<>(executionItem("tenant-a", "execution-a", "execution-key",
                now / 1000 + 3600, ExecutionStatus.WAITING_EXTERNAL));
            waiting.put("await_unit_id", AttributeValue.builder().s(occurrence.unitId()).build());
            waiting.put("current_step_index", AttributeValue.builder().n("2").build());
            waiting.put("await_occurrence_cause", AttributeValue.builder().s("initial-v1").build());
            var queued = new HashMap<>(waiting);
            queued.put("status", AttributeValue.builder().s(ExecutionStatus.QUEUED.name()).build());
            queued.put("version", AttributeValue.builder().n("1").build());
            queued.put("current_step_index", AttributeValue.builder().n("3").build());
            if (itemized) queued.remove("await_unit_id");
            var reads = new AtomicInteger();
            when(client.getItem(any(GetItemRequest.class))).thenAnswer(invocation -> {
                GetItemRequest request = invocation.getArgument(0);
                return "tpf_execution".equals(request.tableName())
                    ? GetItemResponse.builder().item(reads.getAndIncrement() == 0 ? waiting : queued).build()
                    : GetItemResponse.builder().build();
            });
            when(client.transactWriteItems(any(TransactWriteItemsRequest.class)))
                .thenReturn(TransactWriteItemsResponse.builder().build());
            var released = (itemized
                ? store.markAwaitItemContinuationsCompleted("tenant-a", "execution-a", occurrence.unitId(), 3,
                    "completed", now)
                : store.markAwaitCompleted("tenant-a", "execution-a", occurrence.unitId(), 3, now))
                .await().indefinitely().orElseThrow();
            assertEquals(occurrence.occurrenceCause(), released.awaitOccurrenceCause().orElseThrow());
            var transaction = ArgumentCaptor.forClass(TransactWriteItemsRequest.class);
            verify(client).transactWriteItems(transaction.capture());
            assertEquals(2, transaction.getValue().transactItems().size());
            assertEquals(occurrence.unitId(), transaction.getValue().transactItems().get(1).put().item().get("unit_id").s());
        }
    }

    @Test
    void markAwaitCompletedClearsRedriveIntent() {
        DynamoDbClient client = mock(DynamoDbClient.class);
        DynamoExecutionStateStore store = new DynamoExecutionStateStore(
            client, mockConfig("tpf_execution", "tpf_execution_key"));
        long now = System.currentTimeMillis();
        Map<String, AttributeValue> waiting = new HashMap<>(executionItem(
            "tenant-a", "execution-a", "execution-key", now / 1000 + 3600, ExecutionStatus.WAITING_EXTERNAL));
        waiting.put("await_unit_id", AttributeValue.builder().s("await-unit").build());
        Map<String, AttributeValue> queued = new HashMap<>(waiting);
        queued.put("status", AttributeValue.builder().s(ExecutionStatus.QUEUED.name()).build());
        queued.put("version", AttributeValue.builder().n("1").build());
        queued.put("current_step_index", AttributeValue.builder().n("3").build());
        queued.put("next_due_epoch_ms", AttributeValue.builder().n(Long.toString(now)).build());
        AtomicInteger executionReads = new AtomicInteger();
        when(client.getItem(any(GetItemRequest.class))).thenAnswer(invocation -> {
            GetItemRequest request = invocation.getArgument(0);
            if ("tpf_execution".equals(request.tableName())) {
                return GetItemResponse.builder().item(executionReads.getAndIncrement() == 0 ? waiting : queued).build();
            }
            return GetItemResponse.builder().build();
        });
        when(client.transactWriteItems(any(TransactWriteItemsRequest.class)))
            .thenReturn(TransactWriteItemsResponse.builder().build());

        var released = store.markAwaitCompleted(
            "tenant-a", "execution-a", "await-unit", 3, now)
            .await().indefinitely().orElseThrow();
        assertEquals(ExecutionStatus.QUEUED, released.status());
        assertEquals(1L, released.version());

        ArgumentCaptor<TransactWriteItemsRequest> transactions = ArgumentCaptor.forClass(TransactWriteItemsRequest.class);
        verify(client).transactWriteItems(transactions.capture());
        var transaction = transactions.getValue();
        assertEquals(2, transaction.transactItems().size());
        var update = transaction.transactItems().getFirst().update();
        assertTrue(update.updateExpression().contains("#redriveIntent"));
        assertEquals("redrive_intent", update.expressionAttributeNames().get("#redriveIntent"));
        assertTrue(update.conditionExpression().contains("#releaseExpected = :releaseExpected"));
        assertEquals("0", update.expressionAttributeValues().get(":releaseExpected").n());
        var acknowledgement = transaction.transactItems().get(1).put();
        assertEquals("AWAIT_UNIT_RELEASE_ACKNOWLEDGEMENT", acknowledgement.item().get("record_type").s());
        assertEquals("tenant-a", acknowledgement.item().get("tenant_id").s());
        assertEquals("execution-a", acknowledgement.item().get("execution_id").s());
        assertEquals("await-unit", acknowledgement.item().get("unit_id").s());
        assertEquals("CONTINUATION_QUEUED", acknowledgement.item().get("disposition").s());
        assertEquals("1", acknowledgement.item().get("parent_version").n());
        assertEquals(Long.toString(now), acknowledgement.item().get("acknowledged_at_epoch_ms").n());
        assertTrue(acknowledgement.conditionExpression().contains("attribute_not_exists"));
        ArgumentCaptor<GetItemRequest> reads = ArgumentCaptor.forClass(GetItemRequest.class);
        verify(client, times(3)).getItem(reads.capture());
        var executionReadRequests = reads.getAllValues().stream()
            .filter(request -> "tpf_execution".equals(request.tableName())).toList();
        assertEquals(2, executionReadRequests.size());
        assertTrue(executionReadRequests.stream().allMatch(GetItemRequest::consistentRead));
        assertTrue(executionReadRequests.stream().allMatch(request ->
            "execution-a".equals(request.key().get("execution_id").s())));
    }

    @Test
    void legacyInputWritePreservesExternalPayloadMetadata() {
        DynamoDbClient client = mock(DynamoDbClient.class);
        DynamoExecutionStateStore store = new DynamoExecutionStateStore(client, mockConfig("tpf_execution", "tpf_execution_key"));
        long now = System.currentTimeMillis();
        when(client.getItem(any(GetItemRequest.class))).thenReturn(GetItemResponse.builder().build());

        store.createOrGetExecution(new ExecutionCreateCommand(
            "tenant-a", "legacy-key", new PaymentRecord("payment-1"), ExecutionResultShape.SINGLE,
            now, now / 1000 + 3600)).await().indefinitely();

        ArgumentCaptor<TransactWriteItemsRequest> created = ArgumentCaptor.forClass(TransactWriteItemsRequest.class);
        verify(client).transactWriteItems(created.capture());
        Map<String, AttributeValue> item = created.getValue().transactItems().getFirst().put().item();
        assertEquals(PaymentRecord.class.getName(), item.get("input_payload_type_id").s());
        assertEquals(JsonTransitionPayloadCodec.ENCODING, item.get("input_payload_encoding").s());
    }

    @Test
    void schemaV1ReleasePreservesTheExternalInputRepresentation() {
        DynamoDbClient client = mock(DynamoDbClient.class);
        DynamoExecutionStateStore store = new DynamoExecutionStateStore(client, mockConfig("tpf_execution", "tpf_execution_key"));
        ExecutionDurablePayloadResolver payloads = mock(ExecutionDurablePayloadResolver.class);
        store.durablePayloadResolver = payloads;
        when(payloads.supportsTypedPayloads(any())).thenReturn(false);
        long now = System.currentTimeMillis();
        when(client.getItem(any(GetItemRequest.class))).thenReturn(GetItemResponse.builder().build());

        store.createOrGetExecution(new ExecutionCreateCommand(
            "restaurant-demo", "legacy-release", "restaurant", "2", "2",
            new PaymentRecord("payment-1"), ExecutionResultShape.SINGLE, now, now / 1000 + 3600))
            .await().indefinitely();

        ArgumentCaptor<TransactWriteItemsRequest> created = ArgumentCaptor.forClass(TransactWriteItemsRequest.class);
        verify(client).transactWriteItems(created.capture());
        Map<String, AttributeValue> createdItem = created.getValue().transactItems().getFirst().put().item();
        String stored = createdItem.get("input_payload_json").s();
        assertEquals(PaymentRecord.class.getName(), createdItem.get("input_payload_type_id").s());
        assertEquals(JsonTransitionPayloadCodec.ENCODING, createdItem.get("input_payload_encoding").s());
        verify(payloads, never()).encode(any(), any(ExecutionDurablePayloadResolver.Slot.class), any());

        Map<String, AttributeValue> persisted = new HashMap<>(executionItem(
            "restaurant-demo", "exec-v2", "legacy-release", now / 1000 + 3600, ExecutionStatus.RUNNING));
        persisted.put("input_payload_json", AttributeValue.builder().s(stored).build());
        persisted.put("input_payload_type_id", AttributeValue.builder()
            .s(createdItem.get("input_payload_type_id").s()).build());
        persisted.put("input_payload_encoding", AttributeValue.builder()
            .s(createdItem.get("input_payload_encoding").s()).build());
        when(client.getItem(any(GetItemRequest.class))).thenReturn(GetItemResponse.builder().item(persisted).build());

        assertEquals(new PaymentRecord("payment-1"), store.getExecution("restaurant-demo", "exec-v2")
            .await().indefinitely().orElseThrow().inputPayload());
        verify(payloads, never()).decodeLegacy(any(), any(), any());
    }

    @Test
    void rejectsExternalTypedPayloadWhenItsEnvelopeDigestDoesNotMatch() throws Exception {
        DynamoDbClient client = mock(DynamoDbClient.class);
        DynamoExecutionStateStore store = new DynamoExecutionStateStore(client, mockConfig("tpf_execution", "tpf_execution_key"));
        store.durablePayloadResolver = mock(ExecutionDurablePayloadResolver.class);
        long ttl = System.currentTimeMillis() / 1000 + 3600;
        String payload = typed("PaymentOutput");
        Map<String, AttributeValue> execution = new java.util.HashMap<>(executionItem(
            "tenant-a", "exec-external", "key-external", ttl, ExecutionStatus.SUCCEEDED));
        execution.put("result_payload_reference", AttributeValue.builder().s("payload-1").build());
        execution.put("result_payload_digest", AttributeValue.builder().s("deliberately-wrong").build());
        byte[] bytes = payload.getBytes(java.nio.charset.StandardCharsets.UTF_8);
        String hash = java.util.HexFormat.of().formatHex(java.security.MessageDigest.getInstance("SHA-256").digest(bytes));
        Map<String, AttributeValue> manifest = Map.of(
            "payload_id", AttributeValue.builder().s("payload-1").build(),
            "payload_part", AttributeValue.builder().s("MANIFEST").build(),
            "payload_length_bytes", AttributeValue.builder().n(Integer.toString(bytes.length)).build(),
            "chunk_count", AttributeValue.builder().n("1").build(),
            "sha256", AttributeValue.builder().s(hash).build());
        Map<String, AttributeValue> chunk = Map.of(
            "payload_id", AttributeValue.builder().s("payload-1").build(),
            "payload_part", AttributeValue.builder().s("CHUNK#00000000").build(),
            "payload_bytes", AttributeValue.builder().b(software.amazon.awssdk.core.SdkBytes.fromByteArray(bytes)).build());
        when(client.getItem(any(GetItemRequest.class))).thenReturn(
            GetItemResponse.builder().item(execution).build(), GetItemResponse.builder().item(manifest).build());
        when(client.query(any(software.amazon.awssdk.services.dynamodb.model.QueryRequest.class))).thenReturn(
            software.amazon.awssdk.services.dynamodb.model.QueryResponse.builder().items(chunk).build());

        IllegalStateException failure = assertThrows(IllegalStateException.class,
            () -> store.getExecution("tenant-a", "exec-external").await().indefinitely());

        assertTrue(failure.getMessage().contains("digest mismatch"));
        verify(store.durablePayloadResolver, never()).decode(any(), any(), any());
    }

    @Test
    void rejectsExternalLegacyPayloadWhenItsDigestDoesNotMatch() throws Exception {
        DynamoDbClient client = mock(DynamoDbClient.class);
        DynamoExecutionStateStore store = new DynamoExecutionStateStore(client, mockConfig("tpf_execution", "tpf_execution_key"));
        long ttl = System.currentTimeMillis() / 1000 + 3600;
        String payload = "{\\\"legacy\\\":true}";
        Map<String, AttributeValue> execution = new java.util.HashMap<>(executionItem(
            "tenant-a", "exec-legacy-external", "key-legacy-external", ttl, ExecutionStatus.SUCCEEDED));
        execution.put("result_payload_reference", AttributeValue.builder().s("legacy-payload").build());
        execution.put("result_payload_digest", AttributeValue.builder().s("deliberately-wrong").build());
        byte[] bytes = payload.getBytes(java.nio.charset.StandardCharsets.UTF_8);
        String hash = java.util.HexFormat.of().formatHex(java.security.MessageDigest.getInstance("SHA-256").digest(bytes));
        Map<String, AttributeValue> manifest = Map.of(
            "payload_id", AttributeValue.builder().s("legacy-payload").build(),
            "payload_part", AttributeValue.builder().s("MANIFEST").build(),
            "payload_length_bytes", AttributeValue.builder().n(Integer.toString(bytes.length)).build(),
            "chunk_count", AttributeValue.builder().n("1").build(),
            "sha256", AttributeValue.builder().s(hash).build());
        Map<String, AttributeValue> chunk = Map.of(
            "payload_id", AttributeValue.builder().s("legacy-payload").build(),
            "payload_part", AttributeValue.builder().s("CHUNK#00000000").build(),
            "payload_bytes", AttributeValue.builder().b(software.amazon.awssdk.core.SdkBytes.fromByteArray(bytes)).build());
        when(client.getItem(any(GetItemRequest.class))).thenReturn(
            GetItemResponse.builder().item(execution).build(), GetItemResponse.builder().item(manifest).build());
        when(client.query(any(software.amazon.awssdk.services.dynamodb.model.QueryRequest.class))).thenReturn(
            software.amazon.awssdk.services.dynamodb.model.QueryResponse.builder().items(chunk).build());

        IllegalStateException failure = assertThrows(IllegalStateException.class,
            () -> store.getExecution("tenant-a", "exec-legacy-external").await().indefinitely());

        assertTrue(failure.getMessage().contains("digest mismatch"));
    }

    private static String typed(String canonicalTypeId) {
        return "{\"canonicalTypeId\":\"" + canonicalTypeId + "\",\"typeExpressionFingerprint\":\"fingerprint\","
            + "\"catalogFingerprint\":\"catalog\",\"encoding\":\"application/tpf-canonical+json\",\"encodingVersion\":1,\"payload\":\"e30=\"}";
    }

    private record PaymentRecord(String id) { }
    private record PaymentStatus(String id, String status) { }
    private record PaymentOutput(String id, String status) { }

    @Test
    void providerNameIsDynamo() {
        DynamoExecutionStateStore store = new DynamoExecutionStateStore();
        assertEquals("dynamo", store.providerName());
    }

    @Test
    void priorityIsNegative() {
        DynamoExecutionStateStore store = new DynamoExecutionStateStore();
        assertEquals(-1000, store.priority());
    }

    @Test
    void startupValidationReportsMissingExecutionTable() {
        PipelineOrchestratorConfig config = mockConfig("", "tpf_execution_key");
        DynamoExecutionStateStore store = new DynamoExecutionStateStore(null, config);

        var validationError = store.startupValidationError();

        assertTrue(validationError.isPresent());
        assertTrue(validationError.get().contains("execution-table"));
    }

    @Test
    void startupValidationReportsMissingExecutionPayloadTable() {
        PipelineOrchestratorConfig config = mockConfig("tpf_execution", "tpf_execution_key");
        when(config.dynamo().executionPayloadTable()).thenReturn("");
        DynamoExecutionStateStore store = new DynamoExecutionStateStore(null, config);

        var validationError = store.startupValidationError();

        assertTrue(validationError.isPresent());
        assertTrue(validationError.get().contains("execution-payload-table"));
    }

    @Test
    void startupValidationPassesWhenTablesConfigured() {
        PipelineOrchestratorConfig config = mockConfig("tpf_execution", "tpf_execution_key");
        DynamoExecutionStateStore store = new DynamoExecutionStateStore(null, config);

        var validationError = store.startupValidationError();

        assertTrue(validationError.isEmpty());
    }

    @Test
    void batchExecutionKeyLookupBoundsOneThousandSiblingReads() {
        DynamoDbClient client = mock(DynamoDbClient.class);
        PipelineOrchestratorConfig config = mockConfig("tpf_execution", "tpf_execution_key");
        DynamoExecutionStateStore store = new DynamoExecutionStateStore(client, config);
        List<String> siblingKeys = java.util.stream.IntStream.range(0, 1_000)
            .mapToObj(index -> "parent:await-item:unit-1:" + index)
            .toList();
        when(client.batchGetItem((BatchGetItemRequest) any())).thenReturn(BatchGetItemResponse.builder()
            .responses(Map.of())
            .unprocessedKeys(Map.of())
            .build());

        List<Optional<ExecutionRecord<Object, Object>>> resolved = store
            .getExecutionsByKey("tenant-a", siblingKeys)
            .await().indefinitely();

        assertEquals(1_000, resolved.size());
        assertTrue(resolved.stream().allMatch(Optional::isEmpty));
        verify(client, times(10)).batchGetItem((BatchGetItemRequest) any());
        verify(client, never()).getItem((GetItemRequest) any());
    }

    @Test
    void batchExecutionKeyLookupRetriesUnprocessedKeysAndPreservesRequestedOrder() {
        DynamoDbClient client = mock(DynamoDbClient.class);
        PipelineOrchestratorConfig config = mockConfig("tpf_execution", "tpf_execution_key");
        DynamoExecutionStateStore store = new DynamoExecutionStateStore(client, config);
        List<String> siblingKeys = List.of("key-a", "key-b", "key-c");
        long ttl = System.currentTimeMillis() / 1000 + 3600;
        AtomicInteger calls = new AtomicInteger();
        when(client.batchGetItem(any(BatchGetItemRequest.class))).thenAnswer(invocation -> {
            BatchGetItemRequest request = invocation.getArgument(0, BatchGetItemRequest.class);
            int call = calls.getAndIncrement();
            if (request.requestItems().containsKey("tpf_execution_key")) {
                List<Map<String, AttributeValue>> keys = request.requestItems().get("tpf_execution_key").keys();
                if (call == 0) {
                    return BatchGetItemResponse.builder()
                        .responses(Map.of("tpf_execution_key", List.of(
                            executionKeyItem(keys.get(1), "exec-2"),
                            executionKeyItem(keys.get(0), "exec-1"))))
                        .unprocessedKeys(Map.of("tpf_execution_key", software.amazon.awssdk.services.dynamodb.model.KeysAndAttributes.builder()
                            .keys(keys.get(2))
                            .consistentRead(true)
                            .build()))
                        .build();
                }
                return BatchGetItemResponse.builder()
                    .responses(Map.of("tpf_execution_key", List.of(executionKeyItem(keys.get(0), "exec-3"))))
                    .unprocessedKeys(Map.of())
                    .build();
            }
            return BatchGetItemResponse.builder()
                .responses(Map.of("tpf_execution", List.of(
                    executionItem("tenant-a", "exec-3", "key-c", ttl),
                    executionItem("tenant-a", "exec-1", "key-a", ttl),
                    executionItem("tenant-a", "exec-2", "key-b", ttl))))
                .unprocessedKeys(Map.of())
                .build();
        });

        List<Optional<ExecutionRecord<Object, Object>>> resolved = store
            .getExecutionsByKey("tenant-a", siblingKeys)
            .await().indefinitely();

        assertEquals(List.of("exec-1", "exec-2", "exec-3"), resolved.stream()
            .map(optional -> optional.orElseThrow().executionId())
            .toList());
        assertEquals(3, calls.get());
        verify(client, never()).getItem(any(GetItemRequest.class));
    }

    @Test
    void batchExecutionKeyLookupBoundsThrottledRetryDelay() {
        DynamoDbClient client = mock(DynamoDbClient.class);
        PipelineOrchestratorConfig config = mockConfig("tpf_execution", "tpf_execution_key");
        DynamoExecutionStateStore store = new DynamoExecutionStateStore(client, config);
        when(client.batchGetItem(any(BatchGetItemRequest.class))).thenAnswer(invocation -> {
            BatchGetItemRequest request = invocation.getArgument(0, BatchGetItemRequest.class);
            return BatchGetItemResponse.builder().responses(Map.of()).unprocessedKeys(request.requestItems()).build();
        });

        assertTimeoutPreemptively(Duration.ofSeconds(2), () -> assertThrows(IllegalStateException.class,
            () -> store.getExecutionsByKey("tenant-a", List.of("key-a")).await().indefinitely()));

        verify(client, times(4)).batchGetItem(any(BatchGetItemRequest.class));
    }

    @Test
    void createOrGetReturnsDuplicateWhenExistingRecordFound() {
        DynamoDbClient client = mock(DynamoDbClient.class);
        PipelineOrchestratorConfig config = mockConfig("tpf_execution", "tpf_execution_key");
        DynamoExecutionStateStore store = new DynamoExecutionStateStore(client, config);
        long now = System.currentTimeMillis();
        long ttl = now / 1000 + 3600;
        ExecutionCreateCommand command = new ExecutionCreateCommand(
            "tenant-a",
            "key-1",
            "org.example.pipeline",
            "sha256:contract",
            "sha256:release",
            "payload",
            ExecutionResultShape.SINGLE,
            now,
            ttl);

        when(client.getItem(any(GetItemRequest.class)))
            .thenReturn(GetItemResponse.builder().item(Map.of(
                "tenant_execution_key", AttributeValue.builder().s("8:tenant-a:5:key-1").build(),
                "execution_id", AttributeValue.builder().s("exec-1").build()))
                .build())
            .thenReturn(GetItemResponse.builder().item(executionItem("tenant-a", "exec-1", "key-1", ttl)).build());

        CreateExecutionResult result = store.createOrGetExecution(command).await().indefinitely();

        assertTrue(result.duplicate());
        assertEquals("exec-1", result.record().executionId());
        assertEquals("org.example.pipeline", result.record().pipelineId());
        assertEquals("sha256:contract", result.record().contractVersion());
        assertEquals("sha256:release", result.record().releaseVersion());
        verify(client, never()).transactWriteItems(any(TransactWriteItemsRequest.class));
    }

    @Test
    void claimLeaseReturnsEmptyOnConditionalFailure() {
        DynamoDbClient client = mock(DynamoDbClient.class);
        PipelineOrchestratorConfig config = mockConfig("tpf_execution", "tpf_execution_key");
        DynamoExecutionStateStore store = new DynamoExecutionStateStore(client, config);
        when(client.updateItem(any(UpdateItemRequest.class)))
            .thenThrow(ConditionalCheckFailedException.builder().message("stale").build());

        Optional<ExecutionRecord<Object, Object>> claimed = store.claimLease(
                "tenant-a",
                "exec-1",
                "worker-1",
                System.currentTimeMillis(),
                1000)
            .await().indefinitely();

        assertTrue(claimed.isEmpty());
    }

    @Test
    void pageAdvanceAtomicallyPersistsSuccessorCheckpointAndFencingCondition() {
        DynamoDbClient client = mock(DynamoDbClient.class);
        PipelineOrchestratorConfig config = mockConfig("tpf_execution", "tpf_execution_key");
        DynamoExecutionStateStore store = new DynamoExecutionStateStore(client, config);
        when(client.updateItem(any(UpdateItemRequest.class)))
            .thenReturn(UpdateItemResponse.builder().build());

        store.advancePage(
                "tenant-a",
                "exec-1",
                7L,
                "exec-1:page:0:0:0",
                new PagedExecutionState(1, "source-v1", Optional.of("cursor-1"), 100),
                1234L)
            .await().indefinitely();

        ArgumentCaptor<UpdateItemRequest> update = ArgumentCaptor.forClass(UpdateItemRequest.class);
        verify(client).updateItem(update.capture());
        UpdateItemRequest request = update.getValue();
        assertTrue(request.conditionExpression().contains("#version = :expected"));
        assertTrue(request.conditionExpression().contains("#status = :running"));
        assertTrue(request.conditionExpression().contains("#pageIndex = :previousPageIndex"));
        assertTrue(request.updateExpression().contains("#status = :queued"));
        assertTrue(request.updateExpression().contains("#pageCheckpoint = :pageCheckpoint"));
        assertEquals("page_start_checkpoint", request.expressionAttributeNames().get("#pageCheckpoint"));
        assertEquals("7", request.expressionAttributeValues().get(":expected").n());
        assertEquals("0", request.expressionAttributeValues().get(":previousPageIndex").n());
        assertEquals("1", request.expressionAttributeValues().get(":pageIndex").n());
        assertEquals("cursor-1", request.expressionAttributeValues().get(":pageCheckpoint").s());
    }

    @Test
    void parentAwaitCasFencesTheRetainedOccurrenceAndPageAtomically() {
        DynamoDbClient client = mock(DynamoDbClient.class);
        DynamoExecutionStateStore store = new DynamoExecutionStateStore(client,
            mockConfig("tpf_execution", "tpf_execution_key"));
        String unitId = new AwaitUnitOccurrence("tenant-a", "exec-1", "exec-1:page:3",
            "AwaitApproval", 4, "reissue-v8-target").unitId();
        when(client.updateItem(any(UpdateItemRequest.class))).thenReturn(UpdateItemResponse.builder().build());

        store.markWaitingExternal("tenant-a", "exec-1", 8, "await-transition", unitId, 4,
            Optional.empty(), 1234L).await().indefinitely();

        ArgumentCaptor<UpdateItemRequest> update = ArgumentCaptor.forClass(UpdateItemRequest.class);
        verify(client).updateItem(update.capture());
        UpdateItemRequest request = update.getValue();
        assertTrue(request.conditionExpression().contains("#awaitCause = :awaitCause"));
        assertTrue(request.conditionExpression().contains("#pageIndex = :occurrencePage"));
        assertEquals("await_occurrence_cause", request.expressionAttributeNames().get("#awaitCause"));
        assertEquals("page_index", request.expressionAttributeNames().get("#pageIndex"));
        assertEquals("reissue-v8-target", request.expressionAttributeValues().get(":awaitCause").s());
        assertEquals("3", request.expressionAttributeValues().get(":occurrencePage").n());
    }

    @Test
    void claimLeaseRejectsNonPositiveLeaseDuration() {
        DynamoDbClient client = mock(DynamoDbClient.class);
        PipelineOrchestratorConfig config = mockConfig("tpf_execution", "tpf_execution_key");
        DynamoExecutionStateStore store = new DynamoExecutionStateStore(client, config);

        IllegalArgumentException error = assertThrows(IllegalArgumentException.class, () ->
            store.claimLease("tenant-a", "exec-1", "worker-1", System.currentTimeMillis(), 0)
                .await().indefinitely());

        assertTrue(error.getMessage().contains("leaseMs must be > 0"));
        verifyNoInteractions(client);
    }

    @Test
    void markSucceededReturnsUpdatedRecordWhenConditionMatches() {
        DynamoDbClient client = mock(DynamoDbClient.class);
        PipelineOrchestratorConfig config = mockConfig("tpf_execution", "tpf_execution_key");
        DynamoExecutionStateStore store = new DynamoExecutionStateStore(client, config);
        long now = System.currentTimeMillis();
        long ttl = now / 1000 + 3600;
        when(client.updateItem(any(UpdateItemRequest.class)))
            .thenReturn(UpdateItemResponse.builder()
                .attributes(executionItem("tenant-a", "exec-1", "key-1", ttl, ExecutionStatus.SUCCEEDED))
                .build());

        Optional<ExecutionRecord<Object, Object>> updated = store.markSucceeded(
                "tenant-a",
                "exec-1",
                1L,
                "exec-1:0:0",
                java.util.List.of("ok"),
                now)
            .await().indefinitely();

        assertTrue(updated.isPresent());
        assertEquals(ExecutionStatus.SUCCEEDED, updated.get().status());
        assertFalse(updated.get().executionId().isBlank());
    }

    @Test
    void observeInFlightExecutionsUsesConsistentTenantQueryAndSeparatesExpiredLeases() {
        DynamoDbClient client = mock(DynamoDbClient.class);
        PipelineOrchestratorConfig config = mockConfig("tpf_execution", "tpf_execution_key");
        DynamoExecutionStateStore store = new DynamoExecutionStateStore(client, config);
        long now = 1_700_000_000_000L;
        long futureTtl = now / 1000 + 3600;

        Map<String, AttributeValue> activeLease = Map.of(
            "status", AttributeValue.builder().s("RUNNING").build(),
            "lease_owner", AttributeValue.builder().s("worker-1").build(),
            "lease_expires_epoch_ms", AttributeValue.builder().n(Long.toString(now + 10_000L)).build(),
            "ttl_epoch_s", AttributeValue.builder().n(Long.toString(futureTtl)).build());
        Map<String, AttributeValue> expiredLease = Map.of(
            "status", AttributeValue.builder().s("RUNNING").build(),
            "lease_owner", AttributeValue.builder().s("worker-crashed").build(),
            "lease_expires_epoch_ms", AttributeValue.builder().n(Long.toString(now - 5_000L)).build(),
            "ttl_epoch_s", AttributeValue.builder().n(Long.toString(futureTtl)).build());
        Map<String, AttributeValue> ttlExpired = Map.of(
            "status", AttributeValue.builder().s("RUNNING").build(),
            "lease_owner", AttributeValue.builder().s("worker-old").build(),
            "lease_expires_epoch_ms", AttributeValue.builder().n(Long.toString(now + 10_000L)).build(),
            "ttl_epoch_s", AttributeValue.builder().n(Long.toString(now / 1000 - 10L)).build());

        Map<String, AttributeValue> pageKey = Map.of(
            "tenant_id", AttributeValue.builder().s("tenant-a").build(),
            "execution_id", AttributeValue.builder().s("exec-1").build());

        when(client.query(any(software.amazon.awssdk.services.dynamodb.model.QueryRequest.class)))
            .thenReturn(software.amazon.awssdk.services.dynamodb.model.QueryResponse.builder()
                .items(List.of(activeLease, ttlExpired))
                .lastEvaluatedKey(pageKey)
                .build())
            .thenReturn(software.amazon.awssdk.services.dynamodb.model.QueryResponse.builder()
                .items(List.of(expiredLease))
                .build());

        InFlightExecutionObservation observed = store.observeInFlightExecutions(
            Optional.of("tenant-a"), Optional.of("orders"), now).await().indefinitely();

        assertEquals(1, observed.activeLeasedExecutions());
        assertEquals(1, observed.expiredLeaseExecutions());

        ArgumentCaptor<software.amazon.awssdk.services.dynamodb.model.QueryRequest> captor =
            ArgumentCaptor.forClass(software.amazon.awssdk.services.dynamodb.model.QueryRequest.class);
        verify(client, times(2)).query(captor.capture());
        verify(client, never()).scan(any(software.amazon.awssdk.services.dynamodb.model.ScanRequest.class));
        assertTrue(captor.getAllValues().getFirst().consistentRead());
        assertEquals("tenant-a", captor.getAllValues().getFirst().expressionAttributeValues().get(":tenant").s());
        assertEquals("orders", captor.getAllValues().getFirst().expressionAttributeValues().get(":pipeline").s());
    }

    @Test
    void marksRemoteOutcomeUnknownWithoutMakingTheExecutionDue() {
        DynamoDbClient client = mock(DynamoDbClient.class);
        PipelineOrchestratorConfig config = mockConfig("tpf_execution", "tpf_execution_key");
        DynamoExecutionStateStore store = new DynamoExecutionStateStore(client, config);
        long now = System.currentTimeMillis();
        long ttl = now / 1000 + 3600;
        when(client.updateItem(any(UpdateItemRequest.class)))
            .thenReturn(UpdateItemResponse.builder()
                .attributes(executionItem("tenant-a", "exec-remote", "key-remote", ttl,
                    ExecutionStatus.REMOTE_OUTCOME_UNKNOWN))
                .build());

        ExecutionRecord<Object, Object> parked = store.markRemoteOutcomeUnknown(
                "tenant-a",
                "exec-remote",
                4L,
                "exec-remote:2:1",
                "REMOTE_OUTCOME_UNKNOWN",
                "remote REST outcome is unknown",
                now)
            .await().indefinitely().orElseThrow();

        assertEquals(ExecutionStatus.REMOTE_OUTCOME_UNKNOWN, parked.status());
        ArgumentCaptor<UpdateItemRequest> request = ArgumentCaptor.forClass(UpdateItemRequest.class);
        verify(client).updateItem(request.capture());
        assertTrue(request.getValue().updateExpression().contains("#status = :outcomeUnknown"));
        assertEquals(Long.toString(Long.MAX_VALUE),
            request.getValue().expressionAttributeValues().get(":nextDue").n());
    }

    @Test
    void markSucceededPreservesCanonicalResultItemIdentity() throws Exception {
        DynamoDbClient client = mock(DynamoDbClient.class);
        PipelineOrchestratorConfig config = mockConfig("tpf_execution", "tpf_execution_key");
        DynamoExecutionStateStore store = new DynamoExecutionStateStore(client, config);
        long now = System.currentTimeMillis();
        when(client.updateItem(any(UpdateItemRequest.class)))
            .thenReturn(UpdateItemResponse.builder().attributes(Map.of()).build());

        store.markSucceeded(
                "tenant-a",
                "exec-canonical-result",
                1L,
                "exec-canonical-result:0:0",
                List.of(new CanonicalPaymentOutput("payment-1", "APPROVED")),
                now)
            .await().indefinitely();

        ArgumentCaptor<UpdateItemRequest> request = ArgumentCaptor.forClass(UpdateItemRequest.class);
        verify(client).updateItem(request.capture());
        String serializedResults = request.getValue().expressionAttributeValues().get(":result").s();
        @SuppressWarnings("unchecked")
        List<Map<String, Object>> resultItems = PipelineJson.mapper().readValue(serializedResults, List.class);

        assertEquals(1, resultItems.size());
        assertEquals(CanonicalPaymentOutput.class.getName(), resultItems.getFirst().get("payloadTypeId"));
        assertEquals("application/tpf-transition+json", resultItems.getFirst().get("payloadEncoding"));
    }

    @Test
    void materializedResultWritesAnImmutablePayloadBeforeReferencingIt() {
        DynamoDbClient client = mock(DynamoDbClient.class);
        PipelineOrchestratorConfig config = mockConfig("tpf_execution", "tpf_execution_key");
        DynamoExecutionStateStore store = new DynamoExecutionStateStore(client, config);
        long now = System.currentTimeMillis();
        when(client.getItem(any(GetItemRequest.class))).thenReturn(GetItemResponse.builder().item(Map.of(
            "result_shape", AttributeValue.builder().s(ExecutionResultShape.MATERIALIZED_MULTI.name()).build(),
            "ttl_epoch_s", AttributeValue.builder().n(Long.toString(now / 1000 + 3600)).build())).build());
        when(client.updateItem(any(UpdateItemRequest.class)))
            .thenReturn(UpdateItemResponse.builder().attributes(Map.of()).build());

        Optional<ExecutionRecord<Object, Object>> updated = store.markSucceeded(
                "tenant-a",
                "exec-1",
                1L,
                "exec-1:0:0",
                List.of("ok"),
                now)
            .await().indefinitely();

        assertTrue(updated.isEmpty());
        verify(client, times(2)).putItem(any(PutItemRequest.class));
        verify(client).updateItem(argThat((UpdateItemRequest request) ->
            request.updateExpression().contains("#resultReference = :resultReference")
                && request.updateExpression().contains("REMOVE #result")
                && request.expressionAttributeValues().containsKey(":resultReference")));
    }

    @Test
    void markTerminalFailureRejectsUnsupportedStatus() {
        DynamoDbClient client = mock(DynamoDbClient.class);
        PipelineOrchestratorConfig config = mockConfig("tpf_execution", "tpf_execution_key");
        DynamoExecutionStateStore store = new DynamoExecutionStateStore(client, config);

        IllegalArgumentException error = assertThrows(IllegalArgumentException.class, () ->
            store.markTerminalFailure(
                    "tenant-a",
                    "exec-1",
                    1L,
                    ExecutionStatus.SUCCEEDED,
                    "exec-1:0:0",
                    "ERR",
                    "unsupported",
                    System.currentTimeMillis())
                .await().indefinitely());

        assertTrue(error.getMessage().contains("Unsupported terminal status"));
        verifyNoInteractions(client);
    }

    private static PipelineOrchestratorConfig mockConfig(String executionTable, String keyTable) {
        PipelineOrchestratorConfig config = mock(PipelineOrchestratorConfig.class);
        PipelineOrchestratorConfig.DynamoConfig dynamo = mock(PipelineOrchestratorConfig.DynamoConfig.class);
        when(config.dynamo()).thenReturn(dynamo);
        when(dynamo.awaitCompletionLifecycleTable()).thenReturn("tpf_await_completion_lifecycle");
        when(dynamo.executionTable()).thenReturn(executionTable);
        when(dynamo.executionKeyTable()).thenReturn(keyTable);
        when(dynamo.executionPayloadTable()).thenReturn("tpf_execution_payload");
        when(dynamo.region()).thenReturn(Optional.empty());
        when(dynamo.endpointOverride()).thenReturn(Optional.empty());
        return config;
    }

    private static Map<String, AttributeValue> executionItem(
        String tenantId,
        String executionId,
        String executionKey,
        long ttl
    ) {
        return executionItem(tenantId, executionId, executionKey, ttl, ExecutionStatus.QUEUED);
    }

    private static Map<String, AttributeValue> executionKeyItem(
        Map<String, AttributeValue> key,
        String executionId
    ) {
        return Map.of(
            "tenant_execution_key", key.get("tenant_execution_key"),
            "execution_id", AttributeValue.builder().s(executionId).build());
    }

    private static Map<String, AttributeValue> executionItem(
        String tenantId,
        String executionId,
        String executionKey,
        long ttl,
        ExecutionStatus status
    ) {
        return Map.ofEntries(
            Map.entry("tenant_id", AttributeValue.builder().s(tenantId).build()),
            Map.entry("execution_id", AttributeValue.builder().s(executionId).build()),
            Map.entry("execution_key", AttributeValue.builder().s(executionKey).build()),
            Map.entry("pipeline_id", AttributeValue.builder().s("org.example.pipeline").build()),
            Map.entry("contract_version", AttributeValue.builder().s("sha256:contract").build()),
            Map.entry("release_version", AttributeValue.builder().s("sha256:release").build()),
            Map.entry("status", AttributeValue.builder().s(status.name()).build()),
            Map.entry("version", AttributeValue.builder().n("0").build()),
            Map.entry("current_step_index", AttributeValue.builder().n("0").build()),
            Map.entry("attempt", AttributeValue.builder().n("0").build()),
            Map.entry("lease_expires_epoch_ms", AttributeValue.builder().n("0").build()),
            Map.entry("next_due_epoch_ms", AttributeValue.builder().n("0").build()),
            Map.entry("created_at_epoch_ms", AttributeValue.builder().n("1").build()),
            Map.entry("updated_at_epoch_ms", AttributeValue.builder().n("1").build()),
            Map.entry("ttl_epoch_s", AttributeValue.builder().n(Long.toString(ttl)).build()));
    }

    @Test
    void getExecutionReturnsEmptyWhenNotFound() {
        DynamoDbClient client = mock(DynamoDbClient.class);
        PipelineOrchestratorConfig config = mockConfig("tpf_execution", "tpf_execution_key");
        DynamoExecutionStateStore store = new DynamoExecutionStateStore(client, config);
        when(client.getItem(any(GetItemRequest.class)))
            .thenReturn(GetItemResponse.builder().item(Map.of()).build());

        Optional<ExecutionRecord<Object, Object>> result = store.getExecution("tenant-a", "exec-1")
            .await().indefinitely();

        assertTrue(result.isEmpty());
    }

    @Test
    void scheduleRetryUpdatesExecutionWithRetryDetails() {
        DynamoDbClient client = mock(DynamoDbClient.class);
        PipelineOrchestratorConfig config = mockConfig("tpf_execution", "tpf_execution_key");
        DynamoExecutionStateStore store = new DynamoExecutionStateStore(client, config);
        long now = System.currentTimeMillis();
        long nextDue = now + 10000;
        long ttl = now / 1000 + 3600;
        Map<String, AttributeValue> retryItem = new HashMap<>(executionItem(
            "tenant-a",
            "exec-1",
            "key-1",
            ttl,
            ExecutionStatus.WAIT_RETRY));
        retryItem.put("attempt", AttributeValue.builder().n("1").build());
        retryItem.put("next_due_epoch_ms", AttributeValue.builder().n(Long.toString(nextDue)).build());
        retryItem.put("error_code", AttributeValue.builder().s("TIMEOUT").build());
        retryItem.put("error_message", AttributeValue.builder().s("Request timeout").build());

        when(client.updateItem(any(UpdateItemRequest.class)))
            .thenReturn(UpdateItemResponse.builder().attributes(retryItem).build());

        Optional<ExecutionRecord<Object, Object>> result = store.scheduleRetry(
                "tenant-a",
                "exec-1",
                0L,
                1,
                nextDue,
                "exec-1:0:1",
                "TIMEOUT",
                "Request timeout",
                now)
            .await().indefinitely();

        assertTrue(result.isPresent());
        assertEquals(ExecutionStatus.WAIT_RETRY, result.get().status());
        assertEquals(1, result.get().attempt());
        assertEquals("TIMEOUT", result.get().errorCode());
        assertEquals("Request timeout", result.get().errorMessage());
        verify(client).updateItem(argThat((UpdateItemRequest request) ->
            !request.updateExpression().contains("#resume")
                && !request.updateExpression().contains("#awaitInteraction")
                && "redrive_intent".equals(request.expressionAttributeNames().get("#redriveIntent"))));
    }

    @Test
    void markTerminalFailureWithDLQStatusSucceeds() {
        DynamoDbClient client = mock(DynamoDbClient.class);
        PipelineOrchestratorConfig config = mockConfig("tpf_execution", "tpf_execution_key");
        DynamoExecutionStateStore store = new DynamoExecutionStateStore(client, config);
        long now = System.currentTimeMillis();
        long ttl = now / 1000 + 3600;
        Map<String, AttributeValue> dlqItem = executionItem("tenant-a", "exec-1", "key-1", ttl, ExecutionStatus.DLQ);
        Map<String, AttributeValue> running = executionItem("tenant-a", "exec-1", "key-1", ttl, ExecutionStatus.RUNNING);

        when(client.getItem(any(GetItemRequest.class))).thenReturn(GetItemResponse.builder().item(running).build());
        when(client.updateItem(any(UpdateItemRequest.class)))
            .thenReturn(UpdateItemResponse.builder().attributes(dlqItem).build());

        Optional<ExecutionRecord<Object, Object>> result = store.markTerminalFailure(
                "tenant-a",
                "exec-1",
                0L,
                ExecutionStatus.DLQ,
                "exec-1:0:0",
                "MAX_RETRIES",
                "Maximum retries exceeded",
                now)
            .await().indefinitely();

        assertTrue(result.isPresent());
        assertEquals(ExecutionStatus.DLQ, result.get().status());
    }

    @Test
    void markTerminalFailureWithFailedStatusSucceeds() {
        DynamoDbClient client = mock(DynamoDbClient.class);
        PipelineOrchestratorConfig config = mockConfig("tpf_execution", "tpf_execution_key");
        DynamoExecutionStateStore store = new DynamoExecutionStateStore(client, config);
        long now = System.currentTimeMillis();
        long ttl = now / 1000 + 3600;
        Map<String, AttributeValue> failedItem = new HashMap<>(
            executionItem("tenant-a", "exec-1", "key-1", ttl, ExecutionStatus.FAILED));
        failedItem.put("failed_step_index", AttributeValue.builder().n("13").build());
        failedItem.put("failed_command_id", AttributeValue.builder().s("archive:confirmation-7").build());
        Map<String, AttributeValue> running = executionItem("tenant-a", "exec-1", "key-1", ttl, ExecutionStatus.RUNNING);

        when(client.getItem(any(GetItemRequest.class))).thenReturn(GetItemResponse.builder().item(running).build());
        when(client.updateItem(any(UpdateItemRequest.class)))
            .thenReturn(UpdateItemResponse.builder().attributes(failedItem).build());

        Optional<ExecutionRecord<Object, Object>> result = store.markTerminalFailure(
                "tenant-a",
                "exec-1",
                0L,
                ExecutionStatus.FAILED,
                "exec-1:0:0",
                "FATAL",
                "Fatal error",
                13,
                Optional.of("archive:confirmation-7"),
                now)
            .await().indefinitely();

        assertTrue(result.isPresent());
        assertEquals(ExecutionStatus.FAILED, result.get().status());
        assertEquals(13, result.get().failedStepIndex());
        assertEquals(Optional.of("archive:confirmation-7"), result.get().failedCommandId());
        verify(client).updateItem(argThat((UpdateItemRequest request) ->
            request.updateExpression().contains("#failedStep = :failedStep")
                && request.updateExpression().contains("#failedCommand = :failedCommand")
                && "13".equals(request.expressionAttributeValues().get(":failedStep").n())
                && "archive:confirmation-7".equals(
                    request.expressionAttributeValues().get(":failedCommand").s())));
    }

    @Test
    void redriveTerminalExecutionUsesConditionalTerminalUpdate() {
        DynamoDbClient client = mock(DynamoDbClient.class);
        PipelineOrchestratorConfig config = mockConfig("tpf_execution", "tpf_execution_key");
        DynamoExecutionStateStore store = new DynamoExecutionStateStore(client, config);
        long now = System.currentTimeMillis();
        long ttl = now / 1000 + 3600;
        Map<String, AttributeValue> queuedItem = new HashMap<>(executionItem(
            "tenant-a",
            "exec-1",
            "key-1",
            ttl,
            ExecutionStatus.QUEUED));
        queuedItem.put("attempt", AttributeValue.builder().n("3").build());

        when(client.updateItem(any(UpdateItemRequest.class)))
            .thenReturn(UpdateItemResponse.builder().attributes(queuedItem).build());

        Optional<ExecutionRecord<Object, Object>> result = store.redriveTerminalExecution(
                "tenant-a",
                "exec-1",
                2L,
                true,
                "redrive",
                now)
            .await().indefinitely();

        assertTrue(result.isPresent());
        assertEquals(ExecutionStatus.QUEUED, result.get().status());
        assertEquals(3, result.get().attempt());
        verify(client).updateItem(argThat((UpdateItemRequest request) ->
            request.conditionExpression().contains("#version = :expected")
                && request.conditionExpression().contains("#status = :dlq OR #status = :failed")
                && request.updateExpression().contains("#attempt = #attempt + :one")
                && !request.expressionAttributeNames().containsKey("#currentStep")
                && request.updateExpression().contains("REMOVE #result, #resultReference, #errorCode, #errorMessage, #leaseOwner")));
    }

    @Test
    void redriveTerminalExecutionReturnsEmptyOnConditionFailure() {
        DynamoDbClient client = mock(DynamoDbClient.class);
        PipelineOrchestratorConfig config = mockConfig("tpf_execution", "tpf_execution_key");
        DynamoExecutionStateStore store = new DynamoExecutionStateStore(client, config);
        when(client.updateItem(any(UpdateItemRequest.class)))
            .thenThrow(ConditionalCheckFailedException.builder().message("not redrivable").build());

        Optional<ExecutionRecord<Object, Object>> result = store.redriveTerminalExecution(
                "tenant-a",
                "exec-1",
                2L,
                false,
                "redrive",
                System.currentTimeMillis())
            .await().indefinitely();

        assertTrue(result.isEmpty());
    }

    @Test
    void deliberateCommandRetryPersistsIntentWithAtomicTerminalUpdate() {
        DynamoDbClient client = mock(DynamoDbClient.class);
        PipelineOrchestratorConfig config = mockConfig("tpf_execution", "tpf_execution_key");
        DynamoExecutionStateStore store = new DynamoExecutionStateStore(client, config);
        long now = System.currentTimeMillis();
        long ttl = now / 1000 + 3600;
        Map<String, AttributeValue> queuedItem = new HashMap<>(executionItem(
            "tenant-a",
            "exec-1",
            "key-1",
            ttl,
            ExecutionStatus.QUEUED));
        queuedItem.put("attempt", AttributeValue.builder().n("3").build());
        queuedItem.put("redrive_intent", AttributeValue.builder()
            .s(ExecutionRedriveIntent.RETRY_FAILED_COMMAND.name()).build());
        queuedItem.put("failed_step_index", AttributeValue.builder().n("4").build());
        queuedItem.put("failed_command_id", AttributeValue.builder().s("archive:confirmation-7").build());
        when(client.updateItem(any(UpdateItemRequest.class)))
            .thenReturn(UpdateItemResponse.builder().attributes(queuedItem).build());

        ExecutionRecord<Object, Object> result = store.redriveTerminalExecution(
                "tenant-a",
                "exec-1",
                2L,
                true,
                ExecutionRedriveIntent.RETRY_FAILED_COMMAND,
                "command-retry:exec-1:2",
                now)
            .await().indefinitely().orElseThrow();

        assertEquals(ExecutionRedriveIntent.RETRY_FAILED_COMMAND, result.redriveIntent());
        assertEquals(4, result.failedStepIndex());
        assertEquals(Optional.of("archive:confirmation-7"), result.failedCommandId());
        verify(client).updateItem(argThat((UpdateItemRequest request) ->
            request.updateExpression().contains("#redriveIntent = :redriveIntent")
                && request.expressionAttributeValues().get(":redriveIntent").s()
                    .equals(ExecutionRedriveIntent.RETRY_FAILED_COMMAND.name())));
    }

    @Test
    void commandReissueConditionallyReopensSucceededExecutionFromRootWithAuditMetadata() {
        DynamoDbClient client = mock(DynamoDbClient.class);
        PipelineOrchestratorConfig config = mockConfig("tpf_execution", "tpf_execution_key");
        DynamoExecutionStateStore store = new DynamoExecutionStateStore(client, config);
        long now = System.currentTimeMillis();
        long ttl = now / 1000 + 3600;
        Map<String, AttributeValue> succeededItem = new HashMap<>(executionItem(
            "tenant-a", "exec-1", "key-1", ttl, ExecutionStatus.SUCCEEDED));
        succeededItem.put("version", AttributeValue.builder().n("2").build());
        succeededItem.put("current_step_index", AttributeValue.builder().n("5").build());
        succeededItem.put("input_payload_json", AttributeValue.builder().s("\"continuation-input\"").build());
        succeededItem.put("input_shape", AttributeValue.builder().s(ExecutionInputShape.UNI.name()).build());
        succeededItem.put("input_payload_type_id", AttributeValue.builder().s(String.class.getName()).build());
        succeededItem.put("input_payload_encoding", AttributeValue.builder().s(JsonTransitionPayloadCodec.ENCODING).build());
        succeededItem.put("initial_input_payload_json", AttributeValue.builder().s("\"initial-input\"").build());
        succeededItem.put("initial_input_shape", AttributeValue.builder().s(ExecutionInputShape.RAW.name()).build());
        succeededItem.put("initial_input_payload_type_id", AttributeValue.builder().s(String.class.getName()).build());
        succeededItem.put("initial_input_payload_encoding", AttributeValue.builder().s(JsonTransitionPayloadCodec.ENCODING).build());
        when(client.getItem(any(GetItemRequest.class)))
            .thenReturn(GetItemResponse.builder().item(succeededItem).build());
        Map<String, AttributeValue> queuedItem = new HashMap<>(executionItem(
            "tenant-a", "exec-1", "key-1", ttl, ExecutionStatus.QUEUED));
        queuedItem.put("attempt", AttributeValue.builder().n("3").build());
        queuedItem.put("current_step_index", AttributeValue.builder().n("0").build());
        queuedItem.put("redrive_intent", AttributeValue.builder()
            .s(ExecutionRedriveIntent.REISSUE_COMMAND.name()).build());
        queuedItem.put("redrive_target_command_id", AttributeValue.builder()
            .s("archive:confirmation-7").build());
        queuedItem.put("redrive_reason", AttributeValue.builder()
            .s("customer approved").build());
        queuedItem.put("input_payload_json", succeededItem.get("initial_input_payload_json"));
        queuedItem.put("input_shape", succeededItem.get("initial_input_shape"));
        queuedItem.put("input_payload_type_id", succeededItem.get("initial_input_payload_type_id"));
        queuedItem.put("input_payload_encoding", succeededItem.get("initial_input_payload_encoding"));
        when(client.updateItem(any(UpdateItemRequest.class)))
            .thenReturn(UpdateItemResponse.builder().attributes(queuedItem).build());

        ExecutionRecord<Object, Object> result = store.redriveTerminalExecution(
                "tenant-a",
                "exec-1",
                2L,
                false,
                ExecutionRedriveIntent.REISSUE_COMMAND,
                Optional.of("archive:confirmation-7"),
                Optional.of("customer approved"),
                "command-reissue:exec-1:2",
                now)
            .await().indefinitely().orElseThrow();

        assertEquals(ExecutionRedriveIntent.REISSUE_COMMAND, result.redriveIntent());
        assertEquals(0, result.currentStepIndex());
        assertEquals(Optional.of("archive:confirmation-7"), result.redriveTargetCommandId());
        assertEquals(Optional.of("customer approved"), result.redriveReason());
        assertEquals("initial-input",
            assertInstanceOf(ExecutionInputSnapshot.class, result.inputPayload()).payload());
        verify(client).updateItem(argThat((UpdateItemRequest request) ->
            request.conditionExpression().contains("#status = :succeeded")
                && request.updateExpression().contains("#currentStep = :zero")
                && request.updateExpression().contains("#redriveTarget = :redriveTarget")
                && request.updateExpression().contains("#redriveReason = :redriveReason")
                && "archive:confirmation-7".equals(
                    request.expressionAttributeValues().get(":redriveTarget").s())
                && "customer approved".equals(
                    request.expressionAttributeValues().get(":redriveReason").s())
                && request.updateExpression().contains("#restoreInitialInput1 = :restoreInitialInput1")
                && "\"initial-input\"".equals(
                    request.expressionAttributeValues().get(":restoreInitialInput1").s())));
    }

    @Test
    void findDueExecutionsReturnsEmptyListWhenLimitIsZero() {
        DynamoDbClient client = mock(DynamoDbClient.class);
        PipelineOrchestratorConfig config = mockConfig("tpf_execution", "tpf_execution_key");
        DynamoExecutionStateStore store = new DynamoExecutionStateStore(client, config);

        var result = store.findDueExecutions(System.currentTimeMillis(), 0)
            .await().indefinitely();

        assertTrue(result.isEmpty());
        verifyNoInteractions(client);
    }

    @Test
    void claimLeaseUpdatesLeaseOwnerAndExpiry() {
        DynamoDbClient client = mock(DynamoDbClient.class);
        PipelineOrchestratorConfig config = mockConfig("tpf_execution", "tpf_execution_key");
        DynamoExecutionStateStore store = new DynamoExecutionStateStore(client, config);
        long now = System.currentTimeMillis();
        long leaseExpiry = now + 30000;
        long ttl = now / 1000 + 3600;
        Map<String, AttributeValue> claimedItem = new HashMap<>(executionItem(
            "tenant-a",
            "exec-1",
            "key-1",
            ttl,
            ExecutionStatus.RUNNING));
        claimedItem.put("lease_owner", AttributeValue.builder().s("worker-1").build());
        claimedItem.put("lease_expires_epoch_ms", AttributeValue.builder().n(Long.toString(leaseExpiry)).build());

        when(client.updateItem(any(UpdateItemRequest.class)))
            .thenReturn(UpdateItemResponse.builder().attributes(claimedItem).build());

        Optional<ExecutionRecord<Object, Object>> result = store.claimLease(
                "tenant-a",
                "exec-1",
                "worker-1",
                now,
                30000)
            .await().indefinitely();

        assertTrue(result.isPresent());
        assertEquals(ExecutionStatus.RUNNING, result.get().status());
        assertEquals("worker-1", result.get().leaseOwner());
    }

    @Test
    void renewLeaseIsFencedByOwnerAndVersionWithoutChangingTheVersion() {
        DynamoDbClient client = mock(DynamoDbClient.class);
        PipelineOrchestratorConfig config = mockConfig("tpf_execution", "tpf_execution_key");
        DynamoExecutionStateStore store = new DynamoExecutionStateStore(client, config);
        long now = System.currentTimeMillis();
        long ttl = now / 1000 + 3600;
        Map<String, AttributeValue> renewedItem = new HashMap<>(executionItem(
            "tenant-a", "exec-1", "key-1", ttl, ExecutionStatus.RUNNING));
        renewedItem.put("lease_owner", AttributeValue.builder().s("worker-1").build());
        renewedItem.put("lease_expires_epoch_ms", AttributeValue.builder().n(Long.toString(now + 30_000L)).build());
        when(client.updateItem(any(UpdateItemRequest.class)))
            .thenReturn(UpdateItemResponse.builder().attributes(renewedItem).build());

        ExecutionRecord<Object, Object> renewed = store.renewLease(
                "tenant-a", "exec-1", 0L, "worker-1", now, 30_000L)
            .await().indefinitely().orElseThrow();

        assertEquals(0L, renewed.version());
        ArgumentCaptor<UpdateItemRequest> request = ArgumentCaptor.forClass(UpdateItemRequest.class);
        verify(client).updateItem(request.capture());
        assertTrue(request.getValue().conditionExpression().contains("#status = :running"));
        assertTrue(request.getValue().conditionExpression().contains("#version = :expectedVersion"));
        assertTrue(request.getValue().conditionExpression().contains("#leaseOwner = :leaseOwner"));
        assertTrue(request.getValue().conditionExpression().contains("#leaseExpires > :now"));
        assertTrue(request.getValue().conditionExpression().contains(
            "attribute_not_exists(#ttl) OR #ttl > :nowSec"));
        assertEquals(Long.toString(now / 1000L),
            request.getValue().expressionAttributeValues().get(":nowSec").n());
        assertFalse(request.getValue().updateExpression().contains("#version"));
    }

    @Test
    void scheduleRetryReturnsEmptyOnVersionMismatch() {
        DynamoDbClient client = mock(DynamoDbClient.class);
        PipelineOrchestratorConfig config = mockConfig("tpf_execution", "tpf_execution_key");
        DynamoExecutionStateStore store = new DynamoExecutionStateStore(client, config);
        when(client.updateItem(any(UpdateItemRequest.class)))
            .thenThrow(ConditionalCheckFailedException.builder().message("version mismatch").build());

        Optional<ExecutionRecord<Object, Object>> result = store.scheduleRetry(
                "tenant-a",
                "exec-1",
                0L,
                1,
                System.currentTimeMillis() + 10000,
                "exec-1:0:1",
                "ERROR",
                "Test error",
                System.currentTimeMillis())
            .await().indefinitely();

        assertTrue(result.isEmpty());
    }

    @Test
    void markSucceededReturnsEmptyOnVersionMismatch() {
        DynamoDbClient client = mock(DynamoDbClient.class);
        PipelineOrchestratorConfig config = mockConfig("tpf_execution", "tpf_execution_key");
        DynamoExecutionStateStore store = new DynamoExecutionStateStore(client, config);
        when(client.updateItem(any(UpdateItemRequest.class)))
            .thenThrow(ConditionalCheckFailedException.builder().message("version mismatch").build());

        Optional<ExecutionRecord<Object, Object>> result = store.markSucceeded(
                "tenant-a",
                "exec-1",
                1L,
                "exec-1:0:0",
                "result",
                System.currentTimeMillis())
            .await().indefinitely();

        assertTrue(result.isEmpty());
    }

    @Test
    void markSucceededRejectsNullResultPayload() {
        DynamoDbClient client = mock(DynamoDbClient.class);
        DynamoExecutionStateStore store = new DynamoExecutionStateStore(client, mockConfig("tpf_execution", "tpf_execution_key"));

        NullPointerException failure = assertThrows(NullPointerException.class, () -> store.markSucceeded(
                "tenant-a",
                "exec-1",
                1L,
                "exec-1:0:0",
                null,
                System.currentTimeMillis())
            .await().indefinitely());

        assertEquals("resultPayload must not be null", failure.getMessage());
        verifyNoInteractions(client);
    }

    @Test
    void startupValidationReportsMissingKeyTable() {
        PipelineOrchestratorConfig config = mockConfig("tpf_execution", "");
        DynamoExecutionStateStore store = new DynamoExecutionStateStore(null, config);

        var validationError = store.startupValidationError();

        assertTrue(validationError.isPresent());
        assertTrue(validationError.get().contains("execution-key-table"));
    }

    @Test
    void startupValidationReportsMissingDynamoConfig() {
        PipelineOrchestratorConfig config = mock(PipelineOrchestratorConfig.class);
        when(config.dynamo()).thenReturn(null);
        DynamoExecutionStateStore store = new DynamoExecutionStateStore(null, config);

        var validationError = store.startupValidationError();

        assertTrue(validationError.isPresent());
        assertTrue(validationError.get().contains("dynamo.* configuration"));
    }

    @Test
    void getExecutionDecodesSchemaNamePayload() {
        DynamoDbClient client = mock(DynamoDbClient.class);
        PipelineOrchestratorConfig config = mockConfig("tpf_execution", "tpf_execution_key");
        @SuppressWarnings("unchecked")
        Instance<ProtobufMessageParser> parsers = mock(Instance.class);
        ProtobufMessageParser parser = mock(ProtobufMessageParser.class);
        DescriptorProtos.FileDescriptorSet payload = DescriptorProtos.FileDescriptorSet.newBuilder()
            .addFile(DescriptorProtos.FileDescriptorProto.newBuilder().setName("checkout.proto").build())
            .build();
        long ttl = System.currentTimeMillis() / 1000 + 3600;
        when(parsers.stream()).thenAnswer(invocation -> java.util.stream.Stream.of(parser));
        when(parser.type()).thenReturn(payload.getDescriptorForType().getFullName());
        when(parser.parseFrom(argThat(bytes -> Arrays.equals(bytes, payload.toByteArray())))).thenReturn(payload);
        when(client.getItem(any(GetItemRequest.class)))
            .thenReturn(GetItemResponse.builder()
                .item(executionItemWithInputPayload(
                    "tenant-a",
                    "exec-1",
                    "key-1",
                    ttl,
                    payload,
                    payload.getDescriptorForType().getFullName()))
                .build());
        DynamoExecutionStateStore store = new DynamoExecutionStateStore(client, config, parsers);

        Optional<ExecutionRecord<Object, Object>> result = store.getExecution("tenant-a", "exec-1")
            .await().indefinitely();

        assertTrue(result.isPresent());
        ExecutionInputSnapshot snapshot = assertInstanceOf(ExecutionInputSnapshot.class, result.get().inputPayload());
        assertEquals(ExecutionInputShape.UNI, snapshot.shape());
        assertEquals(payload, snapshot.payload());
    }

    @Test
    void toJsonStoresProtobufSchemaNameForNewPayloads() {
        DynamoExecutionStateStore store = new DynamoExecutionStateStore(null, mockConfig("tpf_execution", "tpf_execution_key"));
        DescriptorProtos.FileDescriptorSet payload = samplePayload();

        String json = invokeToJson(store, payload);

        assertTrue(json.contains("\"_tpf_message\":\"" + payload.getDescriptorForType().getFullName() + "\""));
        assertTrue(json.contains("\"_tpf_java_class\":\"" + payload.getClass().getName() + "\""));
    }

    @Test
    void fromJsonRoundTripsNestedMapsListsAndIterablesWithProtobufPayloads() {
        @SuppressWarnings("unchecked")
        Instance<ProtobufMessageParser> parsers = mock(Instance.class);
        ProtobufMessageParser parser = mock(ProtobufMessageParser.class);
        DescriptorProtos.FileDescriptorSet payload = samplePayload();
        when(parsers.stream()).thenAnswer(invocation -> java.util.stream.Stream.of(parser));
        when(parser.type()).thenReturn(payload.getDescriptorForType().getFullName());
        when(parser.parseFrom(argThat(bytes -> Arrays.equals(bytes, payload.toByteArray())))).thenReturn(payload);
        DynamoExecutionStateStore store = new DynamoExecutionStateStore(
            null,
            mockConfig("tpf_execution", "tpf_execution_key"),
            parsers);

        Map<String, Object> original = new HashMap<>();
        original.put("_tpf_type", "user-value");
        original.put("nested", Map.of("proto", payload));
        original.put("items", List.of(payload));
        original.put("iterable", Set.of(payload));

        String json = invokeToJson(store, original);
        Object decoded = invokeFromJson(store, json);

        assertTrue(decoded instanceof Map<?, ?>);
        Map<?, ?> decodedMap = (Map<?, ?>) decoded;
        assertEquals("user-value", decodedMap.get("_tpf_type"));
        assertEquals(payload, ((Map<?, ?>) decodedMap.get("nested")).get("proto"));
        assertEquals(List.of(payload), decodedMap.get("items"));
        // Iterables are persisted as JSON arrays, so Set inputs round-trip as Lists after deserialisation.
        assertEquals(List.of(payload), decodedMap.get("iterable"));
    }

    @Test
    void fromJsonReportsCorruptedBase64WithSchemaContext() {
        @SuppressWarnings("unchecked")
        Instance<ProtobufMessageParser> parsers = mock(Instance.class);
        ProtobufMessageParser parser = mock(ProtobufMessageParser.class);
        DescriptorProtos.FileDescriptorSet payload = samplePayload();
        when(parsers.stream()).thenAnswer(invocation -> java.util.stream.Stream.of(parser));
        when(parser.type()).thenReturn(payload.getDescriptorForType().getFullName());
        DynamoExecutionStateStore store = new DynamoExecutionStateStore(
            null,
            mockConfig("tpf_execution", "tpf_execution_key"),
            parsers);

        IllegalStateException error = assertThrows(IllegalStateException.class, () ->
            invokeFromJson(store, wrappedEnvelopeJson(payload.getDescriptorForType().getFullName(), "%%%not-base64%%%")));

        assertTrue(error.getMessage().contains(payload.getDescriptorForType().getFullName()));
        assertTrue(error.getMessage().contains("_tpf_payload_b64"));
    }

    @Test
    void fromJsonReportsUnknownParserWithSchemaContext() {
        @SuppressWarnings("unchecked")
        Instance<ProtobufMessageParser> parsers = mock(Instance.class);
        when(parsers.stream()).thenAnswer(invocation -> java.util.stream.Stream.empty());
        DynamoExecutionStateStore store = new DynamoExecutionStateStore(
            null,
            mockConfig("tpf_execution", "tpf_execution_key"),
            parsers);

        IllegalStateException error = assertThrows(IllegalStateException.class, () ->
            invokeFromJson(store, wrappedEnvelopeJson("checkout.v1.UnknownEvent", Base64.getEncoder().encodeToString(new byte[] {1}))));

        assertTrue(error.getMessage().contains("checkout.v1.UnknownEvent"));
        assertTrue(error.getMessage().contains("No protobuf parser registered"));
    }

    @Test
    void getExecutionDecodesProtobufPayloadReflectivelyWhenParserBeanMissing() {
        DynamoDbClient client = mock(DynamoDbClient.class);
        PipelineOrchestratorConfig config = mockConfig("tpf_execution", "tpf_execution_key");
        Timestamp payload = Timestamp.newBuilder()
            .setSeconds(1234)
            .build();
        long ttl = System.currentTimeMillis() / 1000 + 3600;
        when(client.getItem(any(GetItemRequest.class)))
            .thenReturn(GetItemResponse.builder()
                .item(executionItemWithInputPayload(
                    "tenant-a",
                    "exec-2",
                    "key-2",
                    ttl,
                    payload,
                    payload.getDescriptorForType().getFullName()))
                .build());
        DynamoExecutionStateStore store = new DynamoExecutionStateStore(client, config, null);

        Optional<ExecutionRecord<Object, Object>> result = store.getExecution("tenant-a", "exec-2")
            .await().indefinitely();

        assertTrue(result.isPresent());
        ExecutionInputSnapshot snapshot = assertInstanceOf(ExecutionInputSnapshot.class, result.get().inputPayload());
        assertEquals(ExecutionInputShape.UNI, snapshot.shape());
        assertEquals(payload, snapshot.payload());
    }

    @Test
    void findDueExecutionsExcludingCircuitsPushesExclusionIntoFilterAndFiltersHeldWaitRetryItems() {
        DynamoDbClient client = mock(DynamoDbClient.class);
        PipelineOrchestratorConfig config = mockConfig("tpf_execution", "tpf_execution_key");
        long now = 1_750_000_000_000L;
        long futureTtl = now / 1000L + 3600L;

        Map<String, AttributeValue> heldWaitRetry = new HashMap<>(executionItem("tenant-a", "exec-held", "k-held", futureTtl));
        heldWaitRetry.put("status", AttributeValue.builder().s(ExecutionStatus.WAIT_RETRY.name()).build());
        heldWaitRetry.put("circuit_identity", AttributeValue.builder().s("execution:tenant-a:orders").build());
        heldWaitRetry.put("next_due_epoch_ms", AttributeValue.builder().n(Long.toString(now - 5_000L)).build());

        Map<String, AttributeValue> unheldQueued = new HashMap<>(executionItem("tenant-b", "exec-ok", "k-ok", futureTtl));
        unheldQueued.put("status", AttributeValue.builder().s(ExecutionStatus.QUEUED.name()).build());
        unheldQueued.put("next_due_epoch_ms", AttributeValue.builder().n(Long.toString(now - 1_000L)).build());

        ArgumentCaptor<software.amazon.awssdk.services.dynamodb.model.ScanRequest> scanCaptor =
            ArgumentCaptor.forClass(software.amazon.awssdk.services.dynamodb.model.ScanRequest.class);
        when(client.scan(scanCaptor.capture())).thenReturn(
            software.amazon.awssdk.services.dynamodb.model.ScanResponse.builder()
                .items(List.of(heldWaitRetry, unheldQueued))
                .build());

        DynamoExecutionStateStore store = new DynamoExecutionStateStore(client, config, null);
        List<ExecutionRecord<Object, Object>> due = store.findDueExecutionsExcludingCircuits(
            now, 5, Set.of("execution:tenant-a:orders")).await().indefinitely();

        assertEquals(1, due.size());
        assertEquals("exec-ok", due.getFirst().executionId());
        String filter = scanCaptor.getValue().filterExpression();
        assertTrue(filter.contains("NOT (#status = :waitRetry AND #circuitIdentity IN (:exclCircuit0))"), filter);
        assertEquals("execution:tenant-a:orders", scanCaptor.getValue().expressionAttributeValues().get(":exclCircuit0").s());
    }

    @Test
    void deferCircuitMaintenanceHoldReversesExecutedTransitionsOnlyWhenRunning() {
        DynamoDbClient client = mock(DynamoDbClient.class);
        PipelineOrchestratorConfig config = mockConfig("tpf_execution", "tpf_execution_key");
        long now = System.currentTimeMillis();
        long ttl = now / 1000L + 3600L;

        Map<String, AttributeValue> updatedItem = new HashMap<>(executionItem("tenant-a", "exec-1", "key-1", ttl));
        updatedItem.put("status", AttributeValue.builder().s(ExecutionStatus.WAIT_RETRY.name()).build());
        updatedItem.put("version", AttributeValue.builder().n("2").build());
        updatedItem.put("executed_transitions", AttributeValue.builder().n("0").build());

        java.util.List<UpdateItemRequest> captured = new java.util.ArrayList<>();
        when(client.updateItem(any(UpdateItemRequest.class))).thenAnswer(call -> {
            UpdateItemRequest req = call.getArgument(0);
            captured.add(req);
            if (captured.size() == 1) {
                // First (non-RUNNING) conditional update fails because row is RUNNING with executed_transitions=1.
                throw ConditionalCheckFailedException.builder().message("status is RUNNING").build();
            }
            return UpdateItemResponse.builder().attributes(updatedItem).build();
        });

        DynamoExecutionStateStore store = new DynamoExecutionStateStore(client, config, null);
        Optional<ExecutionRecord<Object, Object>> deferred = store.deferCircuit(
            "tenant-a", "exec-1", 1L, now + 3_000L, "t1", "execution:tenant-a:orders",
            "circuit_maintenance_hold", "held", now, 1, now).await().indefinitely();

        assertTrue(deferred.isPresent());
        assertEquals(0, deferred.orElseThrow().executedTransitions());
        assertEquals(2, captured.size());
        assertTrue(captured.get(0).conditionExpression().contains("#status <> :running"));
        assertFalse(captured.get(0).updateExpression().contains("#executedTransitions = #executedTransitions - :one"));
        assertTrue(captured.get(1).conditionExpression().contains("#status = :running AND #executedTransitions >= :one"));
        assertTrue(captured.get(1).updateExpression().contains("#executedTransitions = #executedTransitions - :one"));
    }

    private static Map<String, AttributeValue> executionItemWithInputPayload(
        String tenantId,
        String executionId,
        String executionKey,
        long ttl,
        Message payload,
        String messageType
    ) {
        Map<String, AttributeValue> item = new HashMap<>(executionItem(tenantId, executionId, executionKey, ttl));
        item.put("input_shape", AttributeValue.builder().s(ExecutionInputShape.UNI.name()).build());
        item.put("input_payload_json", AttributeValue.builder().s(wrappedEnvelopeJson(
            messageType,
            payload.getClass().getName(),
            Base64.getEncoder().encodeToString(payload.toByteArray())))
            .build());
        return item;
    }

    private record CanonicalPaymentOutput(String paymentId, String status) {
    }

    private static DescriptorProtos.FileDescriptorSet samplePayload() {
        return DescriptorProtos.FileDescriptorSet.newBuilder()
            .addFile(DescriptorProtos.FileDescriptorProto.newBuilder().setName("checkout.proto").build())
            .build();
    }

    private static String wrappedEnvelopeJson(String messageType, String payload) {
        return wrappedEnvelopeJson(messageType, null, payload);
    }

    private static String wrappedEnvelopeJson(String messageType, String messageJavaClass, String payload) {
        try {
            Map<String, Object> envelope = new HashMap<>();
            envelope.put("_tpf_type", "protobuf");
            envelope.put("_tpf_message", messageType);
            if (messageJavaClass != null && !messageJavaClass.isBlank()) {
                envelope.put("_tpf_java_class", messageJavaClass);
            }
            envelope.put("_tpf_payload_b64", payload);
            return PipelineJson.mapper().writeValueAsString(Map.of(
                "_tpf_internal", envelope));
        } catch (Exception e) {
            throw new IllegalStateException("Failed creating protobuf envelope JSON for test.", e);
        }
    }

    private static String invokeToJson(DynamoExecutionStateStore store, Object value) {
        return (String) invoke(store, "toJson", new Class<?>[] {Object.class}, value);
    }

    private static Object invokeFromJson(DynamoExecutionStateStore store, String value) {
        return invoke(store, "fromJson", new Class<?>[] {String.class}, value);
    }

    private static Object invoke(
        DynamoExecutionStateStore store,
        String methodName,
        Class<?>[] parameterTypes,
        Object argument
    ) {
        try {
            Method method = DynamoExecutionStateStore.class.getDeclaredMethod(methodName, parameterTypes);
            method.setAccessible(true);
            return method.invoke(store, argument);
        } catch (InvocationTargetException e) {
            Throwable cause = e.getCause();
            if (cause instanceof RuntimeException runtimeException) {
                throw runtimeException;
            }
            throw new IllegalStateException("Failed invoking " + methodName + " for test.", cause);
        } catch (ReflectiveOperationException e) {
            throw new IllegalStateException("Failed invoking " + methodName + " for test.", e);
        }
    }
}
