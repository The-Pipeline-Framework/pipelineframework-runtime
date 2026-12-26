package org.pipelineframework.orchestrator.release;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Function;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.pipelineframework.orchestrator.PipelineOrchestratorConfig;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.localstack.LocalStackContainer;
import org.testcontainers.utility.DockerImageName;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.core.exception.SdkClientException;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.dynamodb.DynamoDbClient;
import software.amazon.awssdk.services.dynamodb.model.AttributeDefinition;
import software.amazon.awssdk.services.dynamodb.model.AttributeValue;
import software.amazon.awssdk.services.dynamodb.model.CreateTableRequest;
import software.amazon.awssdk.services.dynamodb.model.KeySchemaElement;
import software.amazon.awssdk.services.dynamodb.model.KeyType;
import software.amazon.awssdk.services.dynamodb.model.ProvisionedThroughput;
import software.amazon.awssdk.services.dynamodb.model.ScalarAttributeType;
import software.amazon.awssdk.services.dynamodb.model.ScanRequest;
import software.amazon.awssdk.services.dynamodb.model.TransactWriteItem;
import software.amazon.awssdk.services.dynamodb.model.TransactWriteItemsRequest;
import software.amazon.awssdk.services.dynamodb.model.TransactWriteItemsResponse;
import software.amazon.awssdk.services.dynamodb.model.TransactionCanceledException;

@Testcontainers(disabledWithoutDocker = true)
class DynamoDeactivationOperationIT {
    @Container
    static final LocalStackContainer LOCALSTACK = new LocalStackContainer(
        DockerImageName.parse("localstack/localstack:3.8")).withServices("dynamodb");

    private DynamoDbClient client;
    private PipelineOrchestratorConfig config;
    private String table;

    @BeforeEach
    void createTable() {
        client = DynamoDbClient.builder()
            .endpointOverride(LOCALSTACK.getEndpoint())
            .region(Region.of(LOCALSTACK.getRegion()))
            .credentialsProvider(StaticCredentialsProvider.create(AwsBasicCredentials.create(
                LOCALSTACK.getAccessKey(), LOCALSTACK.getSecretKey())))
            .build();
        table = "deactivation-operation-" + UUID.randomUUID();
        client.createTable(CreateTableRequest.builder()
            .tableName(table)
            .attributeDefinitions(
                AttributeDefinition.builder().attributeName("registry_key").attributeType(ScalarAttributeType.S).build(),
                AttributeDefinition.builder().attributeName("registry_sort").attributeType(ScalarAttributeType.S).build())
            .keySchema(
                KeySchemaElement.builder().attributeName("registry_key").keyType(KeyType.HASH).build(),
                KeySchemaElement.builder().attributeName("registry_sort").keyType(KeyType.RANGE).build())
            .provisionedThroughput(ProvisionedThroughput.builder().readCapacityUnits(10L).writeCapacityUnits(10L).build())
            .build());
        client.waiter().waitUntilTableExists(request -> request.tableName(table));
        config = mock(PipelineOrchestratorConfig.class);
        PipelineOrchestratorConfig.DynamoConfig dynamo = mock(PipelineOrchestratorConfig.DynamoConfig.class);
        when(config.dynamo()).thenReturn(dynamo);
        when(dynamo.releaseTable()).thenReturn(table);
    }

    @AfterEach
    void closeClient() {
        client.close();
    }

    @Test
    void identifiedToNoneTransitionPreservesHistoricalRecordsAndAllowsReactivation() {
        var releaseA = release("release-a");
        var releaseB = release("release-b");
        var bindingA = entryBinding(releaseA);
        fresh().register(releaseA).await().indefinitely();
        fresh().register(releaseB).await().indefinitely();
        fresh().registerEntryBinding(bindingA).await().indefinitely();

        var initialNone = fresh().currentActivationObservation("tenant", "pipeline").await().indefinitely();
        var actA = fresh().activateOnceIfCurrent(new ActivationOperationCommand("act-a", releaseA, 2000), initialNone)
            .await().indefinitely();
        var headA = fresh().currentActivationObservation("tenant", "pipeline").await().indefinitely();

        var releaseARowBefore = row("release:release-a");
        var bindingARowBefore = rows().stream()
            .filter(r -> r.get("registry_sort").s().startsWith("entry-binding:v1:"))
            .findFirst().orElseThrow();
        var activationEvent1Before = row("activation-v2:0000000000000000001");

        var deactivation = fresh().deactivateOnceIfCurrent(
            new DeactivationOperationCommand("deact-a", "tenant", "pipeline", 3000), headA).await().indefinitely();

        assertEquals(1, deactivation.schemaVersion());
        assertEquals("deact-a", deactivation.operationKey());
        assertEquals(actA.activationId(), deactivation.deactivatedActivationId());
        assertEquals("release-a", deactivation.deactivatedReleaseVersion());
        assertEquals(PipelineReleaseEvidence.from(releaseA), deactivation.deactivatedReleaseIdentity());
        assertEquals(3000, deactivation.deactivatedAtEpochMs());

        var afterDeactivation = fresh().currentActivationObservation("tenant", "pipeline").await().indefinitely();
        assertEquals(CurrentActivationObservation.State.NONE, afterDeactivation.state());
        assertTrue(afterDeactivation.identifiedEvent().isEmpty());
        assertTrue(fresh().active("tenant", "pipeline").await().indefinitely().isEmpty());

        var listed = fresh().list("tenant", "pipeline").await().indefinitely();
        assertEquals(2, listed.size());
        assertTrue(listed.stream().allMatch(record -> record.status() == PipelineReleaseStatus.REGISTERED));
        assertEquals(bindingA, fresh().getEntryBinding("tenant", "pipeline", releaseA.contractVersion(),
            releaseA.releaseVersion(), bindingA.entryId()).await().indefinitely().orElseThrow());
        assertEquals(actA, fresh().getActivationOperation("tenant", "pipeline", "act-a")
            .await().indefinitely().orElseThrow());
        assertEquals(deactivation, fresh().getDeactivationOperation("tenant", "pipeline", "deact-a")
            .await().indefinitely().orElseThrow());

        // Zero mutation of historical release, entry-binding, and prior activation rows.
        assertEquals(releaseARowBefore, row("release:release-a"));
        assertEquals(bindingARowBefore, rows().stream()
            .filter(r -> r.get("registry_sort").s().startsWith("entry-binding:v1:"))
            .findFirst().orElseThrow());
        assertEquals(activationEvent1Before, row("activation-v2:0000000000000000001"));

        var deactivatedHead = row("activation-head:v1");
        assertEquals("DEACTIVATION_HEAD_V1", deactivatedHead.get("record_type").s());
        assertEquals("2", deactivatedHead.get("activation_sequence").n());
        assertEquals(deactivation.deactivationId(), deactivatedHead.get("deactivation_id").s());
        var deactivationEvent2 = row("activation-v2:0000000000000000002");
        assertEquals("DEACTIVATION", deactivationEvent2.get("record_type").s());
        assertEquals("2", deactivationEvent2.get("activation_sequence").n());

        // Stale head from before deactivation cannot activate release B or deactivate again with a new key.
        var rowsBeforeStale = rows();
        assertThrows(IllegalStateException.class, () -> fresh().activateOnceIfCurrent(
            new ActivationOperationCommand("stale-act-b", releaseB, 4000), headA).await().indefinitely());
        assertThrows(IllegalStateException.class, () -> fresh().deactivateOnceIfCurrent(
            new DeactivationOperationCommand("deact-a-again", "tenant", "pipeline", 3500), headA).await().indefinitely());
        assertTrue(fresh().getDeactivationOperation("tenant", "pipeline", "deact-a-again").await().indefinitely().isEmpty());
        assertEquals(rowsBeforeStale, rows());

        // Subsequent re-activation from observed NONE advances monotonically to sequence 3.
        var actB = fresh().activateOnceIfCurrent(
            new ActivationOperationCommand("act-b", releaseB, 4000), afterDeactivation).await().indefinitely();
        var headB = fresh().currentActivationObservation("tenant", "pipeline").await().indefinitely();
        assertEquals(CurrentActivationObservation.State.IDENTIFIED, headB.state());
        assertEquals(actB.activationId(), headB.identifiedEvent().orElseThrow().activationId());
        assertEquals("release-b", fresh().active("tenant", "pipeline").await().indefinitely().orElseThrow().releaseVersion());
        assertEquals("3", row("activation-head:v1").get("activation_sequence").n());
        assertEquals("ACTIVATION_HEAD_V1", row("activation-head:v1").get("record_type").s());
    }

    @Test
    void sameKeyConcurrentDeactivationWritersConvergeOnOneImmutableReceiptAndEvent() throws InterruptedException {
        var releaseA = release("release-a");
        fresh().register(releaseA).await().indefinitely();
        fresh().activateOnce(new ActivationOperationCommand("act-a", releaseA, 2000)).await().indefinitely();
        var headA = fresh().currentActivationObservation("tenant", "pipeline").await().indefinitely();

        try (var executor = ownedExecutor(8)) {
            var ready = new CountDownLatch(8);
            var start = new CountDownLatch(1);
            var calls = java.util.stream.IntStream.range(0, 8).mapToObj(index -> CompletableFuture.supplyAsync(() -> {
                ready.countDown();
                try {
                    assertTrue(start.await(20, TimeUnit.SECONDS));
                } catch (InterruptedException error) {
                    Thread.currentThread().interrupt();
                    throw new IllegalStateException(error);
                }
                return fresh().deactivateOnceIfCurrent(
                    new DeactivationOperationCommand("same-deact-key", "tenant", "pipeline", 3000 + index), headA)
                    .await().indefinitely();
            }, executor)).toList();
            try {
                assertTrue(ready.await(20, TimeUnit.SECONDS));
            } finally {
                start.countDown();
            }
            var winner = calls.getFirst().join();
            calls.forEach(call -> assertEquals(winner, call.join()));
            assertEquals(1, deactivationEvents());
            assertEquals(CurrentActivationObservation.State.NONE,
                fresh().currentActivationObservation("tenant", "pipeline").await().indefinitely().state());
            var completeRows = rows();
            assertEquals(winner, fresh().getDeactivationOperation("tenant", "pipeline", "same-deact-key")
                .await().indefinitely().orElseThrow());
            assertEquals(completeRows, rows());
        }
    }

    @Test
    void lostAckThenReactivationAndHistoricalReplayNeverDeactivatesNewHead() {
        var releaseA = release("release-a");
        var releaseB = release("release-b");
        fresh().register(releaseA).await().indefinitely();
        fresh().register(releaseB).await().indefinitely();
        fresh().activateOnce(new ActivationOperationCommand("act-a", releaseA, 2000)).await().indefinitely();
        var headA = fresh().currentActivationObservation("tenant", "pipeline").await().indefinitely();

        var lossy = new DynamoPipelineReleaseRegistry(boundary(request -> {
            client.transactWriteItems(request);
            throw SdkClientException.create("injected response loss after commit");
        }), config);
        var deactCmd = new DeactivationOperationCommand("deact-a", "tenant", "pipeline", 3000);
        assertThrows(RuntimeException.class, () -> lossy.deactivateOnceIfCurrent(deactCmd, headA).await().indefinitely());

        var committed = fresh().getDeactivationOperation("tenant", "pipeline", "deact-a").await().indefinitely().orElseThrow();
        var none = fresh().currentActivationObservation("tenant", "pipeline").await().indefinitely();
        assertEquals(CurrentActivationObservation.State.NONE, none.state());

        fresh().activateOnceIfCurrent(new ActivationOperationCommand("act-b", releaseB, 4000), none).await().indefinitely();
        var headB = fresh().currentActivationObservation("tenant", "pipeline").await().indefinitely();
        var completeRows = rows();

        // Retry with same key and original expected head returns original receipt without modifying head B.
        var replayed = fresh().deactivateOnceIfCurrent(
            new DeactivationOperationCommand("deact-a", "tenant", "pipeline", 9000), headA).await().indefinitely();
        assertEquals(committed, replayed);
        assertEquals(headB, fresh().currentActivationObservation("tenant", "pipeline").await().indefinitely());
        assertEquals(completeRows, rows());

        // Reusing the same operation key against head B fails closed without writing.
        assertThrows(IllegalStateException.class, () -> fresh().deactivateOnceIfCurrent(
            new DeactivationOperationCommand("deact-a", "tenant", "pipeline", 9000), headB).await().indefinitely());
        assertEquals(completeRows, rows());
    }

    @Test
    void concurrentActivationRacingWithDeactivationFailsClosedWithoutWrites() {
        var releaseA = release("release-a");
        var releaseB = release("release-b");
        fresh().register(releaseA).await().indefinitely();
        fresh().register(releaseB).await().indefinitely();
        fresh().activateOnce(new ActivationOperationCommand("act-a", releaseA, 2000)).await().indefinitely();
        var headA = fresh().currentActivationObservation("tenant", "pipeline").await().indefinitely();

        var raced = new AtomicBoolean();
        var racing = new DynamoPipelineReleaseRegistry(boundary(request -> {
            if (raced.compareAndSet(false, true)) {
                fresh().activateOnce(new ActivationOperationCommand("intervening-b", releaseB, 2500))
                    .await().indefinitely();
            }
            return client.transactWriteItems(request);
        }), config);

        assertThrows(IllegalStateException.class, () -> racing.deactivateOnceIfCurrent(
            new DeactivationOperationCommand("deact-stale", "tenant", "pipeline", 3000), headA).await().indefinitely());
        assertEquals("release-b", fresh().active("tenant", "pipeline").await().indefinitely().orElseThrow().releaseVersion());
        assertEquals(0, deactivationEvents());
        assertTrue(fresh().getDeactivationOperation("tenant", "pipeline", "deact-stale").await().indefinitely().isEmpty());
    }

    @Test
    void legacyUnknownRejectedAndLegacyHistoryNotResurrectedAfterDeactivation() {
        var releaseA = release("release-a");
        var releaseB = release("release-b");
        fresh().register(releaseA).await().indefinitely();
        fresh().register(releaseB).await().indefinitely();
        var legacy = Map.of(
            "registry_key", av("tenant#pipeline"),
            "registry_sort", av("activation:0000000000000001500:release-a"),
            "record_type", av("ACTIVATION"),
            "tenant_id", av("tenant"),
            "pipeline_id", av("pipeline"),
            "release_version", av("release-a"),
            "activated_at_epoch_ms", AttributeValue.builder().n("1500").build());
        client.putItem(request -> request.tableName(table).item(legacy));

        var legacyObs = fresh().currentActivationObservation("tenant", "pipeline").await().indefinitely();
        assertEquals(CurrentActivationObservation.State.LEGACY_UNKNOWN, legacyObs.state());
        var rowsWithLegacy = rows();
        assertThrows(IllegalArgumentException.class, () -> fresh().deactivateOnceIfCurrent(
            new DeactivationOperationCommand("deact-legacy", "tenant", "pipeline", 2000), legacyObs).await().indefinitely());
        var forged = new CurrentActivationObservation(1, "tenant", "pipeline",
            CurrentActivationObservation.State.IDENTIFIED, Optional.of(new CurrentActivationEvent(
                "forged", releaseA.contractVersion(), releaseA.releaseVersion(),
                PipelineReleaseEvidence.from(releaseA), 1500)));
        assertThrows(IllegalStateException.class, () -> fresh().deactivateOnceIfCurrent(
            new DeactivationOperationCommand("deact-forged", "tenant", "pipeline", 2000), forged).await().indefinitely());
        assertEquals(rowsWithLegacy, rows());

        // Move onto v2 head via activateOnce, then deactivate: legacy row must remain untouched and NOT be resurrected.
        fresh().activateOnce(new ActivationOperationCommand("act-b", releaseB, 2500)).await().indefinitely();
        var headB = fresh().currentActivationObservation("tenant", "pipeline").await().indefinitely();
        fresh().deactivateOnceIfCurrent(new DeactivationOperationCommand("deact-b", "tenant", "pipeline", 3000), headB)
            .await().indefinitely();

        assertTrue(fresh().active("tenant", "pipeline").await().indefinitely().isEmpty());
        assertEquals(CurrentActivationObservation.State.NONE,
            fresh().currentActivationObservation("tenant", "pipeline").await().indefinitely().state());
        assertTrue(rows().contains(legacy));
    }

    @Test
    void actualCancellationCorruptDeactivatedHeadAndMissingHeadWithDeactivationEvidenceFailClosed() {
        var releaseA = release("release-a");
        fresh().register(releaseA).await().indefinitely();
        fresh().activateOnce(new ActivationOperationCommand("act-a", releaseA, 2000)).await().indefinitely();
        var headA = fresh().currentActivationObservation("tenant", "pipeline").await().indefinitely();
        var beforeCancel = rows();

        var rejected = new DynamoPipelineReleaseRegistry(boundary(request -> {
            var items = new java.util.ArrayList<>(request.transactItems());
            var put = items.get(1).put().toBuilder()
                .conditionExpression("attribute_not_exists(#pk)")
                .expressionAttributeNames(Map.of("#pk", "registry_key"))
                .expressionAttributeValues((Map<String, AttributeValue>) null)
                .build();
            items.set(1, TransactWriteItem.builder().put(put).build());
            return client.transactWriteItems(request.toBuilder().transactItems(items).build());
        }), config);
        assertThrows(TransactionCanceledException.class, () -> rejected.deactivateOnceIfCurrent(
            new DeactivationOperationCommand("cancelled", "tenant", "pipeline", 3000), headA).await().indefinitely());
        assertEquals(beforeCancel, rows());
        assertTrue(fresh().getDeactivationOperation("tenant", "pipeline", "cancelled").await().indefinitely().isEmpty());

        var receipt = fresh().deactivateOnceIfCurrent(
            new DeactivationOperationCommand("deact-a", "tenant", "pipeline", 3000), headA).await().indefinitely();
        var savedHead = row("activation-head:v1");

        // Corrupt deactivation head attribute fails closed across reads and writes.
        var corruptHead = new HashMap<>(savedHead);
        corruptHead.put("deactivation_id", av("tampered-id"));
        client.putItem(request -> request.tableName(table).item(corruptHead));
        var corruptRows = rows();
        assertThrows(IllegalStateException.class, () -> fresh().active("tenant", "pipeline").await().indefinitely());
        assertThrows(IllegalStateException.class, () -> fresh().currentActivationObservation("tenant", "pipeline").await().indefinitely());
        assertThrows(IllegalStateException.class, () -> fresh().activateOnce(
            new ActivationOperationCommand("blocked", releaseA, 4000)).await().indefinitely());
        assertEquals(corruptRows, rows());

        // Delete head + activation-v2 + activation-operation, leaving ONLY deactivation-operation:v1:* evidence.
        for (var r : rows()) {
            String sort = r.get("registry_sort").s();
            if (sort.equals("activation-head:v1") || sort.startsWith("activation-v2:") || sort.startsWith("activation-operation:v1:")) {
                client.deleteItem(del -> del.tableName(table).key(Map.of("registry_key", r.get("registry_key"), "registry_sort", r.get("registry_sort"))));
            }
        }
        var orphanRows = rows();
        assertEquals(receipt, fresh().getDeactivationOperation("tenant", "pipeline", "deact-a").await().indefinitely().orElseThrow());
        assertThrows(IllegalStateException.class, () -> fresh().active("tenant", "pipeline").await().indefinitely());
        assertThrows(IllegalStateException.class, () -> fresh().currentActivationObservation("tenant", "pipeline").await().indefinitely());
        assertThrows(IllegalStateException.class, () -> fresh().activateOnce(
            new ActivationOperationCommand("blocked-2", releaseA, 5000)).await().indefinitely());
        assertEquals(orphanRows, rows());
    }

    @Test
    void unknownCrossTenantAndPipelineDeactivationInquiryIsReadOnly() {
        var releaseA = release("release-a");
        fresh().register(releaseA).await().indefinitely();
        fresh().activateOnce(new ActivationOperationCommand("act-a", releaseA, 2000)).await().indefinitely();
        var headA = fresh().currentActivationObservation("tenant", "pipeline").await().indefinitely();
        fresh().deactivateOnceIfCurrent(new DeactivationOperationCommand("deact-a", "tenant", "pipeline", 3000), headA)
            .await().indefinitely();
        var before = rows();
        assertTrue(fresh().getDeactivationOperation("other", "pipeline", "deact-a").await().indefinitely().isEmpty());
        assertTrue(fresh().getDeactivationOperation("tenant", "other", "deact-a").await().indefinitely().isEmpty());
        assertTrue(fresh().getDeactivationOperation("tenant", "pipeline", "unknown").await().indefinitely().isEmpty());
        assertEquals(before, rows());
    }

    private DynamoPipelineReleaseRegistry fresh() {
        return new DynamoPipelineReleaseRegistry(client, config);
    }

    private Set<Map<String, AttributeValue>> rows() {
        return Set.copyOf(client.scan(ScanRequest.builder().tableName(table).consistentRead(true).build()).items());
    }

    private Map<String, AttributeValue> row(String sort) {
        return client.getItem(req -> req.tableName(table)
            .key(Map.of("registry_key", av("tenant#pipeline"), "registry_sort", av(sort)))
            .consistentRead(true)).item();
    }

    private long deactivationEvents() {
        return rows().stream().filter(r -> "DEACTIVATION".equals(r.get("record_type").s())).count();
    }

    private DynamoDbClient boundary(Function<TransactWriteItemsRequest, TransactWriteItemsResponse> transaction) {
        return (DynamoDbClient) Proxy.newProxyInstance(DynamoDbClient.class.getClassLoader(),
            new Class<?>[] { DynamoDbClient.class }, (proxy, method, args) -> {
                if (method.getName().equals("transactWriteItems") && args != null && args.length == 1
                    && args[0] instanceof TransactWriteItemsRequest request) {
                    return transaction.apply(request);
                }
                try {
                    return method.invoke(client, args);
                } catch (InvocationTargetException failure) {
                    throw failure.getCause();
                }
            });
    }

    private static java.util.concurrent.ExecutorService ownedExecutor(int count) {
        var context = Thread.currentThread().getContextClassLoader();
        return java.util.concurrent.Executors.newFixedThreadPool(count, task -> {
            var thread = new Thread(task, "deactivation-concurrency");
            thread.setContextClassLoader(context);
            return thread;
        });
    }

    private static AttributeValue av(String value) {
        return AttributeValue.builder().s(value).build();
    }

    private static PipelineReleaseRecord release(String version) {
        var artifact = new PipelineReleaseArtifactDescriptor("archive", "lambda-zip", "s3://releases/" + version,
            "sha256:" + "a".repeat(64), List.of(), List.of());
        var entry = new PipelineReleaseDeployment.Entry("action", "archive", "module", ".",
            "com.example.Action", "AWS_DURABLE_ACTION", List.of());
        var deployment = new PipelineReleaseDeployment("aws-durable", List.of(entry), List.of(), null);
        var descriptor = new PipelineReleaseDescriptor(2, "pipeline", "contract", version,
            "archive", List.of(artifact), deployment);
        return new PipelineReleaseRecord("tenant", "pipeline", "contract", version,
            PipelineReleaseStatus.REGISTERED, descriptor, artifact.artifactId(), artifact.digest(), artifact.uri(),
            10, artifact.digest(), null, 1000, 1000, 0);
    }

    private static PipelineReleaseEntryBinding entryBinding(PipelineReleaseRecord release) {
        return new PipelineReleaseEntryBinding(
            release.tenantId(),
            release.pipelineId(),
            release.contractVersion(),
            release.releaseVersion(),
            "action",
            release.primaryArtifactId(),
            release.primaryArtifactDigest(),
            "aws-lambda",
            "arn:aws:lambda:eu-west-1:123456789012:function:action:1",
            "code",
            "attempt-1");
    }
}
