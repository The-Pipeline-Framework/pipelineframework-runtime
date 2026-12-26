package org.pipelineframework.orchestrator.release;

import java.net.URI;
import java.time.Instant;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.UUID;
import jakarta.annotation.PreDestroy;

import io.smallrye.mutiny.Uni;
import io.smallrye.mutiny.infrastructure.Infrastructure;
import org.jboss.logging.Logger;
import org.pipelineframework.config.pipeline.PipelineJson;
import org.pipelineframework.orchestrator.PipelineOrchestratorConfig;
import software.amazon.awssdk.http.urlconnection.UrlConnectionHttpClient;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.dynamodb.DynamoDbClient;
import software.amazon.awssdk.services.dynamodb.model.AttributeValue;
import software.amazon.awssdk.services.dynamodb.model.ConditionCheck;
import software.amazon.awssdk.services.dynamodb.model.ConditionalCheckFailedException;
import software.amazon.awssdk.services.dynamodb.model.GetItemRequest;
import software.amazon.awssdk.services.dynamodb.model.GetItemResponse;
import software.amazon.awssdk.services.dynamodb.model.Put;
import software.amazon.awssdk.services.dynamodb.model.PutItemRequest;
import software.amazon.awssdk.services.dynamodb.model.QueryRequest;
import software.amazon.awssdk.services.dynamodb.model.QueryResponse;
import software.amazon.awssdk.services.dynamodb.model.TransactWriteItem;
import software.amazon.awssdk.services.dynamodb.model.TransactWriteItemsRequest;
import software.amazon.awssdk.services.dynamodb.model.TransactionCanceledException;

/**
 * DynamoDB-backed release registry that stores immutable release and activation records.
 *
 * <p>Activation head v1 requires a coordinated, quiesced reader/writer rollout: older binaries neither
 * fence their writes nor read this head. Before the first head write, reads retain the legacy
 * timestamp/Release ordering of unchanged legacy history. The first new write starts a separate
 * ordered-event sequence; it does not rewrite history or manufacture receipts for previous activations.
 * All activation writers in this binary, including the legacy API, then use the common CAS head.
 * Conditional deactivation advances the same ordered sequence with an immutable {@code DEACTIVATION}
 * event and a {@code DEACTIVATION_HEAD_V1} head without mutating or deleting registered releases,
 * entry bindings, or prior activation history; older readers/writers fail closed on that head type.
 * Rolling back to an older reader/writer after new writes is unsafe without a separately planned
 * migration. Actual activation and deactivation times are retained independently of sequence and
 * never synthesized. Operation receipts have no automatic expiry or key reuse; inquiry never mutates
 * any registry row.</p>
 */
public class DynamoPipelineReleaseRegistry implements PipelineReleaseRegistry {

    @Override
    public Uni<PipelineReleaseEntryBinding> registerEntryBinding(PipelineReleaseEntryBinding binding) {
        return blocking(() -> {
            binding.requireRelease(getReleaseRecord(binding.tenantId(), binding.pipelineId(), binding.releaseVersion(), Optional.empty())
                .orElseThrow(() -> new IllegalStateException("Entry binding requires a registered Release")));
            var item = new HashMap<>(key(binding.tenantId(), binding.pipelineId(), scopedSort(ENTRY_BINDING_PREFIX, binding.key())));
            item.put(RECORD_TYPE, avS(ENTRY_BINDING_TYPE));
            item.put(BINDING_JSON, avS(toJson(binding)));
            try {
                dynamoClient().putItem(PutItemRequest.builder().tableName(releaseTable()).item(item)
                    .conditionExpression("attribute_not_exists(#pk) AND attribute_not_exists(#sk)")
                    .expressionAttributeNames(Map.of("#pk", REGISTRY_KEY, "#sk", REGISTRY_SORT)).build());
                return binding;
            } catch (ConditionalCheckFailedException raced) {
                var existing = entryBindingBlocking(binding.tenantId(), binding.pipelineId(), binding.contractVersion(),
                    binding.releaseVersion(), binding.entryId()).orElseThrow(() ->
                        new IllegalStateException("Entry binding conflict lacks retained evidence"));
                if (!existing.equals(binding)) {
                    throw new IllegalStateException("Release entry is already bound to different deployment evidence");
                }
                return existing;
            }
        });
    }

    @Override
    public Uni<Optional<PipelineReleaseEntryBinding>> getEntryBinding(
        String tenant, String pipeline, String contract, String release, String entry) {
        return blocking(() -> entryBindingBlocking(tenant, pipeline, contract, release, entry));
    }

    private Optional<PipelineReleaseEntryBinding> entryBindingBlocking(
        String tenant, String pipeline, String contract, String release, String entry) {
        var identity = List.of(tenant, pipeline, contract, release, entry);
        var item = readItem(tenant, pipeline, scopedSort(ENTRY_BINDING_PREFIX, identity));
        if (item.isEmpty()) return Optional.empty();
        if (!ENTRY_BINDING_TYPE.equals(stringValue(item, RECORD_TYPE))) {
            throw new IllegalStateException("Unexpected entry binding record type");
        }
        var binding = fromJson(stringValue(item, BINDING_JSON), PipelineReleaseEntryBinding.class);
        if (!binding.key().equals(identity)) {
            throw new IllegalStateException("Entry binding does not match requested scope");
        }
        return Optional.of(binding);
    }

    @Override
    public boolean supportsCurrentActivationObservation() { return true; }

    @Override
    public Uni<CurrentActivationObservation> currentActivationObservation(String tenant, String pipeline) {
        return blocking(() -> {
            var head = readActivationHead(tenant, pipeline);
            if (head.isEmpty()) {
                return new CurrentActivationObservation(1, tenant, pipeline, legacyLatestActivation(tenant, pipeline).isPresent()
                    ? CurrentActivationObservation.State.LEGACY_UNKNOWN : CurrentActivationObservation.State.NONE, Optional.empty());
            }
            validateHead(head, tenant, pipeline);
            if (isDeactivatedHead(head)) {
                return new CurrentActivationObservation(1, tenant, pipeline, CurrentActivationObservation.State.NONE, Optional.empty());
            }
            var release = getReleaseRecord(tenant, pipeline, stringValue(head, RELEASE_VERSION), Optional.empty())
                .orElseThrow(() -> new IllegalStateException("Current activation lacks immutable registered Release"));
            return new CurrentActivationObservation(1, tenant, pipeline, CurrentActivationObservation.State.IDENTIFIED,
                Optional.of(new CurrentActivationEvent(stringValue(head, ACTIVATION_ID), release.contractVersion(), release.releaseVersion(),
                    PipelineReleaseEvidence.from(release), longValue(head, ACTIVATED_AT_EPOCH_MS))));
        });
    }
    private static final Logger LOG = Logger.getLogger(DynamoPipelineReleaseRegistry.class);

    private static final String REGISTRY_KEY = "registry_key";
    private static final String REGISTRY_SORT = "registry_sort";
    private static final String RECORD_TYPE = "record_type";
    private static final String RECORD_TYPE_RELEASE = "RELEASE";
    private static final String RECORD_TYPE_ACTIVATION = "ACTIVATION";
    private static final String RECORD_TYPE_DEACTIVATION = "DEACTIVATION";
    private static final String RELEASE_PREFIX = "release:";
    private static final String ACTIVATION_PREFIX = "activation:";
    private static final String HEAD_SORT = "activation-head:v1";
    private static final String HEAD_TYPE = "ACTIVATION_HEAD_V1";
    private static final String DEACTIVATED_HEAD_TYPE = "DEACTIVATION_HEAD_V1";
    private static final String OPERATION_TYPE = "ACTIVATION_OPERATION_V1";
    private static final String DEACTIVATION_OPERATION_PREFIX = "deactivation-operation:v1:";
    private static final String DEACTIVATION_OPERATION_TYPE = "DEACTIVATION_OPERATION_V1";
    private static final String EXPECTED_ACTIVATION_ID = "expected_activation_id";
    private static final String ENTRY_BINDING_PREFIX = "entry-binding:v1:";
    private static final String ENTRY_BINDING_TYPE = "ENTRY_BINDING_V1";
    private static final String BINDING_JSON = "binding_json";
    private static final String SEQUENCE = "activation_sequence";
    private static final String RECEIPT_JSON = "receipt_json";
    private static final String ACTIVATION_ID = "activation_id";
    private static final String DEACTIVATION_ID = "deactivation_id";
    private static final String DEACTIVATED_ACTIVATION_ID = "deactivated_activation_id";
    private static final String DEACTIVATED_RELEASE_VERSION = "deactivated_release_version";
    private static final String DEACTIVATED_AT_EPOCH_MS = "deactivated_at_epoch_ms";
    private static final String TENANT_ID = "tenant_id";
    private static final String PIPELINE_ID = "pipeline_id";
    private static final String CONTRACT_VERSION = "contract_version";
    private static final String RELEASE_VERSION = "release_version";
    private static final String PRIMARY_ARTIFACT_ID = "primary_artifact_id";
    private static final String PRIMARY_ARTIFACT_DIGEST = "primary_artifact_digest";
    private static final String PRIMARY_ARTIFACT_URI = "primary_artifact_uri";
    private static final String LEGACY_PRIMARY_ARTIFACT_PATH = "primary_artifact_path";
    private static final String PRIMARY_ARTIFACT_SIZE_BYTES = "primary_artifact_size_bytes";
    private static final String PRIMARY_ARTIFACT_CHECKSUM = "primary_artifact_checksum";
    private static final String DESCRIPTOR_JSON = "descriptor_json";
    private static final String CONTRACT_JSON = "contract_json";
    private static final String CREATED_AT_EPOCH_MS = "created_at_epoch_ms";
    private static final String UPDATED_AT_EPOCH_MS = "updated_at_epoch_ms";
    private static final String ACTIVATED_AT_EPOCH_MS = "activated_at_epoch_ms";

    private final PipelineOrchestratorConfig explicitConfig;
    private final boolean ownsClient;
    private volatile PipelineOrchestratorConfig orchestratorConfig;
    private volatile DynamoDbClient client;

    public DynamoPipelineReleaseRegistry() {
        this(null);
    }

    public DynamoPipelineReleaseRegistry(PipelineOrchestratorConfig orchestratorConfig) {
        this.explicitConfig = orchestratorConfig;
        this.orchestratorConfig = orchestratorConfig;
        this.ownsClient = true;
    }

    /** Uses a caller-owned client, including its scoped credentials, for all registry operations. */
    public DynamoPipelineReleaseRegistry(DynamoDbClient client, PipelineOrchestratorConfig orchestratorConfig) {
        this.explicitConfig = orchestratorConfig;
        this.orchestratorConfig = orchestratorConfig;
        this.client = java.util.Objects.requireNonNull(client, "client");
        this.ownsClient = false;
    }

    @Override
    public Uni<PipelineReleaseRecord> register(PipelineReleaseRecord record) {
        return blocking(() -> registerBlocking(record));
    }

    @Override
    public Uni<List<PipelineReleaseRecord>> list(String tenantId, String pipelineId) {
        return blocking(() -> listBlocking(tenantId, pipelineId));
    }

    @Override
    public Uni<Optional<PipelineReleaseRecord>> get(String tenantId, String pipelineId, String releaseVersion) {
        return blocking(() -> getBlocking(tenantId, pipelineId, releaseVersion));
    }

    @Override
    public Uni<Optional<PipelineReleaseRecord>> active(String tenantId, String pipelineId) {
        return blocking(() -> activeBlocking(tenantId, pipelineId));
    }

    @Override
    public Uni<Optional<PipelineReleaseRecord>> activate(
        String tenantId,
        String pipelineId,
        String releaseVersion,
        long nowEpochMs) {
        return blocking(() -> activateBlocking(tenantId, pipelineId, releaseVersion, nowEpochMs));
    }

    @Override
    public boolean supportsActivationOperations() {
        return true;
    }

    @Override
    public Uni<ActivationOperationReceipt> activateOnce(ActivationOperationCommand command) {
        return activateOnce(command, null);
    }

    @Override
    public Uni<ActivationOperationReceipt> activateOnceIfCurrent(
        ActivationOperationCommand command, CurrentActivationObservation expected) {
        return Uni.createFrom().deferred(() -> activateOnce(command, ActivationPrecondition.from(command, expected)));
    }

    private Uni<ActivationOperationReceipt> activateOnce(ActivationOperationCommand command, String expected) {
        return blocking(() -> {
            PipelineReleaseRecord release = command.release();
            var existing = replayActivation(command, expected);
            if (existing.isPresent()) {
                return existing.orElseThrow();
            }
            PipelineReleaseRecord registered = getReleaseRecord(release.tenantId(), release.pipelineId(),
                release.releaseVersion(), Optional.empty()).orElseThrow(() ->
                    new IllegalStateException("Activation requires a registered Release"));
            if (!PipelineReleaseRecordMetadata.sameImmutableMetadata(registered, release)) {
                throw new IllegalStateException("Activation requires matching immutable registered metadata");
            }
            ActivationOperationReceipt receipt = new ActivationOperationReceipt(1, command.operationKey(),
                UUID.randomUUID().toString(), release.tenantId(), release.pipelineId(), release.contractVersion(),
                release.releaseVersion(), PipelineReleaseEvidence.from(registered), command.activatedAtEpochMs());
            return writeActivation(registered, command.activatedAtEpochMs(), Optional.of(receipt), expected).orElseThrow();
        });
    }

    @Override
    public Uni<Optional<ActivationOperationReceipt>> getActivationOperation(
        String tenantId, String pipelineId, String operationKey) {
        return blocking(() -> operationBlocking(tenantId, pipelineId, operationKey).map(StoredActivationOperation::receipt));
    }

    @Override
    public Uni<DeactivationOperationReceipt> deactivateOnceIfCurrent(
        DeactivationOperationCommand command, CurrentActivationObservation expected) {
        return Uni.createFrom().deferred(() -> {
            CurrentActivationEvent expectedEvent = ActivationPrecondition.forDeactivation(command, expected);
            return blocking(() -> deactivateBlocking(command, expectedEvent));
        });
    }

    @Override
    public Uni<Optional<DeactivationOperationReceipt>> getDeactivationOperation(
        String tenantId, String pipelineId, String operationKey) {
        return blocking(() -> deactivationOperationBlocking(tenantId, pipelineId, operationKey)
            .map(StoredDeactivationOperation::receipt));
    }

    @PreDestroy
    void closeClient() {
        if (!ownsClient) {
            return;
        }
        DynamoDbClient active = client;
        if (active == null) {
            return;
        }
        synchronized (this) {
            active = client;
            if (active == null) {
                return;
            }
            try {
                active.close();
            } catch (Exception e) {
                LOG.debug("Failed closing DynamoDB client during shutdown.", e);
            } finally {
                client = null;
            }
        }
    }

    private PipelineReleaseRecord registerBlocking(PipelineReleaseRecord record) {
        Optional<PipelineReleaseRecord> existing = getBlocking(
            record.tenantId(),
            record.pipelineId(),
            record.releaseVersion());
        if (existing.isPresent()) {
            PipelineReleaseRecord current = existing.get();
            if (!PipelineReleaseRecordMetadata.sameImmutableMetadata(current, record)) {
                throw new IllegalStateException("Release version is already registered with different metadata");
            }
            return current;
        }
        try {
            dynamoClient().putItem(PutItemRequest.builder()
                .tableName(releaseTable())
                .item(toReleaseItem(record))
                .conditionExpression("attribute_not_exists(#pk) AND attribute_not_exists(#sk)")
                .expressionAttributeNames(Map.of("#pk", REGISTRY_KEY, "#sk", REGISTRY_SORT))
                .build());
            return record;
        } catch (ConditionalCheckFailedException ignored) {
            PipelineReleaseRecord current = getBlocking(record.tenantId(), record.pipelineId(), record.releaseVersion())
                .orElseThrow(() -> new IllegalStateException("Release registration lost race but no record was found"));
            if (!PipelineReleaseRecordMetadata.sameImmutableMetadata(current, record)) {
                throw new IllegalStateException("Release version is already registered with different metadata");
            }
            return current;
        }
    }

    private List<PipelineReleaseRecord> listBlocking(String tenantId, String pipelineId) {
        Optional<ActivationEvent> active = latestActivation(tenantId, pipelineId);
        return queryAllRecords(tenantId, pipelineId, RELEASE_PREFIX, true).stream()
            .filter(item -> RECORD_TYPE_RELEASE.equals(stringValue(item, RECORD_TYPE)))
            .map(item -> toReleaseRecord(item, active))
            .sorted(Comparator.comparingLong(PipelineReleaseRecord::createdAtEpochMs))
            .toList();
    }

    private Optional<PipelineReleaseRecord> getBlocking(String tenantId, String pipelineId, String releaseVersion) {
        return getReleaseRecord(tenantId, pipelineId, releaseVersion, latestActivation(tenantId, pipelineId));
    }

    private Optional<PipelineReleaseRecord> getReleaseRecord(
        String tenantId,
        String pipelineId,
        String releaseVersion,
        Optional<ActivationEvent> active) {
        Map<String, AttributeValue> item = dynamoClient().getItem(GetItemRequest.builder()
            .tableName(releaseTable())
            .key(key(tenantId, pipelineId, releaseSort(releaseVersion)))
            .consistentRead(true)
            .build()).item();
        if (item == null || item.isEmpty()) {
            return Optional.empty();
        }
        if (!tenantId.equals(stringValue(item, TENANT_ID)) || !pipelineId.equals(stringValue(item, PIPELINE_ID))
            || !releaseVersion.equals(stringValue(item, RELEASE_VERSION))) {
            throw new IllegalStateException("Registered Release scope mismatch");
        }
        return Optional.of(toReleaseRecord(item, active));
    }

    private Optional<PipelineReleaseRecord> activeBlocking(String tenantId, String pipelineId) {
        Optional<ActivationEvent> activation = latestActivation(tenantId, pipelineId);
        if (activation.isEmpty()) {
            return Optional.empty();
        }
        return getReleaseRecord(tenantId, pipelineId, activation.get().releaseVersion(), activation)
            .map(record -> record.withStatus(PipelineReleaseStatus.ACTIVE, activation.get().activatedAtEpochMs()));
    }

    private Optional<PipelineReleaseRecord> activateBlocking(
        String tenantId,
        String pipelineId,
        String releaseVersion,
        long nowEpochMs) {
        Optional<PipelineReleaseRecord> existing = getReleaseRecord(tenantId, pipelineId, releaseVersion, Optional.empty());
        if (existing.isEmpty()) {
            return Optional.empty();
        }
        writeActivation(existing.get(), nowEpochMs, Optional.empty());
        return Optional.of(existing.get().withStatus(PipelineReleaseStatus.ACTIVE, nowEpochMs));
    }

    private Optional<ActivationEvent> latestActivation(String tenantId, String pipelineId) {
        Map<String, AttributeValue> head = readActivationHead(tenantId, pipelineId);
        if (!head.isEmpty()) {
            validateHead(head, tenantId, pipelineId);
            if (isDeactivatedHead(head)) {
                return Optional.empty();
            }
            return Optional.of(new ActivationEvent(stringValue(head, RELEASE_VERSION), longValue(head, ACTIVATED_AT_EPOCH_MS)));
        }
        return legacyLatestActivation(tenantId, pipelineId);
    }

    private Optional<ActivationEvent> legacyLatestActivation(String tenantId, String pipelineId) {
        return queryRecords(tenantId, pipelineId, ACTIVATION_PREFIX, false).items().stream()
            .filter(item -> RECORD_TYPE_ACTIVATION.equals(stringValue(item, RECORD_TYPE)))
            .findFirst()
            .map(item -> new ActivationEvent(
                stringValue(item, RELEASE_VERSION),
                longValue(item, ACTIVATED_AT_EPOCH_MS)));
    }

    private Optional<ActivationOperationReceipt> writeActivation(PipelineReleaseRecord release, long now,
        Optional<ActivationOperationReceipt> receipt) {
        return writeActivation(release, now, receipt, null);
    }

    private Optional<ActivationOperationReceipt> writeActivation(PipelineReleaseRecord release, long now,
        Optional<ActivationOperationReceipt> receipt, String expected) {
        String tenant = release.tenantId();
        String pipeline = release.pipelineId();
        ActivationEvent event = new ActivationEvent(release.releaseVersion(), now);
        String activationId = receipt.map(ActivationOperationReceipt::activationId).orElseGet(() -> UUID.randomUUID().toString());
        var command = receipt.map(value -> new ActivationOperationCommand(value.operationKey(), release, now));
        for (int attempt = 0; attempt < 32; attempt++) {
            Map<String, AttributeValue> registeredSnapshot = activationReleaseSnapshot(release);
            Map<String, AttributeValue> previous = readActivationHead(tenant, pipeline);
            long sequence = 1;
            String previousType = "";
            String previousId = "";
            if (!previous.isEmpty()) {
                validateHead(previous, tenant, pipeline);
                sequence = Math.addExact(longValue(previous, SEQUENCE), 1);
                previousType = stringValue(previous, RECORD_TYPE);
                previousId = HEAD_TYPE.equals(previousType) ? stringValue(previous, ACTIVATION_ID) : "";
            }
            // Retained legacy history is read-only. Older writers must be quiesced before first new write.
            boolean legacyUnknown = previous.isEmpty() && legacyLatestActivation(tenant, pipeline).isPresent();
            if (!ActivationPrecondition.matches(expected, previousId, legacyUnknown)) {
                // Another exact retry may have committed between the first operation lookup and this head read.
                var replay = command.flatMap(value -> replayActivation(value, expected));
                if (replay.isPresent()) {
                    return replay;
                }
                ActivationPrecondition.requireMatch(expected, previousId, legacyUnknown);
            }
            Map<String, AttributeValue> nextHead = new HashMap<>(toActivationItem(tenant, pipeline, event));
            nextHead.put(REGISTRY_SORT, avS(HEAD_SORT));
            nextHead.put(RECORD_TYPE, avS(HEAD_TYPE));
            nextHead.put(SEQUENCE, avN(sequence));
            nextHead.put(ACTIVATION_ID, avS(activationId));
            Map<String, AttributeValue> orderedEvent = new HashMap<>(toActivationItem(tenant, pipeline, event));
            orderedEvent.put(REGISTRY_SORT, avS("activation-v2:" + String.format("%019d", sequence)));
            orderedEvent.put(SEQUENCE, avN(sequence));
            orderedEvent.put(ACTIVATION_ID, avS(activationId));
            List<TransactWriteItem> writes = new ArrayList<>();
            writes.add(TransactWriteItem.builder().conditionCheck(activationReleaseCondition(release, registeredSnapshot)).build());
            writes.add(absentPut(orderedEvent));
            Put.Builder headPut = Put.builder().tableName(releaseTable()).item(nextHead);
            if (previous.isEmpty()) {
                headPut.conditionExpression("attribute_not_exists(#pk) AND attribute_not_exists(#sk)")
                    .expressionAttributeNames(Map.of("#pk", REGISTRY_KEY, "#sk", REGISTRY_SORT));
            } else {
                headPut.conditionExpression("#sequence = :previous AND #type = :type")
                    .expressionAttributeNames(Map.of("#sequence", SEQUENCE, "#type", RECORD_TYPE))
                    .expressionAttributeValues(Map.of(":previous", avN(sequence - 1), ":type", avS(previousType)));
            }
            writes.add(TransactWriteItem.builder().put(headPut.build()).build());
            receipt.ifPresent(value -> {
                Map<String, AttributeValue> operationItem = new HashMap<>(Map.of(
                    REGISTRY_KEY, avS(partitionKey(tenant, pipeline)), REGISTRY_SORT, avS(operationSort(tenant, pipeline, value.operationKey())),
                    RECORD_TYPE, avS(OPERATION_TYPE), RECEIPT_JSON, avS(toJson(value))));
                if (expected != null) {
                    operationItem.put(EXPECTED_ACTIVATION_ID, avS(expected));
                }
                writes.add(absentPut(operationItem));
            });
            try {
                dynamoClient().transactWriteItems(TransactWriteItemsRequest.builder().transactItems(writes).build());
                return receipt;
            } catch (TransactionCanceledException conflict) {
                var reasons = conflict.cancellationReasons();
                // The first transaction member verifies the immutable registered Release.
                if (!reasons.isEmpty() && "ConditionalCheckFailed".equals(reasons.getFirst().code())) throw conflict;
                var winner = command.flatMap(value -> replayActivation(value, expected));
                if (winner.isPresent()) {
                    return winner;
                }
                if (reasons.stream().anyMatch(reason -> "TransactionConflict".equals(reason.code())
                    || "ThrottlingError".equals(reason.code()))) {
                    try { Thread.sleep(Math.min(50L, 2L * (attempt + 1))); }
                    catch (InterruptedException interrupted) {
                        Thread.currentThread().interrupt();
                        throw new IllegalStateException("Activation contention retry interrupted", interrupted);
                    }
                    continue;
                }
                Map<String, AttributeValue> current = readItem(tenant, pipeline, HEAD_SORT);
                if (current.equals(previous)) {
                    throw conflict;
                }
            }
        }
        throw new IllegalStateException("Activation head remained contended; no effect inferred");
    }

    private DeactivationOperationReceipt deactivateBlocking(
        DeactivationOperationCommand command,
        CurrentActivationEvent expectedEvent) {
        String tenant = command.tenantId();
        String pipeline = command.pipelineId();
        var existing = replayDeactivation(command, expectedEvent);
        if (existing.isPresent()) {
            return existing.orElseThrow();
        }
        String deactivationId = UUID.randomUUID().toString();
        for (int attempt = 0; attempt < 32; attempt++) {
            Map<String, AttributeValue> previous = readActivationHead(tenant, pipeline);
            boolean legacyUnknown = previous.isEmpty() && legacyLatestActivation(tenant, pipeline).isPresent();
            if (previous.isEmpty()) {
                var replay = replayDeactivation(command, expectedEvent);
                if (replay.isPresent()) {
                    return replay.orElseThrow();
                }
                ActivationPrecondition.requireMatch(expectedEvent.activationId(), "", legacyUnknown);
            }
            validateHead(previous, tenant, pipeline);
            boolean activeHead = HEAD_TYPE.equals(stringValue(previous, RECORD_TYPE));
            String previousId = activeHead ? stringValue(previous, ACTIVATION_ID) : "";
            if (!ActivationPrecondition.matches(expectedEvent.activationId(), previousId, false)) {
                var replay = replayDeactivation(command, expectedEvent);
                if (replay.isPresent()) {
                    return replay.orElseThrow();
                }
                ActivationPrecondition.requireMatch(expectedEvent.activationId(), previousId, false);
            }
            if (!expectedEvent.releaseVersion().equals(stringValue(previous, RELEASE_VERSION))
                || expectedEvent.activatedAtEpochMs() != longValue(previous, ACTIVATED_AT_EPOCH_MS)) {
                throw new IllegalStateException("Expected activation metadata does not match the current activation head");
            }
            PipelineReleaseRecord registered = getReleaseRecord(tenant, pipeline, expectedEvent.releaseVersion(), Optional.empty())
                .orElseThrow(() -> new IllegalStateException("Current activation lacks immutable registered Release"));
            if (!expectedEvent.contractVersion().equals(registered.contractVersion())
                || !expectedEvent.immutableReleaseIdentity().equals(PipelineReleaseEvidence.from(registered))) {
                throw new IllegalStateException("Expected activation Release evidence does not match the registered Release");
            }
            long sequence = Math.addExact(longValue(previous, SEQUENCE), 1);
            DeactivationOperationReceipt receipt = new DeactivationOperationReceipt(
                1,
                command.operationKey(),
                deactivationId,
                tenant,
                pipeline,
                expectedEvent.activationId(),
                registered.contractVersion(),
                registered.releaseVersion(),
                PipelineReleaseEvidence.from(registered),
                command.deactivatedAtEpochMs());
            Map<String, AttributeValue> orderedEvent = toDeactivationEventItem(tenant, pipeline, sequence, receipt);
            Map<String, AttributeValue> nextHead = toDeactivatedHeadItem(tenant, pipeline, sequence, receipt);
            Map<String, AttributeValue> operationItem = Map.of(
                REGISTRY_KEY, avS(partitionKey(tenant, pipeline)),
                REGISTRY_SORT, avS(deactivationOperationSort(tenant, pipeline, command.operationKey())),
                RECORD_TYPE, avS(DEACTIVATION_OPERATION_TYPE),
                RECEIPT_JSON, avS(toJson(receipt)),
                EXPECTED_ACTIVATION_ID, avS(expectedEvent.activationId()));
            Put headPut = Put.builder()
                .tableName(releaseTable())
                .item(nextHead)
                .conditionExpression("#sequence = :previous AND #type = :type AND #activationId = :expectedActivationId")
                .expressionAttributeNames(Map.of(
                    "#sequence", SEQUENCE,
                    "#type", RECORD_TYPE,
                    "#activationId", ACTIVATION_ID))
                .expressionAttributeValues(Map.of(
                    ":previous", avN(sequence - 1),
                    ":type", avS(HEAD_TYPE),
                    ":expectedActivationId", avS(expectedEvent.activationId())))
                .build();
            List<TransactWriteItem> writes = List.of(
                absentPut(orderedEvent),
                TransactWriteItem.builder().put(headPut).build(),
                absentPut(operationItem));
            try {
                dynamoClient().transactWriteItems(TransactWriteItemsRequest.builder().transactItems(writes).build());
                return receipt;
            } catch (TransactionCanceledException conflict) {
                var reasons = conflict.cancellationReasons();
                var winner = replayDeactivation(command, expectedEvent);
                if (winner.isPresent()) {
                    return winner.orElseThrow();
                }
                if (reasons.stream().anyMatch(reason -> "TransactionConflict".equals(reason.code())
                    || "ThrottlingError".equals(reason.code()))) {
                    try {
                        Thread.sleep(Math.min(50L, 2L * (attempt + 1)));
                    } catch (InterruptedException interrupted) {
                        Thread.currentThread().interrupt();
                        throw new IllegalStateException("Deactivation contention retry interrupted", interrupted);
                    }
                    continue;
                }
                Map<String, AttributeValue> current = readItem(tenant, pipeline, HEAD_SORT);
                if (current.equals(previous)) {
                    throw conflict;
                }
            }
        }
        throw new IllegalStateException("Activation head remained contended; no effect inferred");
    }

    private Map<String, AttributeValue> toDeactivationEventItem(
        String tenantId,
        String pipelineId,
        long sequence,
        DeactivationOperationReceipt receipt) {
        return Map.ofEntries(
            Map.entry(REGISTRY_KEY, avS(partitionKey(tenantId, pipelineId))),
            Map.entry(REGISTRY_SORT, avS("activation-v2:" + String.format("%019d", sequence))),
            Map.entry(RECORD_TYPE, avS(RECORD_TYPE_DEACTIVATION)),
            Map.entry(TENANT_ID, avS(tenantId)),
            Map.entry(PIPELINE_ID, avS(pipelineId)),
            Map.entry(SEQUENCE, avN(sequence)),
            Map.entry(DEACTIVATION_ID, avS(receipt.deactivationId())),
            Map.entry(DEACTIVATED_ACTIVATION_ID, avS(receipt.deactivatedActivationId())),
            Map.entry(DEACTIVATED_RELEASE_VERSION, avS(receipt.deactivatedReleaseVersion())),
            Map.entry(DEACTIVATED_AT_EPOCH_MS, avN(receipt.deactivatedAtEpochMs())));
    }

    private Map<String, AttributeValue> toDeactivatedHeadItem(
        String tenantId,
        String pipelineId,
        long sequence,
        DeactivationOperationReceipt receipt) {
        return Map.ofEntries(
            Map.entry(REGISTRY_KEY, avS(partitionKey(tenantId, pipelineId))),
            Map.entry(REGISTRY_SORT, avS(HEAD_SORT)),
            Map.entry(RECORD_TYPE, avS(DEACTIVATED_HEAD_TYPE)),
            Map.entry(TENANT_ID, avS(tenantId)),
            Map.entry(PIPELINE_ID, avS(pipelineId)),
            Map.entry(SEQUENCE, avN(sequence)),
            Map.entry(DEACTIVATION_ID, avS(receipt.deactivationId())),
            Map.entry(DEACTIVATED_ACTIVATION_ID, avS(receipt.deactivatedActivationId())),
            Map.entry(DEACTIVATED_RELEASE_VERSION, avS(receipt.deactivatedReleaseVersion())),
            Map.entry(DEACTIVATED_AT_EPOCH_MS, avN(receipt.deactivatedAtEpochMs())));
    }

    private Map<String, AttributeValue> activationReleaseSnapshot(PipelineReleaseRecord selected) {
        Map<String, AttributeValue> item = readItem(selected.tenantId(), selected.pipelineId(), releaseSort(selected.releaseVersion()));
        if (item == null || item.isEmpty()) {
            throw new IllegalStateException("Activation requires a registered Release");
        }
        if (!partitionKey(selected.tenantId(), selected.pipelineId()).equals(stringValue(item, REGISTRY_KEY))
            || !releaseSort(selected.releaseVersion()).equals(stringValue(item, REGISTRY_SORT))
            || !RECORD_TYPE_RELEASE.equals(stringValue(item, RECORD_TYPE))
            || !selected.tenantId().equals(stringValue(item, TENANT_ID))
            || !selected.pipelineId().equals(stringValue(item, PIPELINE_ID))
            || !selected.releaseVersion().equals(stringValue(item, RELEASE_VERSION))) {
            throw new IllegalStateException("Registered Release scope mismatch");
        }
        if (!PipelineReleaseRecordMetadata.sameImmutableMetadata(selected, toReleaseRecord(item, Optional.empty()))) {
            throw new IllegalStateException("Activation requires matching immutable registered metadata");
        }
        return Map.copyOf(item);
    }

    private ConditionCheck activationReleaseCondition(PipelineReleaseRecord release, Map<String, AttributeValue> snapshot) {
        // CAS the observed representation after semantic validation. Re-serializing a decoded map is not byte identity.
        List<String> attributes = List.of(REGISTRY_KEY, REGISTRY_SORT, RECORD_TYPE, TENANT_ID, PIPELINE_ID,
            RELEASE_VERSION, CONTRACT_VERSION, DESCRIPTOR_JSON, CONTRACT_JSON, PRIMARY_ARTIFACT_ID,
            PRIMARY_ARTIFACT_DIGEST, PRIMARY_ARTIFACT_SIZE_BYTES, PRIMARY_ARTIFACT_CHECKSUM,
            PRIMARY_ARTIFACT_URI, LEGACY_PRIMARY_ARTIFACT_PATH);
        Map<String, String> names = new HashMap<>();
        Map<String, AttributeValue> values = new HashMap<>();
        List<String> predicates = new ArrayList<>();
        for (int index = 0; index < attributes.size(); index++) {
            String attribute = attributes.get(index);
            String name = "#release" + index;
            names.put(name, attribute);
            if (snapshot.containsKey(attribute)) {
                String value = ":release" + index;
                values.put(value, snapshot.get(attribute));
                predicates.add(name + " = " + value);
            } else {
                predicates.add("attribute_not_exists(" + name + ")");
            }
        }
        return ConditionCheck.builder().tableName(releaseTable())
            .key(key(release.tenantId(), release.pipelineId(), releaseSort(release.releaseVersion())))
            .conditionExpression(String.join(" AND ", predicates)).expressionAttributeNames(names)
            .expressionAttributeValues(values).build();
    }

    private TransactWriteItem absentPut(Map<String, AttributeValue> item) {
        return TransactWriteItem.builder().put(Put.builder().tableName(releaseTable()).item(item)
            .conditionExpression("attribute_not_exists(#pk) AND attribute_not_exists(#sk)")
            .expressionAttributeNames(Map.of("#pk", REGISTRY_KEY, "#sk", REGISTRY_SORT)).build()).build();
    }

    private Map<String, AttributeValue> readItem(String tenant, String pipeline, String sort) {
        return dynamoClient().getItem(GetItemRequest.builder().tableName(releaseTable())
            .key(key(tenant, pipeline, sort)).consistentRead(true).build()).item();
    }

    private Map<String, AttributeValue> readActivationHead(String tenant, String pipeline) {
        Map<String, AttributeValue> head = readItem(tenant, pipeline, HEAD_SORT);
        if (head.isEmpty() && (hasNamespaceEvidence(tenant, pipeline, "activation-v2:")
            || hasNamespaceEvidence(tenant, pipeline, "activation-operation:v1:")
            || hasNamespaceEvidence(tenant, pipeline, DEACTIVATION_OPERATION_PREFIX))) {
            // A legitimate concurrent first commit may have appeared after the initial absent read.
            head = readItem(tenant, pipeline, HEAD_SORT);
            if (head.isEmpty()) {
                throw new IllegalStateException("Retained activation evidence exists without its ordered head");
            }
        }
        return head;
    }

    private boolean hasNamespaceEvidence(String tenant, String pipeline, String prefix) {
        return !dynamoClient().query(QueryRequest.builder().tableName(releaseTable())
            .keyConditionExpression("#pk = :pk AND begins_with(#sk, :prefix)")
            .expressionAttributeNames(Map.of("#pk", REGISTRY_KEY, "#sk", REGISTRY_SORT))
            .expressionAttributeValues(Map.of(":pk", avS(partitionKey(tenant, pipeline)), ":prefix", avS(prefix)))
            .consistentRead(true).limit(1).build()).items().isEmpty();
    }

    /** Replays immutable evidence before looking at the current activation head. */
    private Optional<ActivationOperationReceipt> replayActivation(ActivationOperationCommand command, String expected) {
        var release = command.release();
        return operationBlocking(release.tenantId(), release.pipelineId(), command.operationKey()).map(operation -> {
            operation.receipt().requireIntent(command);
            ActivationPrecondition.requireReplay(operation.expectedActivationId(), expected);
            return operation.receipt();
        });
    }

    private Optional<StoredActivationOperation> operationBlocking(String tenant, String pipeline, String operationKey) {
        Map<String, AttributeValue> item = readItem(tenant, pipeline, operationSort(tenant, pipeline, operationKey));
        if (item.isEmpty()) {
            return Optional.empty();
        }
        if (!OPERATION_TYPE.equals(stringValue(item, RECORD_TYPE))) {
            throw new IllegalStateException("Unknown activation operation record type");
        }
        ActivationOperationReceipt receipt = fromJson(stringValue(item, RECEIPT_JSON), ActivationOperationReceipt.class);
        if (!receipt.tenantId().equals(tenant) || !receipt.pipelineId().equals(pipeline) || !receipt.operationKey().equals(operationKey)) {
            throw new IllegalStateException("Activation operation scope mismatch");
        }
        String expected = null;
        if (item.containsKey(EXPECTED_ACTIVATION_ID)) {
            expected = item.get(EXPECTED_ACTIVATION_ID).s();
            if (expected == null) {
                throw new IllegalStateException("Invalid activation operation expected head");
            }
        }
        return Optional.of(new StoredActivationOperation(receipt, expected));
    }

    private record StoredActivationOperation(ActivationOperationReceipt receipt, String expectedActivationId) {}

    private Optional<DeactivationOperationReceipt> replayDeactivation(
        DeactivationOperationCommand command,
        CurrentActivationEvent expectedEvent) {
        return deactivationOperationBlocking(command.tenantId(), command.pipelineId(), command.operationKey())
            .map(operation -> {
                operation.receipt().requireIntent(command, expectedEvent);
                ActivationPrecondition.requireReplay(operation.expectedActivationId(), expectedEvent.activationId());
                return operation.receipt();
            });
    }

    private Optional<StoredDeactivationOperation> deactivationOperationBlocking(
        String tenant, String pipeline, String operationKey) {
        Map<String, AttributeValue> item = readItem(tenant, pipeline, deactivationOperationSort(tenant, pipeline, operationKey));
        if (item.isEmpty()) {
            return Optional.empty();
        }
        if (!DEACTIVATION_OPERATION_TYPE.equals(stringValue(item, RECORD_TYPE))) {
            throw new IllegalStateException("Unknown deactivation operation record type");
        }
        DeactivationOperationReceipt receipt = fromJson(stringValue(item, RECEIPT_JSON), DeactivationOperationReceipt.class);
        if (!receipt.tenantId().equals(tenant) || !receipt.pipelineId().equals(pipeline)
            || !receipt.operationKey().equals(operationKey)) {
            throw new IllegalStateException("Deactivation operation scope mismatch");
        }
        String expected = stringValue(item, EXPECTED_ACTIVATION_ID);
        if (!receipt.deactivatedActivationId().equals(expected)) {
            throw new IllegalStateException("Deactivation operation expected head disagrees with receipt");
        }
        return Optional.of(new StoredDeactivationOperation(receipt, expected));
    }

    private record StoredDeactivationOperation(DeactivationOperationReceipt receipt, String expectedActivationId) {}

    private static String operationSort(String tenant, String pipeline, String operationKey) {
        if (operationKey == null || operationKey.isBlank()) {
            throw new IllegalArgumentException("operationKey must not be blank");
        }
        return scopedSort("activation-operation:v1:", List.of(tenant, pipeline, operationKey));
    }

    private static String deactivationOperationSort(String tenant, String pipeline, String operationKey) {
        if (tenant == null || tenant.isBlank()) {
            throw new IllegalArgumentException("tenantId must not be blank");
        }
        if (pipeline == null || pipeline.isBlank()) {
            throw new IllegalArgumentException("pipelineId must not be blank");
        }
        if (operationKey == null || operationKey.isBlank()) {
            throw new IllegalArgumentException("operationKey must not be blank");
        }
        return scopedSort(DEACTIVATION_OPERATION_PREFIX, List.of(tenant, pipeline, operationKey));
    }

    /** Hashes a structured identity to keep the storage key bounded and unambiguous. */
    private static String scopedSort(String prefix, List<String> identity) {
        try {
            byte[] bytes = PipelineJson.mapper().writeValueAsBytes(identity);
            return prefix + java.util.HexFormat.of().formatHex(
                java.security.MessageDigest.getInstance("SHA-256").digest(bytes));
        } catch (Exception failure) {
            throw new IllegalArgumentException("Invalid registry scope", failure);
        }
    }

    private boolean isDeactivatedHead(Map<String, AttributeValue> head) {
        return DEACTIVATED_HEAD_TYPE.equals(stringValue(head, RECORD_TYPE));
    }

    private void validateHead(Map<String, AttributeValue> head, String tenant, String pipeline) {
        String recordType = stringValue(head, RECORD_TYPE);
        if ((!HEAD_TYPE.equals(recordType) && !DEACTIVATED_HEAD_TYPE.equals(recordType))
            || !tenant.equals(stringValue(head, TENANT_ID))
            || !pipeline.equals(stringValue(head, PIPELINE_ID))
            || longValue(head, SEQUENCE) <= 0) {
            throw new IllegalStateException("Unknown or corrupt activation head");
        }
        Map<String, AttributeValue> event = readItem(tenant, pipeline,
            "activation-v2:" + String.format("%019d", longValue(head, SEQUENCE)));
        if (HEAD_TYPE.equals(recordType)) {
            if (event.isEmpty() || !RECORD_TYPE_ACTIVATION.equals(stringValue(event, RECORD_TYPE))
                || !tenant.equals(stringValue(event, TENANT_ID)) || !pipeline.equals(stringValue(event, PIPELINE_ID))
                || !stringValue(head, RELEASE_VERSION).equals(stringValue(event, RELEASE_VERSION))
                || !stringValue(head, ACTIVATION_ID).equals(stringValue(event, ACTIVATION_ID))
                || longValue(head, ACTIVATED_AT_EPOCH_MS) != longValue(event, ACTIVATED_AT_EPOCH_MS)
                || longValue(head, SEQUENCE) != longValue(event, SEQUENCE)) {
                throw new IllegalStateException("Activation head lacks matching immutable event");
            }
            return;
        }
        if (event.isEmpty() || !RECORD_TYPE_DEACTIVATION.equals(stringValue(event, RECORD_TYPE))
            || !tenant.equals(stringValue(event, TENANT_ID)) || !pipeline.equals(stringValue(event, PIPELINE_ID))
            || !stringValue(head, DEACTIVATION_ID).equals(stringValue(event, DEACTIVATION_ID))
            || !stringValue(head, DEACTIVATED_ACTIVATION_ID).equals(stringValue(event, DEACTIVATED_ACTIVATION_ID))
            || !stringValue(head, DEACTIVATED_RELEASE_VERSION).equals(stringValue(event, DEACTIVATED_RELEASE_VERSION))
            || longValue(head, DEACTIVATED_AT_EPOCH_MS) <= 0
            || longValue(head, DEACTIVATED_AT_EPOCH_MS) != longValue(event, DEACTIVATED_AT_EPOCH_MS)
            || longValue(head, SEQUENCE) != longValue(event, SEQUENCE)) {
            throw new IllegalStateException("Activation head lacks matching immutable event");
        }
    }

    private List<Map<String, AttributeValue>> queryAllRecords(
        String tenantId,
        String pipelineId,
        String sortPrefix,
        boolean ascending) {
        List<Map<String, AttributeValue>> items = new ArrayList<>();
        Map<String, AttributeValue> startKey = null;
        do {
            QueryRequest.Builder request = QueryRequest.builder()
                .tableName(releaseTable())
                .keyConditionExpression("#pk = :pk AND begins_with(#sk, :prefix)")
                .expressionAttributeNames(Map.of("#pk", REGISTRY_KEY, "#sk", REGISTRY_SORT))
                .expressionAttributeValues(Map.of(
                    ":pk", avS(partitionKey(tenantId, pipelineId)),
                    ":prefix", avS(sortPrefix)))
                .scanIndexForward(ascending)
                .consistentRead(true);
            if (startKey != null && !startKey.isEmpty()) {
                request.exclusiveStartKey(startKey);
            }
            QueryResponse response = dynamoClient().query(request.build());
            if (response.items() != null) {
                items.addAll(response.items());
            }
            startKey = response.lastEvaluatedKey();
        } while (startKey != null && !startKey.isEmpty());
        return items;
    }

    private QueryResponse queryRecords(
        String tenantId,
        String pipelineId,
        String sortPrefix,
        boolean ascending) {
        return dynamoClient().query(QueryRequest.builder()
            .tableName(releaseTable())
            .keyConditionExpression("#pk = :pk AND begins_with(#sk, :prefix)")
            .expressionAttributeNames(Map.of("#pk", REGISTRY_KEY, "#sk", REGISTRY_SORT))
            .expressionAttributeValues(Map.of(
                ":pk", avS(partitionKey(tenantId, pipelineId)),
                ":prefix", avS(sortPrefix)))
            .scanIndexForward(ascending)
            .consistentRead(true)
            .build());
    }

    private PipelineReleaseRecord toReleaseRecord(
        Map<String, AttributeValue> item,
        Optional<ActivationEvent> active) {
        String releaseVersion = stringValue(item, RELEASE_VERSION);
        long activatedAt = active
            .filter(event -> event.releaseVersion().equals(releaseVersion))
            .map(ActivationEvent::activatedAtEpochMs)
            .orElse(0L);
        PipelineReleaseStatus status = activatedAt > 0L
            ? PipelineReleaseStatus.ACTIVE
            : PipelineReleaseStatus.REGISTERED;
        return new PipelineReleaseRecord(
            stringValue(item, TENANT_ID),
            stringValue(item, PIPELINE_ID),
            stringValue(item, CONTRACT_VERSION),
            releaseVersion,
            status,
            fromJson(stringValue(item, DESCRIPTOR_JSON), PipelineReleaseDescriptor.class),
            stringValue(item, PRIMARY_ARTIFACT_ID),
            stringValue(item, PRIMARY_ARTIFACT_DIGEST),
            artifactUriValue(item),
            longValue(item, PRIMARY_ARTIFACT_SIZE_BYTES),
            stringValue(item, PRIMARY_ARTIFACT_CHECKSUM),
            fromJson(stringValue(item, CONTRACT_JSON), PipelineContractDescriptor.class),
            longValue(item, CREATED_AT_EPOCH_MS),
            longValue(item, UPDATED_AT_EPOCH_MS),
            activatedAt);
    }

    private Map<String, AttributeValue> toReleaseItem(PipelineReleaseRecord record) {
        return Map.ofEntries(
            Map.entry(REGISTRY_KEY, avS(partitionKey(record.tenantId(), record.pipelineId()))),
            Map.entry(REGISTRY_SORT, avS(releaseSort(record.releaseVersion()))),
            Map.entry(RECORD_TYPE, avS(RECORD_TYPE_RELEASE)),
            Map.entry(TENANT_ID, avS(record.tenantId())),
            Map.entry(PIPELINE_ID, avS(record.pipelineId())),
            Map.entry(CONTRACT_VERSION, avS(record.contractVersion())),
            Map.entry(RELEASE_VERSION, avS(record.releaseVersion())),
            Map.entry(PRIMARY_ARTIFACT_ID, avS(record.primaryArtifactId())),
            Map.entry(PRIMARY_ARTIFACT_DIGEST, avS(record.primaryArtifactDigest())),
            Map.entry(PRIMARY_ARTIFACT_URI, avS(record.primaryArtifactUri())),
            Map.entry(PRIMARY_ARTIFACT_SIZE_BYTES, avN(record.primaryArtifactSizeBytes())),
            Map.entry(PRIMARY_ARTIFACT_CHECKSUM, avS(record.primaryArtifactChecksum())),
            Map.entry(DESCRIPTOR_JSON, avS(toJson(record.descriptor()))),
            Map.entry(CONTRACT_JSON, avS(toJson(record.contract()))),
            Map.entry(CREATED_AT_EPOCH_MS, avN(record.createdAtEpochMs())),
            Map.entry(UPDATED_AT_EPOCH_MS, avN(record.updatedAtEpochMs())),
            Map.entry(ACTIVATED_AT_EPOCH_MS, avN(record.activatedAtEpochMs())));
    }

    private Map<String, AttributeValue> toActivationItem(
        String tenantId,
        String pipelineId,
        ActivationEvent event) {
        return Map.ofEntries(
            Map.entry(REGISTRY_KEY, avS(partitionKey(tenantId, pipelineId))),
            Map.entry(REGISTRY_SORT, avS(activationSort(event))),
            Map.entry(RECORD_TYPE, avS(RECORD_TYPE_ACTIVATION)),
            Map.entry(TENANT_ID, avS(tenantId)),
            Map.entry(PIPELINE_ID, avS(pipelineId)),
            Map.entry(RELEASE_VERSION, avS(event.releaseVersion())),
            Map.entry(ACTIVATED_AT_EPOCH_MS, avN(event.activatedAtEpochMs())));
    }

    private DynamoDbClient dynamoClient() {
        DynamoDbClient active = client;
        if (active != null) {
            return active;
        }
        synchronized (this) {
            active = client;
            if (active == null) {
                active = newClient(config());
                client = active;
            }
            return active;
        }
    }

    private PipelineOrchestratorConfig config() {
        PipelineOrchestratorConfig active = orchestratorConfig;
        if (active != null) {
            return active;
        }
        if (explicitConfig != null) {
            return explicitConfig;
        }
        throw new IllegalStateException("Dynamo release registry requires PipelineOrchestratorConfig");
    }

    private String releaseTable() {
        PipelineOrchestratorConfig.DynamoConfig dynamo = config().dynamo();
        if (dynamo == null || dynamo.releaseTable() == null || dynamo.releaseTable().isBlank()) {
            throw new IllegalStateException("pipeline.orchestrator.dynamo.release-table must not be blank");
        }
        return dynamo.releaseTable();
    }

    private static DynamoDbClient newClient(PipelineOrchestratorConfig config) {
        PipelineOrchestratorConfig.DynamoConfig dynamo = config.dynamo();
        if (dynamo == null) {
            throw new IllegalStateException("Dynamo release registry requires pipeline.orchestrator.dynamo.* configuration");
        }
        var builder = DynamoDbClient.builder()
            .httpClientBuilder(UrlConnectionHttpClient.builder());
        dynamo.region().filter(value -> !value.isBlank())
            .map(Region::of)
            .ifPresent(builder::region);
        dynamo.endpointOverride().filter(value -> !value.isBlank())
            .map(URI::create)
            .ifPresent(builder::endpointOverride);
        return builder.build();
    }

    private static Map<String, AttributeValue> key(String tenantId, String pipelineId, String sortKey) {
        return Map.of(
            REGISTRY_KEY, avS(partitionKey(tenantId, pipelineId)),
            REGISTRY_SORT, avS(sortKey));
    }

    private static String partitionKey(String tenantId, String pipelineId) {
        return tenantId + "#" + pipelineId;
    }

    private static String releaseSort(String releaseVersion) {
        return RELEASE_PREFIX + releaseVersion;
    }

    private static String activationSort(ActivationEvent event) {
        return ACTIVATION_PREFIX + String.format("%019d", event.activatedAtEpochMs())
            + ":" + event.releaseVersion();
    }

    private static AttributeValue avS(String value) {
        return AttributeValue.builder().s(value).build();
    }

    private static AttributeValue avN(long value) {
        return AttributeValue.builder().n(Long.toString(value)).build();
    }

    private static String stringValue(Map<String, AttributeValue> item, String name) {
        AttributeValue value = item.get(name);
        if (value == null || value.s() == null) {
            throw new IllegalStateException("Dynamo release registry record is missing string attribute " + name);
        }
        return value.s();
    }

    private static String artifactUriValue(Map<String, AttributeValue> item) {
        AttributeValue current = item.get(PRIMARY_ARTIFACT_URI);
        if (current != null && current.s() != null && !current.s().isBlank()) {
            return current.s();
        }
        AttributeValue legacy = item.get(LEGACY_PRIMARY_ARTIFACT_PATH);
        if (legacy != null && legacy.s() != null && !legacy.s().isBlank()) {
            return legacy.s();
        }
        throw new IllegalStateException(
            "Dynamo release registry record is missing string attribute " + PRIMARY_ARTIFACT_URI);
    }

    private static long longValue(Map<String, AttributeValue> item, String name) {
        AttributeValue value = item.get(name);
        if (value == null || value.n() == null) {
            throw new IllegalStateException("Dynamo release registry record is missing numeric attribute " + name);
        }
        return Long.parseLong(value.n());
    }

    private static String toJson(Object value) {
        try {
            return PipelineJson.mapper().writeValueAsString(value);
        } catch (Exception e) {
            throw new IllegalStateException("Failed serializing release registry value", e);
        }
    }

    private static <T> T fromJson(String value, Class<T> type) {
        try {
            return PipelineJson.mapper().readValue(value, type);
        } catch (Exception e) {
            throw new IllegalStateException("Failed deserializing release registry value " + type.getName(), e);
        }
    }

    private static <T> Uni<T> blocking(java.util.function.Supplier<T> supplier) {
        return Uni.createFrom().item(supplier).runSubscriptionOn(Infrastructure.getDefaultWorkerPool());
    }

    private record ActivationEvent(String releaseVersion, long activatedAtEpochMs) {
        private ActivationEvent {
            if (releaseVersion == null || releaseVersion.isBlank()) {
                throw new IllegalArgumentException("releaseVersion must not be blank");
            }
            if (activatedAtEpochMs <= 0) {
                throw new IllegalArgumentException("activatedAtEpochMs must be positive");
            }
        }
    }
}
