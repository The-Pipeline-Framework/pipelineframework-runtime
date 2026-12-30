package org.pipelineframework.orchestrator;

import org.pipelineframework.orchestrator.release.PipelineContractDescriptor;
import java.net.URI;
import java.lang.reflect.Method;
import java.time.Instant;
import java.time.Clock;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import java.util.function.Supplier;
import java.util.stream.StreamSupport;
import jakarta.annotation.PreDestroy;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.inject.Instance;
import jakarta.inject.Inject;

import com.google.protobuf.Message;
import io.smallrye.mutiny.Uni;
import io.smallrye.mutiny.infrastructure.Infrastructure;
import org.jboss.logging.Logger;
import org.pipelineframework.cache.ProtobufMessageParser;
import org.pipelineframework.config.pipeline.PipelineJson;
import org.pipelineframework.context.PipelineContext;
import org.pipelineframework.awaitable.AwaitUnitReleaseAcknowledgement;
import org.pipelineframework.awaitable.AwaitReleaseDisposition;
import org.pipelineframework.awaitable.AwaitUnitOccurrence;
import org.pipelineframework.awaitable.store.DynamoAwaitCompletionLifecycleRepository;
import software.amazon.awssdk.http.urlconnection.UrlConnectionHttpClient;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.dynamodb.DynamoDbClient;
import software.amazon.awssdk.services.dynamodb.model.AttributeValue;
import software.amazon.awssdk.services.dynamodb.model.BatchGetItemRequest;
import software.amazon.awssdk.services.dynamodb.model.BatchGetItemResponse;
import software.amazon.awssdk.services.dynamodb.model.ConditionalCheckFailedException;
import software.amazon.awssdk.services.dynamodb.model.DeleteItemRequest;
import software.amazon.awssdk.services.dynamodb.model.GetItemRequest;
import software.amazon.awssdk.services.dynamodb.model.KeysAndAttributes;
import software.amazon.awssdk.services.dynamodb.model.Put;
import software.amazon.awssdk.services.dynamodb.model.PutItemRequest;
import software.amazon.awssdk.services.dynamodb.model.QueryRequest;
import software.amazon.awssdk.services.dynamodb.model.QueryResponse;
import software.amazon.awssdk.services.dynamodb.model.ReturnValue;
import software.amazon.awssdk.services.dynamodb.model.ScanRequest;
import software.amazon.awssdk.services.dynamodb.model.ScanResponse;
import software.amazon.awssdk.services.dynamodb.model.TransactWriteItem;
import software.amazon.awssdk.services.dynamodb.model.TransactWriteItemsRequest;
import software.amazon.awssdk.services.dynamodb.model.TransactionCanceledException;
import software.amazon.awssdk.services.dynamodb.model.UpdateItemRequest;

/**
 * DynamoDB-backed async execution state store.
 */
@ApplicationScoped
public class DynamoExecutionStateStore
    implements ExecutionStateStore, NativeExecutionAdmissionStore, ExecutionTransitionBudgetStore {
    private static final Logger LOG = Logger.getLogger(DynamoExecutionStateStore.class);
    private static final Logger QUEUE_TRACE = Logger.getLogger("org.pipelineframework.diagnostics.queue");

    static final String TENANT_ID = "tenant_id";
    static final String EXECUTION_ID = "execution_id";
    private static final String EXECUTION_KEY = "execution_key";
    private static final String PIPELINE_ID = "pipeline_id";
    private static final String CONTRACT_VERSION = "contract_version";
    private static final String RELEASE_VERSION = "release_version";
    private static final String RESULT_SHAPE = "result_shape";
    private static final String TENANT_EXECUTION_KEY = "tenant_execution_key";
    private static final String STATUS = "status";
    private static final String VERSION = "version";
    private static final String CURRENT_STEP_INDEX = "current_step_index";
    private static final String ATTEMPT = "attempt";
    private static final String STEP_RETRIES = "step_retries";
    private static final String EXECUTED_TRANSITIONS = "executed_transitions";
    private static final String LEASE_OWNER = "lease_owner";
    private static final String LEASE_EXPIRES_EPOCH_MS = "lease_expires_epoch_ms";
    private static final String NEXT_DUE_EPOCH_MS = "next_due_epoch_ms";
    private static final String LAST_TRANSITION_KEY = "last_transition_key";
    private static final String PAGE_INDEX = "page_index";
    private static final String PAGE_SOURCE_IDENTITY = "page_source_identity";
    private static final String PAGE_START_CHECKPOINT = "page_start_checkpoint";
    private static final String PAGE_MAX_RECORDS = "page_max_records";
    private static final String PAGE_COMPLETION_CONSUMED_RECORDS = "page_completion_consumed_records";
    private static final String PAGE_COMPLETION_NEXT_CHECKPOINT = "page_completion_next_checkpoint";
    private static final String PAGE_COMPLETION_EXHAUSTED = "page_completion_exhausted";
    private static final String INPUT_SHAPE = "input_shape";
    private static final String INPUT_PAYLOAD_JSON = "input_payload_json";
    private static final String INPUT_PAYLOAD_REFERENCE = "input_payload_reference";
    private static final String INPUT_PAYLOAD_DIGEST = "input_payload_digest";
    private static final String INPUT_PAYLOAD_TYPE_ID = "input_payload_type_id";
    private static final String INPUT_PAYLOAD_ENCODING = "input_payload_encoding";
    private static final String INPUT_PIPELINE_VERSION = "input_pipeline_version";
    private static final String INPUT_PIPELINE_REPLAY_MODE = "input_pipeline_replay_mode";
    private static final String INPUT_PIPELINE_CACHE_POLICY = "input_pipeline_cache_policy";
    private static final String INITIAL_INPUT_SHAPE = "initial_input_shape";
    private static final String INITIAL_INPUT_PAYLOAD_JSON = "initial_input_payload_json";
    private static final String INITIAL_INPUT_PAYLOAD_REFERENCE = "initial_input_payload_reference";
    private static final String INITIAL_INPUT_PAYLOAD_DIGEST = "initial_input_payload_digest";
    private static final String INITIAL_INPUT_PAYLOAD_TYPE_ID = "initial_input_payload_type_id";
    private static final String INITIAL_INPUT_PAYLOAD_ENCODING = "initial_input_payload_encoding";
    private static final String INITIAL_INPUT_PIPELINE_VERSION = "initial_input_pipeline_version";
    private static final String INITIAL_INPUT_PIPELINE_REPLAY_MODE = "initial_input_pipeline_replay_mode";
    private static final String INITIAL_INPUT_PIPELINE_CACHE_POLICY = "initial_input_pipeline_cache_policy";
    private static final List<Map.Entry<String, String>> INITIAL_INPUT_ATTRIBUTES = List.of(
            Map.entry(INPUT_SHAPE, INITIAL_INPUT_SHAPE),
            Map.entry(INPUT_PAYLOAD_JSON, INITIAL_INPUT_PAYLOAD_JSON),
            Map.entry(INPUT_PAYLOAD_REFERENCE, INITIAL_INPUT_PAYLOAD_REFERENCE),
            Map.entry(INPUT_PAYLOAD_DIGEST, INITIAL_INPUT_PAYLOAD_DIGEST),
            Map.entry(INPUT_PAYLOAD_TYPE_ID, INITIAL_INPUT_PAYLOAD_TYPE_ID),
            Map.entry(INPUT_PAYLOAD_ENCODING, INITIAL_INPUT_PAYLOAD_ENCODING),
            Map.entry(INPUT_PIPELINE_VERSION, INITIAL_INPUT_PIPELINE_VERSION),
            Map.entry(INPUT_PIPELINE_REPLAY_MODE, INITIAL_INPUT_PIPELINE_REPLAY_MODE),
            Map.entry(INPUT_PIPELINE_CACHE_POLICY, INITIAL_INPUT_PIPELINE_CACHE_POLICY));
    private static final int BATCH_GET_MAX_ATTEMPTS = 4;
    private static final long BATCH_GET_RETRY_BUDGET_MS = 750L;
    private static final long BATCH_GET_RETRY_INITIAL_DELAY_MS = 50L;
    private static final String AWAIT_UNIT_ID = "await_unit_id";
    private static final String RESULT_PAYLOAD_JSON = "result_payload_json";
    private static final String RESULT_PAYLOAD_REFERENCE = "result_payload_reference";
    private static final String RESULT_PAYLOAD_DIGEST = "result_payload_digest";
    private static final String ERROR_CODE = "error_code";
    private static final String ERROR_MESSAGE = "error_message";
    private static final String CREATED_AT_EPOCH_MS = "created_at_epoch_ms";
    private static final String UPDATED_AT_EPOCH_MS = "updated_at_epoch_ms";
    private static final String TTL_EPOCH_S = "ttl_epoch_s";
    private static final String FIRST_CIRCUIT_DEFERRED_AT_EPOCH_MS = "first_circuit_deferred_at_epoch_ms";
    private static final String CIRCUIT_DEFERRAL_COUNT = "circuit_deferral_count";
    private static final String CIRCUIT_IDENTITY = "circuit_identity";
    private static final String REDRIVE_INTENT = "redrive_intent";
    private static final String FAILED_STEP_INDEX = "failed_step_index";
    private static final String FAILED_COMMAND_ID = "failed_command_id";
    private static final String REDRIVE_TARGET_COMMAND_ID = "redrive_target_command_id";
    private static final String REDRIVE_REASON = "redrive_reason";
    private static final String AWAIT_OCCURRENCE_CAUSE = "await_occurrence_cause";
    private static final String DISPATCH_ENTRY_ID = "dispatch_entry_id";
    private static final String DISPATCH_DEPLOYMENT_OPERATION_ID = "dispatch_deployment_operation_id";
    private static final String ENCODED_TYPE = "_tpf_type";
    private static final String ENCODED_MESSAGE_CLASS = "protobuf";
    private static final String ENCODED_MESSAGE_NAME = "_tpf_message";
    private static final String ENCODED_MESSAGE_JAVA_CLASS = "_tpf_java_class";
    private static final String ENCODED_PAYLOAD = "_tpf_payload_b64";
    private static final String ENCODED_INTERNAL = "_tpf_internal";
    private static final String ENCODED_ESCAPED_MAP = "_tpf_user_map";

    @Inject
    PipelineOrchestratorConfig orchestratorConfig;

    @Inject
    Instance<ProtobufMessageParser> protobufMessageParsers;

    @Inject
    TransitionPayloadCodec transitionPayloadCodec;

    @Inject
    ExecutionDurablePayloadResolver durablePayloadResolver;

    private volatile Map<String, ProtobufMessageParser> protobufParserLookup;
    private volatile DynamoDbClient client;
    private volatile DynamoExecutionPayloadStore payloadStore;

    /**
     * Default constructor for CDI.
     */
    public DynamoExecutionStateStore() {
    }

    DynamoExecutionStateStore(DynamoDbClient client, PipelineOrchestratorConfig orchestratorConfig) {
        this(client, orchestratorConfig, null);
    }

    DynamoExecutionStateStore(
        DynamoDbClient client,
        PipelineOrchestratorConfig orchestratorConfig,
        Instance<ProtobufMessageParser> protobufMessageParsers
    ) {
        this.client = client;
        this.orchestratorConfig = orchestratorConfig;
        this.protobufMessageParsers = protobufMessageParsers;
        this.transitionPayloadCodec = new JsonTransitionPayloadCodec();
    }

    @Override
    public String providerName() {
        return "dynamo";
    }

    @Override
    public int priority() {
        return -1000;
    }

    @Override
    public Optional<String> startupValidationError() {
        if (orchestratorConfig == null || orchestratorConfig.dynamo() == null) {
            return Optional.of("Dynamo provider requires pipeline.orchestrator.dynamo.* configuration.");
        }
        String executionTable = orchestratorConfig.dynamo().executionTable();
        String keyTable = orchestratorConfig.dynamo().executionKeyTable();
        String payloadTable = orchestratorConfig.dynamo().executionPayloadTable();
        if (executionTable == null || executionTable.isBlank()) {
            return Optional.of("pipeline.orchestrator.dynamo.execution-table must not be blank.");
        }
        if (keyTable == null || keyTable.isBlank()) {
            return Optional.of("pipeline.orchestrator.dynamo.execution-key-table must not be blank.");
        }
        if (payloadTable == null || payloadTable.isBlank()) {
            return Optional.of("pipeline.orchestrator.dynamo.execution-payload-table must not be blank.");
        }
        String lifecycleTable = orchestratorConfig.dynamo().awaitCompletionLifecycleTable();
        if (lifecycleTable == null || lifecycleTable.isBlank()) {
            return Optional.of("pipeline.orchestrator.dynamo.await-completion-lifecycle-table must not be blank.");
        }
        return Optional.empty();
    }

    @Override
    public Uni<Optional<AwaitUnitReleaseAcknowledgement>> getAwaitUnitReleaseAcknowledgement(
        String tenantId, String executionId, String unitId
    ) {
        return blocking(() -> completionLifecycle().readRelease(tenantId, executionId, unitId));
    }

    private DynamoAwaitCompletionLifecycleRepository completionLifecycle() {
        return new DynamoAwaitCompletionLifecycleRepository(dynamoClient(),
            orchestratorConfig.dynamo().awaitCompletionLifecycleTable(), Clock.systemUTC());
    }

    private Optional<ExecutionRecord<Object, Object>> commitAwaitRelease(
        UpdateItemRequest mutation, ExecutionRecord<Object, Object> waiting, String unitId,
        AwaitReleaseDisposition disposition, long nowEpochMs
    ) {
        DynamoAwaitCompletionLifecycleRepository lifecycle = completionLifecycle();
        AwaitUnitReleaseAcknowledgement first = new AwaitUnitReleaseAcknowledgement(
            AwaitUnitReleaseAcknowledgement.CURRENT_SCHEMA_VERSION, waiting.tenantId(), waiting.executionId(), unitId,
            waiting.pipelineId(), waiting.contractVersion(), waiting.releaseVersion(), waiting.currentStepIndex(),
            waiting.version() + 1, disposition, nowEpochMs, waiting.ttlEpochS());
        Optional<AwaitUnitReleaseAcknowledgement> existing = lifecycle.readRelease(
            waiting.tenantId(), waiting.executionId(), unitId);
        existing.ifPresent(value -> {
            if (!value.pipelineId().equals(first.pipelineId()) || !value.contractVersion().equals(first.contractVersion())
                || !value.releaseVersion().equals(first.releaseVersion()) || value.stepIndex() != first.stepIndex()) {
                throw new IllegalStateException("Await unit release identity conflicts with retained acknowledgement");
            }
        });
        TransactWriteItem fact = existing.map(lifecycle::releaseObservationCondition)
            .orElseGet(() -> lifecycle.releaseWrite(first));
        Map<String, String> names = new HashMap<>(mutation.expressionAttributeNames());
        names.put("#releaseExpected", VERSION);
        Map<String, AttributeValue> values = new HashMap<>(mutation.expressionAttributeValues());
        values.put(":releaseExpected", avN(waiting.version()));
        var update = software.amazon.awssdk.services.dynamodb.model.Update.builder()
            .tableName(mutation.tableName()).key(mutation.key()).updateExpression(mutation.updateExpression())
            .conditionExpression("(" + mutation.conditionExpression() + ") AND #releaseExpected = :releaseExpected")
            .expressionAttributeNames(names).expressionAttributeValues(values).build();
        try {
            dynamoClient().transactWriteItems(TransactWriteItemsRequest.builder()
                .transactItems(TransactWriteItem.builder().update(update).build(), fact).build());
            return getExecutionBlocking(waiting.tenantId(), waiting.executionId(), nowEpochMs);
        } catch (TransactionCanceledException failure) {
            var reasons = failure.cancellationReasons();
            if (reasons.stream().anyMatch(reason -> "ConditionalCheckFailed".equals(reason.code()))
                && reasons.stream().allMatch(reason -> "ConditionalCheckFailed".equals(reason.code()) || "None".equals(reason.code()))) {
                return Optional.empty();
            }
            throw failure;
        }
    }

    @Override
    public Uni<CreateExecutionResult> createOrGetExecution(ExecutionCreateCommand command) {
        return blocking(() -> createOrGetExecutionBlocking(command));
    }

    @Override
    public Uni<Optional<ExecutionAdmissionResult>> inspectExistingAdmission(ExecutionAdmissionIntent intent) {
        return blocking(() -> readAdmission(intent.tenantId(), intent.pipelineId(), intent.clientKey())
            .map(value -> value.replay(intent)));
    }

    @Override
    public Uni<Optional<ExecutionAdmissionReceipt>> lookupAdmission(String tenant, String pipeline, String key) {
        return blocking(() -> readAdmission(tenant, pipeline, key).map(NativeExecutionAdmission::receipt));
    }

    private Optional<NativeExecutionAdmission> readAdmission(String tenant, String pipeline, String key) {
        var item = dynamoClient().getItem(GetItemRequest.builder().tableName(executionKeyTable())
            .key(Map.of(TENANT_EXECUTION_KEY, avS(NativeExecutionAdmission.key(tenant, pipeline, key))))
            .consistentRead(true).build()).item();
        return item == null || item.isEmpty() ? Optional.empty()
            : Optional.of(NativeAdmissionDynamoCodec.decode(item, tenant, pipeline, key));
    }

    @Override
    public Uni<ExecutionAdmissionResult> createOrGetNativeAdmittedExecution(ExecutionAdmissionCreateCommand command,
        org.pipelineframework.orchestrator.release.PipelineReleaseEvidence evidence) {
        return blocking(() -> {
            NativeExecutionAdmission.validate(command, evidence);
            var intent = command.intent();
            var existing = readAdmission(intent.tenantId(), intent.pipelineId(), intent.clientKey());
            if (existing.isPresent()) {
                existing.get().requireEvidence(evidence);
                return existing.get().replay(intent);
            }
            var execution = command.execution();
            String scopedKey = scopedExecutionKey(execution.tenantId(), execution.executionKey());
            requireAdmissionKeyBytes(scopedKey, 2048, "ordinary execution-key partition key");
            requireAdmissionKeyBytes(execution.tenantId(), 2048, "execution tenant partition key");
            // Do not adopt, expire, or clean a legacy execution-key row during strict admission.
            var legacy = dynamoClient().getItem(GetItemRequest.builder().tableName(executionKeyTable())
                .key(Map.of(TENANT_EXECUTION_KEY, avS(scopedKey))).consistentRead(true).build()).item();
            if (legacy != null && !legacy.isEmpty()) {
                // A native winner may have committed between the preceding admission read and this key read.
                var winner = readAdmission(intent.tenantId(), intent.pipelineId(), intent.clientKey());
                if (winner.isPresent()) {
                    winner.get().requireEvidence(evidence);
                    return winner.get().replay(intent);
                }
                throw new IllegalStateException("Legacy execution key has no strict admission authority");
            }
            var created = newQueuedExecution(execution);
            requireAdmissionKeyBytes(created.executionId(), 1024, "execution sort key");
            var admission = NativeExecutionAdmission.create(command, evidence, created.executionId());
            // The complete inline admission is validated before toItem can persist an execution payload.
            var admissionItem = NativeAdmissionDynamoCodec.encode(admission);
            var executionItem = toItem(created, execution.inputCanonicalTypeId());
            var keyItem = new HashMap<String, AttributeValue>();
            keyItem.put(TENANT_EXECUTION_KEY, avS(scopedKey));
            keyItem.put(TENANT_ID, avS(created.tenantId()));
            keyItem.put(EXECUTION_ID, avS(created.executionId()));
            keyItem.put(CREATED_AT_EPOCH_MS, avN(execution.nowEpochMs()));
            keyItem.put(UPDATED_AT_EPOCH_MS, avN(execution.nowEpochMs()));
            keyItem.put(TTL_EPOCH_S, avN(execution.ttlEpochS()));
            var putExecution = Put.builder().tableName(executionTable()).item(executionItem)
                .conditionExpression("attribute_not_exists(#tenant) AND attribute_not_exists(#execution)")
                .expressionAttributeNames(Map.of("#tenant", TENANT_ID, "#execution", EXECUTION_ID)).build();
            var putKey = Put.builder().tableName(executionKeyTable()).item(keyItem)
                .conditionExpression("attribute_not_exists(#key)")
                .expressionAttributeNames(Map.of("#key", TENANT_EXECUTION_KEY)).build();
            var putAdmission = Put.builder().tableName(executionKeyTable()).item(admissionItem)
                .conditionExpression("attribute_not_exists(#key)")
                .expressionAttributeNames(Map.of("#key", TENANT_EXECUTION_KEY)).build();
            try {
                dynamoClient().transactWriteItems(TransactWriteItemsRequest.builder().transactItems(
                    TransactWriteItem.builder().put(putExecution).build(),
                    TransactWriteItem.builder().put(putKey).build(),
                    TransactWriteItem.builder().put(putAdmission).build()).build());
                return new ExecutionAdmissionResult(Optional.of(new CreateExecutionResult(created, false)), admission.receipt());
            } catch (TransactionCanceledException | ConditionalCheckFailedException failure) {
                var raced = readAdmission(intent.tenantId(), intent.pipelineId(), intent.clientKey());
                if (raced.isPresent()) {
                    raced.get().requireEvidence(evidence);
                    return raced.get().replay(intent);
                }
                throw failure;
            }
        });
    }

    private static ExecutionRecord<Object, Object> newQueuedExecution(ExecutionCreateCommand command) {
        String executionId = UUID.randomUUID().toString();
        return new ExecutionRecord<>(command.tenantId(), executionId, command.executionKey(),
            command.pipelineId(), command.contractVersion(), command.releaseVersion(), command.resultShape(),
            ExecutionStatus.QUEUED, 0L, command.initialStepIndex(), 0, null, 0L, command.nowEpochMs(), null,
            command.inputPayload(), null, null, null, null, command.nowEpochMs(), command.nowEpochMs(),
            command.ttlEpochS(), 0L, 0, "", ExecutionRedriveIntent.REPLAY, -1, Optional.empty(),
            Optional.empty(), Optional.empty(), command.pagingState(), Optional.of("initial-v1"), command.dispatchPin());
    }

    private static void requireAdmissionKeyBytes(String value, int limit, String role) {
        if (NativeExecutionAdmission.utf8(value).length > limit) {
            throw new ExecutionAdmissionTooLargeException("Native admission " + role + " exceeds DynamoDB UTF-8 byte limit " + limit);
        }
    }

    @Override
    public Uni<Optional<ExecutionRecord<Object, Object>>> getExecution(String tenantId, String executionId) {
        return blocking(() -> getExecutionBlocking(tenantId, executionId, System.currentTimeMillis()));
    }

    @Override
    public Uni<Optional<ExecutionRecord<Object, Object>>> getExecutionByKey(String tenantId, String executionKey) {
        return blocking(() -> {
            var response = dynamoClient().getItem(GetItemRequest.builder()
                .tableName(executionKeyTable())
                .key(Map.of(TENANT_EXECUTION_KEY, avS(scopedExecutionKey(tenantId, executionKey))))
                .consistentRead(true).build());
            var item = response == null || response.item() == null ? Map.<String, AttributeValue>of() : response.item();
            String executionId = readString(item, EXECUTION_ID);
            return executionId == null || executionId.isBlank() ? Optional.empty()
                : readRetainedExecution(tenantId, executionId, System.currentTimeMillis());
        });
    }

    @Override
    public Uni<Optional<Object>> getInitialExecutionInput(ExecutionRecord<Object, Object> execution) {
        return blocking(() -> {
            var persisted = readExecutionItem(execution.tenantId(), execution.executionId());
            if (!execution.tenantId().equals(readString(persisted, TENANT_ID))
                || !execution.executionId().equals(readString(persisted, EXECUTION_ID))
                || !execution.executionKey().equals(readString(persisted, EXECUTION_KEY))) {
                return Optional.empty();
            }
            Map<String, AttributeValue> input = new HashMap<>();
            INITIAL_INPUT_ATTRIBUTES.forEach(attribute ->
                copyAttribute(persisted, attribute.getValue(), input, attribute.getKey()));
            return Optional.ofNullable(readInputPayload(withCurrentStepIndex(execution, 0), input));
        });
    }

    @Override
    public Uni<List<Optional<ExecutionRecord<Object, Object>>>> getExecutionsByKey(
        String tenantId,
        List<String> executionKeys
    ) {
        List<String> requestedKeys = List.copyOf(executionKeys);
        return blocking(() -> getExecutionsByKeyBlocking(tenantId, requestedKeys, System.currentTimeMillis()));
    }

    @Override
    public Uni<Optional<ExecutionRecord<Object, Object>>> claimLease(
        String tenantId,
        String executionId,
        String leaseOwner,
        long nowEpochMs,
        long leaseMs
    ) {
        return blocking(() -> claimLeaseBlocking(tenantId, executionId, leaseOwner, nowEpochMs, leaseMs));
    }

    @Override
    public boolean supportsLeaseRenewal() {
        return true;
    }

    @Override
    public Uni<Optional<ExecutionRecord<Object, Object>>> renewLease(
        String tenantId,
        String executionId,
        long expectedVersion,
        String leaseOwner,
        long nowEpochMs,
        long leaseMs
    ) {
        return blocking(() -> renewLeaseBlocking(
            tenantId, executionId, expectedVersion, leaseOwner, nowEpochMs, leaseMs));
    }

    @Override
    public Uni<Optional<ExecutionRecord<Object, Object>>> markSucceeded(
        String tenantId,
        String executionId,
        long expectedVersion,
        String transitionKey,
        Object resultPayload,
        long nowEpochMs
    ) {
        return blocking(() -> markSucceededBlocking(
            tenantId,
            executionId,
            expectedVersion,
            transitionKey,
            resultPayload,
            nowEpochMs));
    }

    @Override
    public boolean supportsPagedProgress() {
        return true;
    }

    @Override
    public Uni<Optional<ExecutionRecord<Object, Object>>> advancePage(
        String tenantId,
        String executionId,
        long expectedVersion,
        String transitionKey,
        PagedExecutionState nextPage,
        long nowEpochMs) {
        return blocking(() -> advancePageBlocking(
            tenantId, executionId, expectedVersion, transitionKey, nextPage, nowEpochMs))
            .onItem().invoke(updated -> QUEUE_TRACE.debugf(
                "event=execution_page_advance executionId=%s transition=%s version=%d nextPage=%d committed=%s",
                executionId, transitionKey, expectedVersion, nextPage.pageIndex(), updated.isPresent()));
    }

    @Override
    public Uni<Optional<ExecutionRecord<Object, Object>>> scheduleRetry(
        String tenantId,
        String executionId,
        long expectedVersion,
        int nextAttempt,
        long nextDueEpochMs,
        String transitionKey,
        String errorCode,
        String errorMessage,
        long nowEpochMs
    ) {
        return blocking(() -> scheduleRetryBlocking(
            tenantId,
            executionId,
            expectedVersion,
            nextAttempt,
            nextDueEpochMs,
            transitionKey,
            errorCode,
            errorMessage,
            nowEpochMs));
    }

    @Override
    public Uni<Optional<ExecutionRecord<Object, Object>>> markRemoteOutcomeUnknown(
        String tenantId,
        String executionId,
        long expectedVersion,
        String transitionKey,
        String errorCode,
        String errorMessage,
        long nowEpochMs
    ) {
        return blocking(() -> markRemoteOutcomeUnknownBlocking(
            tenantId,
            executionId,
            expectedVersion,
            transitionKey,
            errorCode,
            errorMessage,
            nowEpochMs));
    }

    @Override
    public Uni<Optional<ExecutionRecord<Object, Object>>> deferCircuit(
        String tenantId,
        String executionId,
        long expectedVersion,
        long nextDueEpochMs,
        String transitionKey,
        String circuitIdentity,
        String reason,
        String errorMessage,
        long firstCircuitDeferredAtEpochMs,
        int circuitDeferralCount,
        long nowEpochMs
    ) {
        return blocking(() -> deferCircuitBlocking(tenantId, executionId, expectedVersion, nextDueEpochMs,
            transitionKey, circuitIdentity, reason, errorMessage, firstCircuitDeferredAtEpochMs,
            circuitDeferralCount, nowEpochMs));
    }

    @Override
    public Uni<Optional<ExecutionRecord<Object, Object>>> markTerminalFailure(
        String tenantId,
        String executionId,
        long expectedVersion,
        ExecutionStatus finalStatus,
        String transitionKey,
        String errorCode,
        String errorMessage,
        long nowEpochMs
    ) {
        return markTerminalFailure(
            tenantId, executionId, expectedVersion, finalStatus, transitionKey,
            errorCode, errorMessage, -1, Optional.empty(), nowEpochMs);
    }

    @Override
    public Uni<Optional<ExecutionRecord<Object, Object>>> markTerminalFailure(
        String tenantId,
        String executionId,
        long expectedVersion,
        ExecutionStatus finalStatus,
        String transitionKey,
        String errorCode,
        String errorMessage,
        int failedStepIndex,
        long nowEpochMs
    ) {
        return markTerminalFailure(
            tenantId, executionId, expectedVersion, finalStatus, transitionKey,
            errorCode, errorMessage, failedStepIndex, Optional.empty(), nowEpochMs);
    }

    @Override
    public Uni<Optional<ExecutionRecord<Object, Object>>> markTerminalFailure(
        String tenantId,
        String executionId,
        long expectedVersion,
        ExecutionStatus finalStatus,
        String transitionKey,
        String errorCode,
        String errorMessage,
        int failedStepIndex,
        Optional<String> failedCommandId,
        long nowEpochMs
    ) {
        if (finalStatus != ExecutionStatus.FAILED && finalStatus != ExecutionStatus.DLQ) {
            return Uni.createFrom().failure(new IllegalArgumentException("Unsupported terminal status: " + finalStatus));
        }
        return blocking(() -> markTerminalFailureBlocking(
            tenantId,
            executionId,
            expectedVersion,
            finalStatus,
            transitionKey,
            errorCode,
            errorMessage,
            failedStepIndex,
            failedCommandId,
            nowEpochMs));
    }

    @Override
    public Uni<Optional<ExecutionRecord<Object, Object>>> redriveTerminalExecution(
        String tenantId,
        String executionId,
        long expectedVersion,
        boolean allowFailed,
        String transitionKey,
        long nowEpochMs
    ) {
        return redriveTerminalExecution(
            tenantId,
            executionId,
            expectedVersion,
            allowFailed,
            ExecutionRedriveIntent.REPLAY,
            transitionKey,
            nowEpochMs);
    }

    @Override
    public Uni<Optional<ExecutionRecord<Object, Object>>> redriveTerminalExecution(
        String tenantId,
        String executionId,
        long expectedVersion,
        boolean allowFailed,
        ExecutionRedriveIntent intent,
        String transitionKey,
        long nowEpochMs
    ) {
        return redriveTerminalExecution(
            tenantId,
            executionId,
            expectedVersion,
            allowFailed,
            intent,
            Optional.empty(),
            Optional.empty(),
            transitionKey,
            nowEpochMs);
    }

    @Override
    public Uni<Optional<ExecutionRecord<Object, Object>>> redriveTerminalExecution(
        String tenantId,
        String executionId,
        long expectedVersion,
        boolean allowFailed,
        ExecutionRedriveIntent intent,
        Optional<String> targetCommandId,
        Optional<String> reason,
        String transitionKey,
        long nowEpochMs
    ) {
        Objects.requireNonNull(intent, "intent must not be null");
        return blocking(() -> redriveTerminalExecutionBlocking(
            tenantId,
            executionId,
            expectedVersion,
            allowFailed,
            intent,
            Optional.ofNullable(targetCommandId).orElseGet(Optional::empty),
            Optional.ofNullable(reason).orElseGet(Optional::empty),
            transitionKey,
            nowEpochMs));
    }

    @Override
    public Uni<Optional<ExecutionRecord<Object, Object>>> cancelExecution(
        String tenantId,
        String executionId,
        long expectedVersion,
        String reason,
        long nowEpochMs
    ) {
        return blocking(() -> cancelExecutionBlocking(
            tenantId,
            executionId,
            expectedVersion,
            reason,
            nowEpochMs));
    }

    @Override
    public Uni<List<ExecutionRecord<Object, Object>>> findDueExecutions(long nowEpochMs, int limit) {
        return findDueExecutionsExcludingCircuits(nowEpochMs, limit, java.util.Set.of());
    }

    @Override
    public Uni<List<ExecutionRecord<Object, Object>>> findDueExecutionsExcludingCircuits(
        long nowEpochMs,
        int limit,
        java.util.Set<String> excludedWaitRetryCircuitIdentities
    ) {
        if (limit <= 0) {
            return Uni.createFrom().item(List.of());
        }
        java.util.Set<String> excluded = excludedWaitRetryCircuitIdentities == null
            ? java.util.Set.of()
            : java.util.Set.copyOf(excludedWaitRetryCircuitIdentities);
        return blocking(() -> findDueExecutionsBlocking(nowEpochMs, limit, excluded));
    }

    @Override
    public Uni<InFlightExecutionObservation> observeInFlightExecutions(
        Optional<String> tenantId,
        Optional<String> pipelineId,
        long nowEpochMs
    ) {
        Optional<String> normalizedTenant = Objects.requireNonNull(tenantId, "tenantId must not be null")
            .map(String::trim)
            .filter(value -> !value.isEmpty());
        Optional<String> normalizedPipeline = Objects.requireNonNull(pipelineId, "pipelineId must not be null")
            .map(String::trim)
            .filter(value -> !value.isEmpty());
        return blocking(() -> observeInFlightExecutionsBlocking(normalizedTenant, normalizedPipeline, nowEpochMs));
    }

    @PreDestroy
    void closeClient() {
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

    private CreateExecutionResult createOrGetExecutionBlocking(ExecutionCreateCommand command) {
        Objects.requireNonNull(command, "command must not be null");
        long nowEpochMs = command.nowEpochMs();
        String scopedExecutionKey = scopedExecutionKey(command.tenantId(), command.executionKey());
        Optional<ExecutionRecord<Object, Object>> existing = findExistingByScopedExecutionKey(
            command.tenantId(),
            scopedExecutionKey,
            nowEpochMs);
        if (existing.isPresent()) {
            return new CreateExecutionResult(existing.get(), true);
        }

        String executionId = UUID.randomUUID().toString();
        ExecutionRecord<Object, Object> created = new ExecutionRecord<>(
            command.tenantId(),
            executionId,
            command.executionKey(),
            command.pipelineId(),
            command.contractVersion(),
            command.releaseVersion(),
            command.resultShape(),
            ExecutionStatus.QUEUED,
            0L,
            command.initialStepIndex(),
            0,
            null,
            0L,
            command.nowEpochMs(),
            null,
            command.inputPayload(),
            null,
            null,
            null,
            null,
            command.nowEpochMs(),
            command.nowEpochMs(),
            command.ttlEpochS(),
            0L,
            0,
            "",
            ExecutionRedriveIntent.REPLAY,
            -1,
            Optional.empty(),
            Optional.empty(),
            Optional.empty(),
            command.pagingState(),
            Optional.of("initial-v1"), command.dispatchPin());

        try {
            writeNewExecution(scopedExecutionKey, created, command.inputCanonicalTypeId(), command.nowEpochMs(), command.ttlEpochS());
            return new CreateExecutionResult(created, false);
        } catch (TransactionCanceledException | ConditionalCheckFailedException ignored) {
            Optional<ExecutionRecord<Object, Object>> raced = findExistingByScopedExecutionKey(
                command.tenantId(),
                scopedExecutionKey,
                nowEpochMs);
            if (raced.isPresent()) {
                return new CreateExecutionResult(raced.get(), true);
            }
            throw ignored;
        }
    }

    /** Observations do not clean up expired rows or a concurrently replaced admission key. */
    private Optional<ExecutionRecord<Object, Object>> readRetainedExecution(String tenantId, String executionId, long nowEpochMs) {
        var item = readExecutionItem(tenantId, executionId);
        if (item.isEmpty()) return Optional.empty();
        var record = toRecord(item);
        return isExpired(record, nowEpochMs) ? Optional.empty() : Optional.of(record);
    }

    private Optional<ExecutionRecord<Object, Object>> getExecutionBlocking(String tenantId, String executionId, long nowEpochMs) {
        Map<String, AttributeValue> item = readExecutionItem(tenantId, executionId);
        if (item.isEmpty()) {
            return Optional.empty();
        }
        ExecutionRecord<Object, Object> record = toRecord(item);
        if (!isExpired(record, nowEpochMs)) {
            return Optional.of(record);
        }
        deleteExpiredRecord(record);
        return Optional.empty();
    }

    private Map<String, AttributeValue> readExecutionItem(String tenantId, String executionId) {
        GetItemRequest request = GetItemRequest.builder()
            .tableName(executionTable())
            .key(executionPrimaryKey(tenantId, executionId))
            .consistentRead(true)
            .build();
        var response = dynamoClient().getItem(request);
        return response == null || response.item() == null ? Map.of() : response.item();
    }

    private List<Optional<ExecutionRecord<Object, Object>>> getExecutionsByKeyBlocking(
        String tenantId,
        List<String> executionKeys,
        long nowEpochMs
    ) {
        if (executionKeys.isEmpty()) {
            return List.of();
        }
        Map<String, String> executionIdsByScopedKey = new HashMap<>();
        List<String> uniqueExecutionKeys = List.copyOf(new LinkedHashSet<>(executionKeys));
        for (List<String> keyBatch : batches(uniqueExecutionKeys)) {
            List<Map<String, AttributeValue>> keys = keyBatch.stream()
                .map(key -> Map.of(TENANT_EXECUTION_KEY, avS(scopedExecutionKey(tenantId, key))))
                .toList();
            Map<String, List<Map<String, AttributeValue>>> responses = batchGet(
                Map.of(executionKeyTable(), KeysAndAttributes.builder().keys(keys).consistentRead(true).build()));
            for (Map<String, AttributeValue> item : responses.getOrDefault(executionKeyTable(), List.of())) {
                String scopedKey = readString(item, TENANT_EXECUTION_KEY);
                String executionId = readString(item, EXECUTION_ID);
                if (scopedKey != null && executionId != null && !executionId.isBlank()) {
                    executionIdsByScopedKey.put(scopedKey, executionId);
                }
            }
        }

        Map<String, ExecutionRecord<Object, Object>> recordsByExecutionId = new HashMap<>();
        List<String> uniqueExecutionIds = List.copyOf(new LinkedHashSet<>(executionIdsByScopedKey.values()));
        for (List<String> idBatch : batches(uniqueExecutionIds)) {
            List<Map<String, AttributeValue>> keys = idBatch.stream()
                .map(executionId -> executionPrimaryKey(tenantId, executionId))
                .toList();
            Map<String, List<Map<String, AttributeValue>>> responses = batchGet(
                Map.of(executionTable(), KeysAndAttributes.builder().keys(keys).consistentRead(true).build()));
            for (Map<String, AttributeValue> item : responses.getOrDefault(executionTable(), List.of())) {
                ExecutionRecord<Object, Object> record = toRecord(item);
                if (isExpired(record, nowEpochMs)) {
                    deleteExpiredRecord(record);
                } else {
                    recordsByExecutionId.put(record.executionId(), record);
                }
            }
        }
        executionIdsByScopedKey.forEach((scopedKey, executionId) -> {
            if (!recordsByExecutionId.containsKey(executionId)) {
                deleteExecutionKey(scopedKey, executionId);
            }
        });

        List<Optional<ExecutionRecord<Object, Object>>> resolved = new ArrayList<>(executionKeys.size());
        for (String executionKey : executionKeys) {
            String executionId = executionIdsByScopedKey.get(scopedExecutionKey(tenantId, executionKey));
            resolved.add(executionId == null
                ? Optional.empty()
                : Optional.ofNullable(recordsByExecutionId.get(executionId)));
        }
        return List.copyOf(resolved);
    }

    private Map<String, List<Map<String, AttributeValue>>> batchGet(
        Map<String, KeysAndAttributes> requestItems
    ) {
        Map<String, KeysAndAttributes> remaining = requestItems;
        Map<String, List<Map<String, AttributeValue>>> responses = new HashMap<>();
        long remainingRetryDelayMs = BATCH_GET_RETRY_BUDGET_MS;
        for (int attempt = 0; !remaining.isEmpty() && attempt < BATCH_GET_MAX_ATTEMPTS; attempt++) {
            if (attempt > 0) {
                remainingRetryDelayMs -= sleepBeforeBatchRetry(attempt, remainingRetryDelayMs);
            }
            BatchGetItemResponse response = dynamoClient().batchGetItem(BatchGetItemRequest.builder()
                .requestItems(remaining)
                .build());
            response.responses().forEach((table, items) -> responses
                .computeIfAbsent(table, ignored -> new ArrayList<>())
                .addAll(items));
            remaining = response.unprocessedKeys();
        }
        if (!remaining.isEmpty()) {
            throw new IllegalStateException("Dynamo batch execution read left unprocessed keys for tables "
                + remaining.keySet());
        }
        return responses;
    }

    private static long sleepBeforeBatchRetry(int retryNumber, long remainingRetryDelayMs) {
        long baseDelayMs = BATCH_GET_RETRY_INITIAL_DELAY_MS << Math.min(retryNumber - 1, 2);
        long requestedDelayMs = baseDelayMs + java.util.concurrent.ThreadLocalRandom.current().nextLong(baseDelayMs + 1);
        long delayMs = Math.min(requestedDelayMs, remainingRetryDelayMs);
        try {
            Thread.sleep(delayMs);
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Interrupted while retrying Dynamo batch read", interrupted);
        }
        return delayMs;
    }

    private static <T> List<List<T>> batches(List<T> values) {
        List<List<T>> batches = new ArrayList<>((values.size() + 99) / 100);
        for (int start = 0; start < values.size(); start += 100) {
            batches.add(values.subList(start, Math.min(start + 100, values.size())));
        }
        return List.copyOf(batches);
    }

    private Optional<ExecutionRecord<Object, Object>> claimLeaseBlocking(
        String tenantId,
        String executionId,
        String leaseOwner,
        long nowEpochMs,
        long leaseMs
    ) {
        if (leaseMs <= 0) {
            throw new IllegalArgumentException("leaseMs must be > 0 for claimLease.");
        }
        Map<String, String> names = Map.of(
            "#status", STATUS,
            "#nextDue", NEXT_DUE_EPOCH_MS,
            "#leaseOwner", LEASE_OWNER,
            "#leaseExpires", LEASE_EXPIRES_EPOCH_MS,
            "#version", VERSION,
            "#updated", UPDATED_AT_EPOCH_MS,
            "#ttl", TTL_EPOCH_S,
            "#executedTransitions", EXECUTED_TRANSITIONS);
        Map<String, AttributeValue> values = Map.ofEntries(
            Map.entry(":now", avN(nowEpochMs)),
            Map.entry(":leaseOwner", avS(leaseOwner)),
            Map.entry(":leaseExpires", avN(nowEpochMs + leaseMs)),
            Map.entry(":running", avS(ExecutionStatus.RUNNING.name())),
            Map.entry(":zero", avN(0)),
            Map.entry(":one", avN(1)),
            Map.entry(":succeeded", avS(ExecutionStatus.SUCCEEDED.name())),
            Map.entry(":waitingExternal", avS(ExecutionStatus.WAITING_EXTERNAL.name())),
            Map.entry(":failed", avS(ExecutionStatus.FAILED.name())),
            Map.entry(":dlq", avS(ExecutionStatus.DLQ.name())),
            Map.entry(":cancelled", avS(ExecutionStatus.CANCELLED.name())),
            Map.entry(":remoteOutcomeUnknown", avS(ExecutionStatus.REMOTE_OUTCOME_UNKNOWN.name())),
            Map.entry(":nowSec", avN(Instant.ofEpochMilli(nowEpochMs).getEpochSecond())));

        UpdateItemRequest request = UpdateItemRequest.builder()
            .tableName(executionTable())
            .key(executionPrimaryKey(tenantId, executionId))
            .conditionExpression(
                "#nextDue <= :now " +
                    "AND (attribute_not_exists(#leaseOwner) OR #leaseExpires <= :now) " +
                    "AND #status <> :succeeded AND #status <> :waitingExternal AND #status <> :failed AND #status <> :dlq " +
                    "AND #status <> :cancelled AND #status <> :remoteOutcomeUnknown " +
                    "AND (attribute_not_exists(#ttl) OR #ttl > :nowSec)")
            .updateExpression(
                "SET #status = :running, #leaseOwner = :leaseOwner, #leaseExpires = :leaseExpires, " +
                    "#updated = :now, #version = #version + :one, " +
                    "#executedTransitions = if_not_exists(#executedTransitions, :zero) + :one")
            .expressionAttributeNames(names)
            .expressionAttributeValues(values)
            .returnValues(ReturnValue.ALL_NEW)
            .build();
        try {
            Map<String, AttributeValue> attributes = dynamoClient().updateItem(request).attributes();
            if (attributes == null || attributes.isEmpty()) {
                return Optional.empty();
            }
            return Optional.of(toRecord(attributes));
        } catch (ConditionalCheckFailedException ignored) {
            return Optional.empty();
        }
    }

    private Optional<ExecutionRecord<Object, Object>> renewLeaseBlocking(
        String tenantId,
        String executionId,
        long expectedVersion,
        String leaseOwner,
        long nowEpochMs,
        long leaseMs
    ) {
        if (leaseMs <= 0) {
            throw new IllegalArgumentException("leaseMs must be > 0 for renewLease.");
        }
        Map<String, String> names = Map.of(
            "#status", STATUS,
            "#version", VERSION,
            "#leaseOwner", LEASE_OWNER,
            "#leaseExpires", LEASE_EXPIRES_EPOCH_MS,
            "#updated", UPDATED_AT_EPOCH_MS,
            "#ttl", TTL_EPOCH_S);
        Map<String, AttributeValue> values = Map.of(
            ":running", avS(ExecutionStatus.RUNNING.name()),
            ":expectedVersion", avN(expectedVersion),
            ":leaseOwner", avS(leaseOwner),
            ":leaseExpires", avN(nowEpochMs + leaseMs),
            ":now", avN(nowEpochMs),
            ":nowSec", avN(nowEpochMs / 1000L));
        UpdateItemRequest request = UpdateItemRequest.builder()
            .tableName(executionTable())
            .key(executionPrimaryKey(tenantId, executionId))
            .conditionExpression(
                "#status = :running AND #version = :expectedVersion "
                    + "AND #leaseOwner = :leaseOwner AND #leaseExpires > :now "
                    + "AND (attribute_not_exists(#ttl) OR #ttl > :nowSec)")
            .updateExpression("SET #leaseExpires = :leaseExpires, #updated = :now")
            .expressionAttributeNames(names)
            .expressionAttributeValues(values)
            .returnValues(ReturnValue.ALL_NEW)
            .build();
        try {
            Map<String, AttributeValue> attributes = dynamoClient().updateItem(request).attributes();
            if (attributes == null || attributes.isEmpty()) {
                return Optional.empty();
            }
            return Optional.of(toRecord(attributes));
        } catch (ConditionalCheckFailedException ignored) {
            return Optional.empty();
        }
    }

    private Optional<ExecutionRecord<Object, Object>> markSucceededBlocking(
        String tenantId,
        String executionId,
        long expectedVersion,
        String transitionKey,
        Object resultPayload,
        long nowEpochMs
    ) {
        Objects.requireNonNull(resultPayload, "resultPayload must not be null");
        Map<String, String> names = new HashMap<>();
        names.put("#status", STATUS);
        names.put("#version", VERSION);
        names.put("#transition", LAST_TRANSITION_KEY);
        names.put("#result", RESULT_PAYLOAD_JSON);
        names.put("#resultReference", RESULT_PAYLOAD_REFERENCE);
        names.put("#resultDigest", RESULT_PAYLOAD_DIGEST);
        names.put("#awaitUnit", AWAIT_UNIT_ID);
        names.put("#errorCode", ERROR_CODE);
        names.put("#errorMessage", ERROR_MESSAGE);
        names.put("#leaseOwner", LEASE_OWNER);
        names.put("#leaseExpires", LEASE_EXPIRES_EPOCH_MS);
        names.put("#nextDue", NEXT_DUE_EPOCH_MS);
        names.put("#redriveIntent", REDRIVE_INTENT);
        names.put("#failedStep", FAILED_STEP_INDEX);
        names.put("#failedCommand", FAILED_COMMAND_ID);
        names.put("#updated", UPDATED_AT_EPOCH_MS);
        names.put("#ttl", TTL_EPOCH_S);

        Map<String, AttributeValue> values = new HashMap<>();
        values.put(":expected", avN(expectedVersion));
        values.put(":succeeded", avS(ExecutionStatus.SUCCEEDED.name()));
        values.put(":transition", avS(transitionKey == null ? "" : transitionKey));
        StoredPayload storedResult;
        if (durablePayloadResolver == null) {
            storedResult = storeResultPayload(tenantId, executionId, transitionKey, resultPayload, nowEpochMs);
        } else {
            ExecutionPayloadContext payloadContext = executionPayloadContext(tenantId, executionId, nowEpochMs);
            ExecutionRecord<Object, Object> execution = getExecutionBlocking(tenantId, executionId, nowEpochMs)
                .orElseThrow(() -> new IllegalStateException("Execution is unavailable while persisting terminal result: " + executionId));
            storedResult = storeResultPayload(execution, resultPayload, payloadContext.remainingResultInlineBudget());
        }
        if (storedResult.inlinePayload().isPresent()) {
            values.put(":result", avS(storedResult.inlinePayload().orElseThrow()));
        } else {
            values.put(":resultReference", avS(storedResult.reference().orElseThrow()));
            values.put(":resultDigest", avS(storedResult.digest().orElseThrow()));
        }
        values.put(":zero", avN(0));
        values.put(":now", avN(nowEpochMs));
        values.put(":one", avN(1));
        values.put(":nowSec", avN(Instant.ofEpochMilli(nowEpochMs).getEpochSecond()));

        UpdateItemRequest request = UpdateItemRequest.builder()
            .tableName(executionTable())
            .key(executionPrimaryKey(tenantId, executionId))
            .conditionExpression("#version = :expected AND (attribute_not_exists(#ttl) OR #ttl > :nowSec)")
            .updateExpression(storedResult.inlinePayload().isPresent()
                ? "SET #status = :succeeded, #version = #version + :one, #transition = :transition, " +
                    "#result = :result, #leaseExpires = :zero, #nextDue = :now, #updated = :now " +
                    "REMOVE #resultReference, #resultDigest, #errorCode, #errorMessage, #leaseOwner, #awaitUnit, #redriveIntent, #failedStep, #failedCommand"
                : "SET #status = :succeeded, #version = #version + :one, #transition = :transition, " +
                    "#resultReference = :resultReference, #resultDigest = :resultDigest, #leaseExpires = :zero, #nextDue = :now, #updated = :now " +
                    "REMOVE #result, #errorCode, #errorMessage, #leaseOwner, #awaitUnit, #redriveIntent, #failedStep, #failedCommand")
            .expressionAttributeNames(names)
            .expressionAttributeValues(values)
            .returnValues(ReturnValue.ALL_NEW)
            .build();
        try {
            Map<String, AttributeValue> attributes = dynamoClient().updateItem(request).attributes();
            if (attributes == null || attributes.isEmpty()) {
                return Optional.empty();
            }
            return Optional.of(toRecord(attributes));
        } catch (ConditionalCheckFailedException ignored) {
            return Optional.empty();
        }
    }

    private Optional<ExecutionRecord<Object, Object>> advancePageBlocking(
        String tenantId,
        String executionId,
        long expectedVersion,
        String transitionKey,
        PagedExecutionState nextPage,
        long nowEpochMs
    ) {
        Objects.requireNonNull(nextPage, "nextPage must not be null");
        Map<String, String> names = Map.ofEntries(
            Map.entry("#status", STATUS),
            Map.entry("#version", VERSION),
            Map.entry("#step", CURRENT_STEP_INDEX),
            Map.entry("#attempt", ATTEMPT),
            Map.entry("#stepRetries", STEP_RETRIES),
            Map.entry("#transition", LAST_TRANSITION_KEY),
            Map.entry("#pageIndex", PAGE_INDEX),
            Map.entry("#pageIdentity", PAGE_SOURCE_IDENTITY),
            Map.entry("#pageCheckpoint", PAGE_START_CHECKPOINT),
            Map.entry("#pageMax", PAGE_MAX_RECORDS),
            Map.entry("#redriveIntent", REDRIVE_INTENT),
            Map.entry("#failedStep", FAILED_STEP_INDEX),
            Map.entry("#failedCommand", FAILED_COMMAND_ID),
            Map.entry("#redriveTarget", REDRIVE_TARGET_COMMAND_ID),
            Map.entry("#redriveReason", REDRIVE_REASON),
            Map.entry("#result", RESULT_PAYLOAD_JSON),
            Map.entry("#resultReference", RESULT_PAYLOAD_REFERENCE),
            Map.entry("#resultDigest", RESULT_PAYLOAD_DIGEST),
            Map.entry("#pageCompletionConsumed", PAGE_COMPLETION_CONSUMED_RECORDS),
            Map.entry("#pageCompletionCheckpoint", PAGE_COMPLETION_NEXT_CHECKPOINT),
            Map.entry("#pageCompletionExhausted", PAGE_COMPLETION_EXHAUSTED),
            Map.entry("#leaseOwner", LEASE_OWNER),
            Map.entry("#leaseExpires", LEASE_EXPIRES_EPOCH_MS),
            Map.entry("#nextDue", NEXT_DUE_EPOCH_MS),
            Map.entry("#awaitUnit", AWAIT_UNIT_ID),
            Map.entry("#errorCode", ERROR_CODE),
            Map.entry("#errorMessage", ERROR_MESSAGE),
            Map.entry("#updated", UPDATED_AT_EPOCH_MS),
            Map.entry("#ttl", TTL_EPOCH_S));
        Map<String, AttributeValue> values = new HashMap<>();
        values.put(":expected", avN(expectedVersion));
        values.put(":running", avS(ExecutionStatus.RUNNING.name()));
        values.put(":queued", avS(ExecutionStatus.QUEUED.name()));
        values.put(":transition", avS(transitionKey));
        values.put(":pageIndex", avN(nextPage.pageIndex()));
        values.put(":pageIdentity", avS(nextPage.sourceIdentity()));
        values.put(":pageCheckpoint", avS(nextPage.startCheckpoint().orElseThrow()));
        values.put(":pageMax", avN(nextPage.maxRecords()));
        values.put(":previousPageIndex", avN(nextPage.pageIndex() - 1));
        values.put(":replay", avS(ExecutionRedriveIntent.REPLAY.name()));
        values.put(":failedStep", avN(-1));
        values.put(":zero", avN(0));
        values.put(":one", avN(1));
        values.put(":now", avN(nowEpochMs));
        values.put(":nowSec", avN(Instant.ofEpochMilli(nowEpochMs).getEpochSecond()));
        UpdateItemRequest request = UpdateItemRequest.builder()
            .tableName(executionTable())
            .key(executionPrimaryKey(tenantId, executionId))
            .conditionExpression("#version = :expected AND #status = :running AND #pageIndex = :previousPageIndex "
                + "AND (attribute_not_exists(#ttl) OR #ttl > :nowSec)")
            .updateExpression("SET #status = :queued, #version = #version + :one, "
                + "#step = :zero, #attempt = :zero, #stepRetries = :zero, #transition = :transition, "
                + "#pageIndex = :pageIndex, #pageIdentity = :pageIdentity, "
                + "#pageCheckpoint = :pageCheckpoint, #pageMax = :pageMax, "
                + "#leaseExpires = :zero, #nextDue = :now, #updated = :now, "
                + "#redriveIntent = :replay, #failedStep = :failedStep "
                + "REMOVE #leaseOwner, #awaitUnit, #errorCode, #errorMessage, "
                + "#failedCommand, #redriveTarget, #redriveReason, #result, #resultReference, #resultDigest, "
                + "#pageCompletionConsumed, #pageCompletionCheckpoint, #pageCompletionExhausted")
            .expressionAttributeNames(names)
            .expressionAttributeValues(values)
            .returnValues(ReturnValue.ALL_NEW)
            .build();
        try {
            Map<String, AttributeValue> attributes = dynamoClient().updateItem(request).attributes();
            return attributes == null || attributes.isEmpty()
                ? Optional.empty()
                : Optional.of(toRecord(attributes));
        } catch (ConditionalCheckFailedException ignored) {
            return Optional.empty();
        }
    }

    @Override
    public Uni<Optional<ExecutionRecord<Object, Object>>> markWaitingExternal(
        String tenantId,
        String executionId,
        long expectedVersion,
        String transitionKey,
        String awaitUnitId,
        int awaitStepIndex,
        long nowEpochMs
    ) {
        return markWaitingExternal(
            tenantId, executionId, expectedVersion, transitionKey, awaitUnitId,
            awaitStepIndex, Optional.empty(), nowEpochMs);
    }

    @Override
    public Uni<Optional<ExecutionRecord<Object, Object>>> markWaitingExternal(
        String tenantId,
        String executionId,
        long expectedVersion,
        String transitionKey,
        String awaitUnitId,
        int awaitStepIndex,
        Optional<PagedTransitionCompletion> pageCompletion,
        long nowEpochMs
    ) {
        Objects.requireNonNull(pageCompletion, "pageCompletion must not be null");
        return blocking(() -> markWaitingExternalBlocking(
            tenantId,
            executionId,
            expectedVersion,
            transitionKey,
            awaitUnitId,
            awaitStepIndex,
            pageCompletion,
            nowEpochMs));
    }

    @Override
    public Uni<Optional<ExecutionRecord<Object, Object>>> markAwaitCompleted(
        String tenantId,
        String executionId,
        String awaitUnitId,
        int nextStepIndex,
        long nowEpochMs
    ) {
        return blocking(() -> markAwaitCompletedBlocking(
            tenantId,
            executionId,
            awaitUnitId,
            nextStepIndex,
            nowEpochMs));
    }

    @Override
    public Uni<Optional<ExecutionRecord<Object, Object>>> markAwaitItemContinuationsCompleted(
        String tenantId,
        String executionId,
        String awaitUnitId,
        int nextStepIndex,
        Object inputPayload,
        long nowEpochMs
    ) {
        if (awaitUnitId == null || awaitUnitId.isBlank()) {
            return Uni.createFrom().failure(new IllegalArgumentException(
                "awaitUnitId must not be blank when releasing await item continuations"));
        }
        return blocking(() -> markAwaitItemContinuationsCompletedBlocking(
            tenantId,
            executionId,
            awaitUnitId,
            nextStepIndex,
            inputPayload,
            nowEpochMs));
    }

    private Optional<ExecutionRecord<Object, Object>> markWaitingExternalBlocking(
        String tenantId,
        String executionId,
        long expectedVersion,
        String transitionKey,
        String awaitUnitId,
        int awaitStepIndex,
        Optional<PagedTransitionCompletion> pageCompletion,
        long nowEpochMs
    ) {
        if (awaitUnitId == null || awaitUnitId.isBlank()) {
            return Optional.empty();
        }
        Optional<AwaitUnitOccurrence> occurrence;
        try {
            occurrence = AwaitUnitOccurrence.fromUnitId(awaitUnitId);
        } catch (IllegalArgumentException malformed) {
            return Optional.empty();
        }
        String causeCondition = "attribute_not_exists(#awaitCause)";
        String pageCondition = "";
        Integer occurrencePage = null;
        if (occurrence.isPresent()) {
            AwaitUnitOccurrence value = occurrence.orElseThrow();
            if (!value.matches(tenantId, executionId, value.stepId(), awaitStepIndex)) return Optional.empty();
            causeCondition = "#awaitCause = :awaitCause";
            if (value.identityScope().equals(executionId)) {
                pageCondition = " AND attribute_not_exists(#pageIndex)";
            } else if (value.identityScope().startsWith(executionId + ":page:")) {
                try {
                    occurrencePage = Integer.parseInt(value.identityScope().substring((executionId + ":page:").length()));
                    if (occurrencePage < 0
                        || !value.identityScope().equals(executionId + ":page:" + occurrencePage)) {
                        return Optional.empty();
                    }
                } catch (NumberFormatException malformedPage) {
                    return Optional.empty();
                }
                pageCondition = " AND #pageIndex = :occurrencePage";
            } else {
                return Optional.empty();
            }
        }
        Map<String, String> names = new HashMap<>(Map.ofEntries(
            Map.entry("#status", STATUS),
            Map.entry("#version", VERSION),
            Map.entry("#step", CURRENT_STEP_INDEX),
            Map.entry("#nextDue", NEXT_DUE_EPOCH_MS),
            Map.entry("#transition", LAST_TRANSITION_KEY),
            Map.entry("#awaitUnit", AWAIT_UNIT_ID),
            Map.entry("#result", RESULT_PAYLOAD_JSON),
            Map.entry("#resultReference", RESULT_PAYLOAD_REFERENCE),
            Map.entry("#errorCode", ERROR_CODE),
            Map.entry("#errorMessage", ERROR_MESSAGE),
            Map.entry("#leaseOwner", LEASE_OWNER),
            Map.entry("#leaseExpires", LEASE_EXPIRES_EPOCH_MS),
            Map.entry("#redriveIntent", REDRIVE_INTENT),
            Map.entry("#awaitCause", AWAIT_OCCURRENCE_CAUSE),
            Map.entry("#updated", UPDATED_AT_EPOCH_MS),
            Map.entry("#ttl", TTL_EPOCH_S)));
        if (!pageCondition.isEmpty()) names.put("#pageIndex", PAGE_INDEX);
        Map<String, AttributeValue> values = new HashMap<>(Map.ofEntries(
            Map.entry(":expected", avN(expectedVersion)),
            Map.entry(":waiting", avS(ExecutionStatus.WAITING_EXTERNAL.name())),
            Map.entry(":step", avN(awaitStepIndex)),
            Map.entry(":awaitUnit", avS(awaitUnitId)),
            Map.entry(":nextDue", avN(Long.MAX_VALUE)),
            Map.entry(":transition", avS(transitionKey == null ? "" : transitionKey)),
            Map.entry(":zero", avN(0)),
            Map.entry(":now", avN(nowEpochMs)),
            Map.entry(":one", avN(1)),
            Map.entry(":nowSec", avN(Instant.ofEpochMilli(nowEpochMs).getEpochSecond()))));
        occurrence.ifPresent(value -> values.put(":awaitCause", avS(value.occurrenceCause())));
        if (occurrencePage != null) values.put(":occurrencePage", avN(occurrencePage));
        pageCompletion.ifPresent(completion -> {
            names.put("#pageIdentity", PAGE_SOURCE_IDENTITY);
            names.put("#pageCompletionConsumed", PAGE_COMPLETION_CONSUMED_RECORDS);
            names.put("#pageCompletionCheckpoint", PAGE_COMPLETION_NEXT_CHECKPOINT);
            names.put("#pageCompletionExhausted", PAGE_COMPLETION_EXHAUSTED);
            values.put(":pageCompletionConsumed", avN(completion.consumedRecords()));
            values.put(":pageCompletionExhausted", avBool(completion.exhausted()));
            completion.nextCheckpoint().ifPresent(checkpoint ->
                values.put(":pageCompletionCheckpoint", avS(checkpoint)));
        });

        String pageCompletionUpdate = pageCompletion.isPresent()
            ? ", #pageCompletionConsumed = :pageCompletionConsumed, "
                + "#pageCompletionExhausted = :pageCompletionExhausted"
                + (pageCompletion.orElseThrow().nextCheckpoint().isPresent()
                    ? ", #pageCompletionCheckpoint = :pageCompletionCheckpoint"
                    : "")
            : "";
        String pageCompletionCondition = pageCompletion.isPresent()
            ? " AND attribute_exists(#pageIdentity)"
            : "";
        String pageCompletionRemove = pageCompletion.isPresent()
            && pageCompletion.orElseThrow().nextCheckpoint().isEmpty()
                ? ", #pageCompletionCheckpoint"
                : "";

        UpdateItemRequest request = UpdateItemRequest.builder()
            .tableName(executionTable())
            .key(executionPrimaryKey(tenantId, executionId))
            .conditionExpression("#version = :expected AND (attribute_not_exists(#ttl) OR #ttl > :nowSec)"
                + pageCompletionCondition + " AND " + causeCondition + pageCondition)
            .updateExpression(
                "SET #status = :waiting, #version = #version + :one, #step = :step, #nextDue = :nextDue, " +
                    "#transition = :transition, #awaitUnit = :awaitUnit, #leaseExpires = :zero, " +
                    "#updated = :now" + pageCompletionUpdate
                    + " REMOVE #result, #resultReference, #errorCode, #errorMessage, #leaseOwner, #redriveIntent"
                    + pageCompletionRemove)
            .expressionAttributeNames(names)
            .expressionAttributeValues(values)
            .returnValues(ReturnValue.ALL_NEW)
            .build();
        try {
            Map<String, AttributeValue> attributes = dynamoClient().updateItem(request).attributes();
            if (attributes == null || attributes.isEmpty()) {
                return Optional.empty();
            }
            return Optional.of(toRecord(attributes));
        } catch (ConditionalCheckFailedException ignored) {
            return Optional.empty();
        }
    }

    private Optional<ExecutionRecord<Object, Object>> markAwaitCompletedBlocking(
        String tenantId,
        String executionId,
        String awaitUnitId,
        int nextStepIndex,
        long nowEpochMs
    ) {
        Optional<ExecutionRecord<Object, Object>> current = getExecutionBlocking(tenantId, executionId, nowEpochMs);
        if (current.isEmpty() || current.orElseThrow().status() != ExecutionStatus.WAITING_EXTERNAL
            || (current.orElseThrow().awaitUnitId() != null && !current.orElseThrow().awaitUnitId().equals(awaitUnitId))) {
            return Optional.empty();
        }
        Map<String, String> names = new HashMap<>(Map.ofEntries(
            Map.entry("#status", STATUS),
            Map.entry("#version", VERSION),
            Map.entry("#step", CURRENT_STEP_INDEX),
            Map.entry("#stepRetries", STEP_RETRIES),
            Map.entry("#nextDue", NEXT_DUE_EPOCH_MS),
            Map.entry("#awaitUnit", AWAIT_UNIT_ID),
            Map.entry("#result", RESULT_PAYLOAD_JSON),
            Map.entry("#resultReference", RESULT_PAYLOAD_REFERENCE),
            Map.entry("#errorCode", ERROR_CODE),
            Map.entry("#errorMessage", ERROR_MESSAGE),
            Map.entry("#leaseOwner", LEASE_OWNER),
            Map.entry("#leaseExpires", LEASE_EXPIRES_EPOCH_MS),
            Map.entry("#redriveIntent", REDRIVE_INTENT),
            Map.entry("#updated", UPDATED_AT_EPOCH_MS),
            Map.entry("#ttl", TTL_EPOCH_S)));
        Map<String, AttributeValue> values = Map.ofEntries(
            Map.entry(":queued", avS(ExecutionStatus.QUEUED.name())),
            Map.entry(":waitingExternal", avS(ExecutionStatus.WAITING_EXTERNAL.name())),
            Map.entry(":step", avN(nextStepIndex)),
            Map.entry(":awaitUnit", avS(awaitUnitId)),
            Map.entry(":zero", avN(0)),
            Map.entry(":now", avN(nowEpochMs)),
            Map.entry(":one", avN(1)),
            Map.entry(":nowSec", avN(Instant.ofEpochMilli(nowEpochMs).getEpochSecond())));

        UpdateItemRequest request = UpdateItemRequest.builder()
            .tableName(executionTable())
            .key(executionPrimaryKey(tenantId, executionId))
            .conditionExpression(
                "#status = :waitingExternal " +
                    "AND (attribute_not_exists(#awaitUnit) OR #awaitUnit = :awaitUnit) " +
                    "AND (attribute_not_exists(#ttl) OR #ttl > :nowSec)")
            .updateExpression(
                "SET #status = :queued, #version = #version + :one, #step = :step, #stepRetries = :zero, #nextDue = :now, " +
                    "#awaitUnit = :awaitUnit, #leaseExpires = :zero, #updated = :now " +
                    "REMOVE #result, #resultReference, #errorCode, #errorMessage, #leaseOwner, #redriveIntent")
            .expressionAttributeNames(names)
            .expressionAttributeValues(values)
            .returnValues(ReturnValue.ALL_NEW)
            .build();
        return commitAwaitRelease(request, current.orElseThrow(), awaitUnitId,
            AwaitReleaseDisposition.CONTINUATION_QUEUED, nowEpochMs);
    }

    private Optional<ExecutionRecord<Object, Object>> markAwaitItemContinuationsCompletedBlocking(
        String tenantId,
        String executionId,
        String awaitUnitId,
        int nextStepIndex,
        Object inputPayload,
        long nowEpochMs
    ) {
        Map<String, String> names = Map.ofEntries(
            Map.entry("#status", STATUS),
            Map.entry("#version", VERSION),
            Map.entry("#step", CURRENT_STEP_INDEX),
            Map.entry("#stepRetries", STEP_RETRIES),
            Map.entry("#nextDue", NEXT_DUE_EPOCH_MS),
            Map.entry("#awaitUnit", AWAIT_UNIT_ID),
            Map.entry("#inputPayload", INPUT_PAYLOAD_JSON),
            Map.entry("#inputPayloadReference", INPUT_PAYLOAD_REFERENCE),
            Map.entry("#inputPayloadDigest", INPUT_PAYLOAD_DIGEST),
            Map.entry("#inputShape", INPUT_SHAPE),
            Map.entry("#inputPayloadTypeId", INPUT_PAYLOAD_TYPE_ID),
            Map.entry("#inputPayloadEncoding", INPUT_PAYLOAD_ENCODING),
            Map.entry("#result", RESULT_PAYLOAD_JSON),
            Map.entry("#resultReference", RESULT_PAYLOAD_REFERENCE),
            Map.entry("#errorCode", ERROR_CODE),
            Map.entry("#errorMessage", ERROR_MESSAGE),
            Map.entry("#leaseOwner", LEASE_OWNER),
            Map.entry("#leaseExpires", LEASE_EXPIRES_EPOCH_MS),
            Map.entry("#updated", UPDATED_AT_EPOCH_MS),
            Map.entry("#ttl", TTL_EPOCH_S));
        Map<String, AttributeValue> values = new HashMap<>();
        values.put(":queued", avS(ExecutionStatus.QUEUED.name()));
        values.put(":waitingExternal", avS(ExecutionStatus.WAITING_EXTERNAL.name()));
        values.put(":step", avN(nextStepIndex));
        values.put(":awaitUnit", avS(awaitUnitId));
        ExecutionRecord<Object, Object> execution = getExecutionBlocking(tenantId, executionId, nowEpochMs)
            .orElseThrow(() -> new IllegalStateException("Execution is unavailable while persisting await continuation: " + executionId));
        if (execution.status() != ExecutionStatus.WAITING_EXTERNAL
            || Optional.ofNullable(execution.awaitUnitId()).filter(awaitUnitId::equals).isEmpty()) {
            return Optional.empty();
        }
        ExecutionRecord<Object, Object> continuation = withCurrentStepIndex(execution, nextStepIndex);
        Object canonicalInput = inputPayload instanceof ExecutionInputSnapshot snapshot ? snapshot.payload() : inputPayload;
        boolean typed = writesTypedDurablePayloads(continuation);
        Optional<SerializedTransitionPayload> legacyInput = typed
            ? Optional.empty()
            : Optional.of(transitionPayloadCodec.encode(canonicalInput));
        String serializedInput = typed
            ? serializePayload(continuation, ExecutionDurablePayloadResolver.Slot.CONTINUATION_INPUT, canonicalInput)
            : legacyInput.orElseThrow().payload();
        StoredPayload storedInput = storeInputPayload(
            tenantId,
            executionId,
            "await:" + awaitUnitId + ":" + nextStepIndex,
            inputPayload,
            serializedInput,
            nowEpochMs);
        if (storedInput.inlinePayload().isPresent()) {
            values.put(":inputPayload", avS(storedInput.inlinePayload().orElseThrow()));
        } else {
            values.put(":inputPayloadReference", avS(storedInput.reference().orElseThrow()));
            values.put(":inputPayloadDigest", avS(storedInput.digest().orElseThrow()));
        }
        values.put(":inputShape", avS(inputPayload instanceof ExecutionInputSnapshot snapshot
            ? snapshot.shape().name()
            : ExecutionInputShape.RAW.name()));
        values.put(":inputPayloadTypeId", avS(typed ? "typed-durable" : legacyInput.orElseThrow().payloadTypeId()));
        values.put(":inputPayloadEncoding", avS(typed ? JsonDurablePayloadCodec.ENCODING : legacyInput.orElseThrow().payloadEncoding()));
        values.put(":zero", avN(0));
        values.put(":now", avN(nowEpochMs));
        values.put(":one", avN(1));
        values.put(":nowSec", avN(Instant.ofEpochMilli(nowEpochMs).getEpochSecond()));

        UpdateItemRequest request = UpdateItemRequest.builder()
            .tableName(executionTable())
            .key(executionPrimaryKey(tenantId, executionId))
            .conditionExpression(
                "#status = :waitingExternal AND #awaitUnit = :awaitUnit " +
                    "AND (attribute_not_exists(#ttl) OR #ttl > :nowSec)")
            .updateExpression(storedInput.inlinePayload().isPresent()
                ? "SET #status = :queued, #version = #version + :one, #step = :step, #stepRetries = :zero, #nextDue = :now, " +
                    "#inputPayload = :inputPayload, #inputShape = :inputShape, "
                    + "#inputPayloadTypeId = :inputPayloadTypeId, "
                    + "#inputPayloadEncoding = :inputPayloadEncoding, "
                    + "#leaseExpires = :zero, #updated = :now "
                    + "REMOVE #inputPayloadReference, #inputPayloadDigest, #result, #resultReference, #errorCode, #errorMessage, #leaseOwner, #awaitUnit"
                : "SET #status = :queued, #version = #version + :one, #step = :step, #stepRetries = :zero, #nextDue = :now, " +
                    "#inputPayloadReference = :inputPayloadReference, #inputPayloadDigest = :inputPayloadDigest, #inputShape = :inputShape, "
                    + "#inputPayloadTypeId = :inputPayloadTypeId, "
                    + "#inputPayloadEncoding = :inputPayloadEncoding, "
                    + "#leaseExpires = :zero, #updated = :now "
                    + "REMOVE #inputPayload, #result, #resultReference, #errorCode, #errorMessage, #leaseOwner, #awaitUnit")
            .expressionAttributeNames(names)
            .expressionAttributeValues(values)
            .returnValues(ReturnValue.ALL_NEW)
            .build();
        return commitAwaitRelease(request, execution, awaitUnitId,
            AwaitReleaseDisposition.CONTINUATION_QUEUED, nowEpochMs);
    }

    private Optional<ExecutionRecord<Object, Object>> scheduleRetryBlocking(
        String tenantId,
        String executionId,
        long expectedVersion,
        int nextAttempt,
        long nextDueEpochMs,
        String transitionKey,
        String errorCode,
        String errorMessage,
        long nowEpochMs
    ) {
        Map<String, String> names = Map.ofEntries(
            Map.entry("#status", STATUS),
            Map.entry("#version", VERSION),
            Map.entry("#attempt", ATTEMPT),
            Map.entry("#stepRetries", STEP_RETRIES),
            Map.entry("#nextDue", NEXT_DUE_EPOCH_MS),
            Map.entry("#transition", LAST_TRANSITION_KEY),
            Map.entry("#errorCode", ERROR_CODE),
            Map.entry("#errorMessage", ERROR_MESSAGE),
            Map.entry("#result", RESULT_PAYLOAD_JSON),
            Map.entry("#resultReference", RESULT_PAYLOAD_REFERENCE),
            Map.entry("#leaseOwner", LEASE_OWNER),
            Map.entry("#leaseExpires", LEASE_EXPIRES_EPOCH_MS),
            Map.entry("#redriveIntent", REDRIVE_INTENT),
            Map.entry("#updated", UPDATED_AT_EPOCH_MS),
            Map.entry("#ttl", TTL_EPOCH_S));
        Map<String, AttributeValue> values = Map.ofEntries(
            Map.entry(":expected", avN(expectedVersion)),
            Map.entry(":retry", avS(ExecutionStatus.WAIT_RETRY.name())),
            Map.entry(":attempt", avN(nextAttempt)),
            Map.entry(":nextDue", avN(nextDueEpochMs)),
            Map.entry(":transition", avS(transitionKey == null ? "" : transitionKey)),
            Map.entry(":errorCode", avS(errorCode == null ? "" : errorCode)),
            Map.entry(":errorMessage", avS(truncate(errorMessage))),
            Map.entry(":zero", avN(0)),
            Map.entry(":now", avN(nowEpochMs)),
            Map.entry(":one", avN(1)),
            Map.entry(":nowSec", avN(Instant.ofEpochMilli(nowEpochMs).getEpochSecond())));

        UpdateItemRequest request = UpdateItemRequest.builder()
            .tableName(executionTable())
            .key(executionPrimaryKey(tenantId, executionId))
            .conditionExpression("#version = :expected AND (attribute_not_exists(#ttl) OR #ttl > :nowSec)")
            .updateExpression(
                "SET #status = :retry, #version = #version + :one, #attempt = :attempt, " +
                    "#stepRetries = if_not_exists(#stepRetries, :zero) + :one, #nextDue = :nextDue, " +
                    "#transition = :transition, #errorCode = :errorCode, #errorMessage = :errorMessage, " +
                "#leaseExpires = :zero, #updated = :now REMOVE #result, #resultReference, #leaseOwner, #redriveIntent")
            .expressionAttributeNames(names)
            .expressionAttributeValues(values)
            .returnValues(ReturnValue.ALL_NEW)
            .build();
        try {
            Map<String, AttributeValue> attributes = dynamoClient().updateItem(request).attributes();
            if (attributes == null || attributes.isEmpty()) {
                return Optional.empty();
            }
            return Optional.of(toRecord(attributes));
        } catch (ConditionalCheckFailedException ignored) {
            return Optional.empty();
        }
    }

    private Optional<ExecutionRecord<Object, Object>> markRemoteOutcomeUnknownBlocking(
        String tenantId,
        String executionId,
        long expectedVersion,
        String transitionKey,
        String errorCode,
        String errorMessage,
        long nowEpochMs
    ) {
        Map<String, String> names = Map.ofEntries(
            Map.entry("#status", STATUS),
            Map.entry("#version", VERSION),
            Map.entry("#nextDue", NEXT_DUE_EPOCH_MS),
            Map.entry("#transition", LAST_TRANSITION_KEY),
            Map.entry("#errorCode", ERROR_CODE),
            Map.entry("#errorMessage", ERROR_MESSAGE),
            Map.entry("#result", RESULT_PAYLOAD_JSON),
            Map.entry("#resultReference", RESULT_PAYLOAD_REFERENCE),
            Map.entry("#leaseOwner", LEASE_OWNER),
            Map.entry("#leaseExpires", LEASE_EXPIRES_EPOCH_MS),
            Map.entry("#updated", UPDATED_AT_EPOCH_MS),
            Map.entry("#ttl", TTL_EPOCH_S));
        Map<String, AttributeValue> values = Map.ofEntries(
            Map.entry(":expected", avN(expectedVersion)),
            Map.entry(":outcomeUnknown", avS(ExecutionStatus.REMOTE_OUTCOME_UNKNOWN.name())),
            Map.entry(":nextDue", avN(Long.MAX_VALUE)),
            Map.entry(":transition", avS(transitionKey == null ? "" : transitionKey)),
            Map.entry(":errorCode", avS(errorCode == null ? "" : errorCode)),
            Map.entry(":errorMessage", avS(truncate(errorMessage))),
            Map.entry(":zero", avN(0)),
            Map.entry(":now", avN(nowEpochMs)),
            Map.entry(":one", avN(1)),
            Map.entry(":nowSec", avN(Instant.ofEpochMilli(nowEpochMs).getEpochSecond())));
        UpdateItemRequest request = UpdateItemRequest.builder()
            .tableName(executionTable())
            .key(executionPrimaryKey(tenantId, executionId))
            .conditionExpression("#version = :expected AND (attribute_not_exists(#ttl) OR #ttl > :nowSec)")
            .updateExpression(
                "SET #status = :outcomeUnknown, #version = #version + :one, #nextDue = :nextDue, " +
                    "#transition = :transition, #errorCode = :errorCode, #errorMessage = :errorMessage, " +
                    "#leaseExpires = :zero, #updated = :now REMOVE #result, #resultReference, #leaseOwner")
            .expressionAttributeNames(names)
            .expressionAttributeValues(values)
            .returnValues(ReturnValue.ALL_NEW)
            .build();
        try {
            Map<String, AttributeValue> attributes = dynamoClient().updateItem(request).attributes();
            if (attributes == null || attributes.isEmpty()) {
                return Optional.empty();
            }
            return Optional.of(toRecord(attributes));
        } catch (ConditionalCheckFailedException ignored) {
            return Optional.empty();
        }
    }

    private Optional<ExecutionRecord<Object, Object>> deferCircuitBlocking(
        String tenantId,
        String executionId,
        long expectedVersion,
        long nextDueEpochMs,
        String transitionKey,
        String circuitIdentity,
        String reason,
        String errorMessage,
        long firstCircuitDeferredAtEpochMs,
        int circuitDeferralCount,
        long nowEpochMs
    ) {
        String normalizedReason = reason == null ? "circuit_open" : reason;
        if ("circuit_maintenance_hold".equals(normalizedReason)) {
            Optional<ExecutionRecord<Object, Object>> preClaimDeferred = executeDeferCircuitUpdate(
                tenantId, executionId, expectedVersion, nextDueEpochMs, transitionKey, circuitIdentity,
                normalizedReason, errorMessage, firstCircuitDeferredAtEpochMs, circuitDeferralCount, nowEpochMs,
                false, true);
            if (preClaimDeferred.isPresent()) {
                return preClaimDeferred;
            }
            return executeDeferCircuitUpdate(
                tenantId, executionId, expectedVersion, nextDueEpochMs, transitionKey, circuitIdentity,
                normalizedReason, errorMessage, firstCircuitDeferredAtEpochMs, circuitDeferralCount, nowEpochMs,
                true, true);
        }
        return executeDeferCircuitUpdate(
            tenantId, executionId, expectedVersion, nextDueEpochMs, transitionKey, circuitIdentity,
            normalizedReason, errorMessage, firstCircuitDeferredAtEpochMs, circuitDeferralCount, nowEpochMs,
            false, false);
    }

    private Optional<ExecutionRecord<Object, Object>> executeDeferCircuitUpdate(
        String tenantId,
        String executionId,
        long expectedVersion,
        long nextDueEpochMs,
        String transitionKey,
        String circuitIdentity,
        String normalizedReason,
        String errorMessage,
        long firstCircuitDeferredAtEpochMs,
        int circuitDeferralCount,
        long nowEpochMs,
        boolean decrementRunningTransition,
        boolean fenceRunningStatus
    ) {
        Map<String, String> names = new HashMap<>(Map.ofEntries(
            Map.entry("#status", STATUS), Map.entry("#version", VERSION), Map.entry("#nextDue", NEXT_DUE_EPOCH_MS),
            Map.entry("#transition", LAST_TRANSITION_KEY), Map.entry("#errorCode", ERROR_CODE),
            Map.entry("#errorMessage", ERROR_MESSAGE), Map.entry("#firstDeferred", FIRST_CIRCUIT_DEFERRED_AT_EPOCH_MS),
            Map.entry("#deferrals", CIRCUIT_DEFERRAL_COUNT), Map.entry("#identity", CIRCUIT_IDENTITY),
            Map.entry("#leaseOwner", LEASE_OWNER), Map.entry("#leaseExpires", LEASE_EXPIRES_EPOCH_MS),
            Map.entry("#result", RESULT_PAYLOAD_JSON), Map.entry("#resultReference", RESULT_PAYLOAD_REFERENCE),
            Map.entry("#updated", UPDATED_AT_EPOCH_MS),
            Map.entry("#ttl", TTL_EPOCH_S)));
        Map<String, AttributeValue> values = new HashMap<>(Map.ofEntries(
            Map.entry(":expected", avN(expectedVersion)), Map.entry(":retry", avS(ExecutionStatus.WAIT_RETRY.name())),
            Map.entry(":nextDue", avN(nextDueEpochMs)), Map.entry(":transition", avS(transitionKey == null ? "" : transitionKey)),
            Map.entry(":errorCode", avS(normalizedReason)),
            Map.entry(":errorMessage", avS(truncate(errorMessage))),
            Map.entry(":firstDeferred", avN(firstCircuitDeferredAtEpochMs)),
            Map.entry(":deferrals", avN(circuitDeferralCount)),
            Map.entry(":identity", avS(circuitIdentity == null ? "" : circuitIdentity)),
            Map.entry(":zero", avN(0)), Map.entry(":now", avN(nowEpochMs)), Map.entry(":one", avN(1)),
            Map.entry(":nowSec", avN(Instant.ofEpochMilli(nowEpochMs).getEpochSecond()))));
        String condition = "#version = :expected AND (attribute_not_exists(#ttl) OR #ttl > :nowSec)";
        String update = "SET #status = :retry, #version = #version + :one, #nextDue = :nextDue, "
            + "#transition = :transition, #errorCode = :errorCode, #errorMessage = :errorMessage, "
            + "#firstDeferred = :firstDeferred, #deferrals = :deferrals, #identity = :identity, "
            + "#leaseExpires = :zero, #updated = :now";
        if (fenceRunningStatus) {
            names.put("#executedTransitions", EXECUTED_TRANSITIONS);
            values.put(":running", avS(ExecutionStatus.RUNNING.name()));
            if (decrementRunningTransition) {
                condition = condition + " AND #status = :running AND #executedTransitions >= :one";
                update = update + ", #executedTransitions = #executedTransitions - :one";
            } else {
                condition = condition
                    + " AND (#status <> :running OR attribute_not_exists(#executedTransitions) OR #executedTransitions = :zero)";
            }
        }
        update = update + " REMOVE #result, #resultReference, #leaseOwner";
        UpdateItemRequest request = UpdateItemRequest.builder().tableName(executionTable())
            .key(executionPrimaryKey(tenantId, executionId))
            .conditionExpression(condition)
            .updateExpression(update)
            .expressionAttributeNames(names).expressionAttributeValues(values).returnValues(ReturnValue.ALL_NEW).build();
        try {
            Map<String, AttributeValue> attributes = dynamoClient().updateItem(request).attributes();
            return attributes == null || attributes.isEmpty() ? Optional.empty() : Optional.of(toRecord(attributes));
        } catch (ConditionalCheckFailedException ignored) {
            return Optional.empty();
        }
    }

    private Optional<ExecutionRecord<Object, Object>> markTerminalFailureBlocking(
        String tenantId,
        String executionId,
        long expectedVersion,
        ExecutionStatus finalStatus,
        String transitionKey,
        String errorCode,
        String errorMessage,
        int failedStepIndex,
        Optional<String> failedCommandId,
        long nowEpochMs
    ) {
        Optional<ExecutionRecord<Object, Object>> current = getExecutionBlocking(tenantId, executionId, nowEpochMs);
        if (current.filter(record -> record.version() == expectedVersion).isEmpty()) {
            return Optional.empty();
        }
        Map<String, String> names = Map.ofEntries(
            Map.entry("#status", STATUS),
            Map.entry("#version", VERSION),
            Map.entry("#nextDue", NEXT_DUE_EPOCH_MS),
            Map.entry("#transition", LAST_TRANSITION_KEY),
            Map.entry("#errorCode", ERROR_CODE),
            Map.entry("#errorMessage", ERROR_MESSAGE),
            Map.entry("#result", RESULT_PAYLOAD_JSON),
            Map.entry("#resultReference", RESULT_PAYLOAD_REFERENCE),
            Map.entry("#leaseOwner", LEASE_OWNER),
            Map.entry("#leaseExpires", LEASE_EXPIRES_EPOCH_MS),
            Map.entry("#redriveIntent", REDRIVE_INTENT),
            Map.entry("#failedStep", FAILED_STEP_INDEX),
            Map.entry("#failedCommand", FAILED_COMMAND_ID),
            Map.entry("#updated", UPDATED_AT_EPOCH_MS),
            Map.entry("#ttl", TTL_EPOCH_S));
        Map<String, AttributeValue> values = new HashMap<>(Map.ofEntries(
            Map.entry(":expected", avN(expectedVersion)),
            Map.entry(":finalStatus", avS(finalStatus.name())),
            Map.entry(":transition", avS(transitionKey == null ? "" : transitionKey)),
            Map.entry(":errorCode", avS(errorCode == null ? "" : errorCode)),
            Map.entry(":errorMessage", avS(truncate(errorMessage))),
            Map.entry(":failedStep", avN(failedStepIndex)),
            Map.entry(":zero", avN(0)),
            Map.entry(":now", avN(nowEpochMs)),
            Map.entry(":one", avN(1)),
            Map.entry(":nowSec", avN(Instant.ofEpochMilli(nowEpochMs).getEpochSecond()))));
        failedCommandId.filter(value -> !value.isBlank())
            .ifPresent(value -> values.put(":failedCommand", avS(value)));

        UpdateItemRequest request = UpdateItemRequest.builder()
            .tableName(executionTable())
            .key(executionPrimaryKey(tenantId, executionId))
            .conditionExpression("#version = :expected AND (attribute_not_exists(#ttl) OR #ttl > :nowSec)")
            .updateExpression(
                "SET #status = :finalStatus, #version = #version + :one, #nextDue = :now, #transition = :transition, " +
                    "#errorCode = :errorCode, #errorMessage = :errorMessage, #failedStep = :failedStep, " +
                    (values.containsKey(":failedCommand") ? "#failedCommand = :failedCommand, " : "") +
                    "#leaseExpires = :zero, #updated = :now " +
                    "REMOVE #result, #resultReference, #leaseOwner, #redriveIntent" +
                    (values.containsKey(":failedCommand") ? "" : ", #failedCommand"))
            .expressionAttributeNames(names)
            .expressionAttributeValues(values)
            .returnValues(ReturnValue.ALL_NEW)
            .build();
        if (current.filter(execution -> execution.status() == ExecutionStatus.WAITING_EXTERNAL
            && execution.awaitUnitId() != null && !execution.awaitUnitId().isBlank()).isPresent()) {
            ExecutionRecord<Object, Object> execution = current.orElseThrow();
            return commitAwaitRelease(request, execution, execution.awaitUnitId(),
                AwaitReleaseDisposition.TERMINAL_FAILED, nowEpochMs);
        }
        try {
            Map<String, AttributeValue> attributes = dynamoClient().updateItem(request).attributes();
            if (attributes == null || attributes.isEmpty()) {
                return Optional.empty();
            }
            return Optional.of(toRecord(attributes));
        } catch (ConditionalCheckFailedException ignored) {
            return Optional.empty();
        }
    }

    private Optional<ExecutionRecord<Object, Object>> redriveTerminalExecutionBlocking(
        String tenantId,
        String executionId,
        long expectedVersion,
        boolean allowFailed,
        ExecutionRedriveIntent intent,
        Optional<String> targetCommandId,
        Optional<String> reason,
        String transitionKey,
        long nowEpochMs
    ) {
        Map<String, String> names = new HashMap<>(Map.ofEntries(
            Map.entry("#status", STATUS),
            Map.entry("#version", VERSION),
            Map.entry("#attempt", ATTEMPT),
            Map.entry("#stepRetries", STEP_RETRIES),
            Map.entry("#nextDue", NEXT_DUE_EPOCH_MS),
            Map.entry("#transition", LAST_TRANSITION_KEY),
            Map.entry("#errorCode", ERROR_CODE),
            Map.entry("#errorMessage", ERROR_MESSAGE),
            Map.entry("#result", RESULT_PAYLOAD_JSON),
            Map.entry("#resultReference", RESULT_PAYLOAD_REFERENCE),
            Map.entry("#leaseOwner", LEASE_OWNER),
            Map.entry("#leaseExpires", LEASE_EXPIRES_EPOCH_MS),
            Map.entry("#redriveIntent", REDRIVE_INTENT),
            Map.entry("#redriveTarget", REDRIVE_TARGET_COMMAND_ID),
            Map.entry("#redriveReason", REDRIVE_REASON),
            Map.entry("#awaitCause", AWAIT_OCCURRENCE_CAUSE),
            Map.entry("#currentStep", CURRENT_STEP_INDEX),
            Map.entry("#updated", UPDATED_AT_EPOCH_MS),
            Map.entry("#ttl", TTL_EPOCH_S)));
        Map<String, AttributeValue> values = new HashMap<>();
        values.put(":expected", avN(expectedVersion));
        values.put(":queued", avS(ExecutionStatus.QUEUED.name()));
        values.put(":transition", avS(transitionKey == null ? "" : transitionKey));
        values.put(":redriveIntent", avS(intent.name()));
        values.put(":zero", avN(0));
        values.put(":now", avN(nowEpochMs));
        values.put(":one", avN(1));
        values.put(":nowSec", avN(Instant.ofEpochMilli(nowEpochMs).getEpochSecond()));
        boolean reissue = intent == ExecutionRedriveIntent.REISSUE_COMMAND;
        if (reissue) {
            if (allowFailed) {
                throw new IllegalArgumentException("Command reissue does not accept allowFailed=true");
            }
            String target = targetCommandId.filter(value -> !value.isBlank()).orElseThrow(() ->
                new IllegalArgumentException("Command reissue requires targetCommandId"));
            String auditReason = reason.filter(value -> !value.isBlank()).orElseThrow(() ->
                new IllegalArgumentException("Command reissue requires a nonblank reason"));
            values.put(":succeeded", avS(ExecutionStatus.SUCCEEDED.name()));
            values.put(":redriveTarget", avS(target));
            values.put(":redriveReason", avS(auditReason));
            values.put(":awaitCause", avS(reissueOccurrenceCause(tenantId, executionId,
                expectedVersion + 1, target)));
        } else {
            values.put(":dlq", avS(ExecutionStatus.DLQ.name()));
            names.remove("#currentStep");
            names.remove("#awaitCause");
        }
        if (allowFailed) {
            values.put(":failed", avS(ExecutionStatus.FAILED.name()));
            values.put(":remoteOutcomeUnknown", avS(ExecutionStatus.REMOTE_OUTCOME_UNKNOWN.name()));
        }

        String statusCondition = reissue
            ? "#status = :succeeded"
            : allowFailed
                ? "(#status = :dlq OR #status = :failed OR #status = :remoteOutcomeUnknown)"
                : "#status = :dlq";
        String reissueSet = "";
        List<String> removeAttributes = new ArrayList<>(List.of(
            "#result", "#resultReference", "#errorCode", "#errorMessage", "#leaseOwner"));
        if (reissue) {
            Map<String, AttributeValue> persisted = readExecutionItem(tenantId, executionId);
            InitialInputRestore restore = initialInputRestore(persisted, names, values);
            reissueSet = "#currentStep = :zero, #redriveTarget = :redriveTarget, "
                + "#redriveReason = :redriveReason, #awaitCause = :awaitCause, " + restore.setClause();
            removeAttributes.addAll(restore.removeNames());
        } else {
            removeAttributes.add("#redriveTarget");
            removeAttributes.add("#redriveReason");
        }
        UpdateItemRequest request = UpdateItemRequest.builder()
            .tableName(executionTable())
            .key(executionPrimaryKey(tenantId, executionId))
            .conditionExpression(
                "#version = :expected AND "
                    + statusCondition
                    + " AND (attribute_not_exists(#ttl) OR #ttl > :nowSec)")
            .updateExpression(
                "SET #status = :queued, #version = #version + :one, #attempt = #attempt + :one, " +
                    "#stepRetries = :zero, #nextDue = :now, #transition = :transition, #redriveIntent = :redriveIntent, " +
                    reissueSet +
                    "#leaseExpires = :zero, #updated = :now " +
                    "REMOVE " + String.join(", ", removeAttributes))
            .expressionAttributeNames(names)
            .expressionAttributeValues(values)
            .returnValues(ReturnValue.ALL_NEW)
            .build();
        try {
            Map<String, AttributeValue> attributes = dynamoClient().updateItem(request).attributes();
            if (attributes == null || attributes.isEmpty()) {
                return Optional.empty();
            }
            return Optional.of(toRecord(attributes));
        } catch (ConditionalCheckFailedException ignored) {
            return Optional.empty();
        }
    }

    private static InitialInputRestore initialInputRestore(
        Map<String, AttributeValue> persisted,
        Map<String, String> names,
        Map<String, AttributeValue> values
    ) {
        if (!persisted.containsKey(INITIAL_INPUT_PAYLOAD_JSON)
            && !persisted.containsKey(INITIAL_INPUT_PAYLOAD_REFERENCE)) {
            throw new IllegalStateException(
                "Command reissue requires the retained initial execution input");
        }
        var attributes = INITIAL_INPUT_ATTRIBUTES;
        List<String> setExpressions = new ArrayList<>();
        List<String> removeNames = new ArrayList<>();
        for (int index = 0; index < attributes.size(); index++) {
            Map.Entry<String, String> attribute = attributes.get(index);
            String name = "#restoreInitialInput" + index;
            names.put(name, attribute.getKey());
            AttributeValue initialValue = persisted.get(attribute.getValue());
            if (initialValue == null) {
                removeNames.add(name);
                continue;
            }
            String value = ":restoreInitialInput" + index;
            values.put(value, initialValue);
            setExpressions.add(name + " = " + value);
        }
        return new InitialInputRestore(String.join(", ", setExpressions) + ", ", List.copyOf(removeNames));
    }

    private record InitialInputRestore(String setClause, List<String> removeNames) {
    }

    private Optional<ExecutionRecord<Object, Object>> cancelExecutionBlocking(
        String tenantId,
        String executionId,
        long expectedVersion,
        String reason,
        long nowEpochMs
    ) {
        Optional<ExecutionRecord<Object, Object>> current = getExecutionBlocking(tenantId, executionId, nowEpochMs);
        if (current.filter(record -> record.version() == expectedVersion).isEmpty()) {
            return Optional.empty();
        }
        String normalizedReason = reason == null || reason.isBlank() ? "operator" : reason.trim();
        Map<String, String> names = Map.ofEntries(
            Map.entry("#status", STATUS),
            Map.entry("#version", VERSION),
            Map.entry("#updatedAt", UPDATED_AT_EPOCH_MS),
            Map.entry("#errorCode", ERROR_CODE),
            Map.entry("#errorMessage", ERROR_MESSAGE),
            Map.entry("#leaseOwner", LEASE_OWNER),
            Map.entry("#leaseExpires", LEASE_EXPIRES_EPOCH_MS),
            Map.entry("#nextDue", NEXT_DUE_EPOCH_MS),
            Map.entry("#ttl", TTL_EPOCH_S));
        Map<String, AttributeValue> values = Map.ofEntries(
            Map.entry(":expectedVersion", avN(expectedVersion)),
            Map.entry(":nextVersion", avN(expectedVersion + 1)),
            Map.entry(":queued", avS(ExecutionStatus.QUEUED.name())),
            Map.entry(":running", avS(ExecutionStatus.RUNNING.name())),
            Map.entry(":waitingExternal", avS(ExecutionStatus.WAITING_EXTERNAL.name())),
            Map.entry(":waitRetry", avS(ExecutionStatus.WAIT_RETRY.name())),
            Map.entry(":cancelled", avS(ExecutionStatus.CANCELLED.name())),
            Map.entry(":now", avN(nowEpochMs)),
            Map.entry(":errorCode", avS(ExecutionStatus.CANCELLED.name())),
            Map.entry(":reason", avS(truncate(normalizedReason))),
            Map.entry(":nowSec", avN(Instant.ofEpochMilli(nowEpochMs).getEpochSecond())));
        UpdateItemRequest request = UpdateItemRequest.builder()
            .tableName(executionTable())
            .key(executionPrimaryKey(tenantId, executionId))
            .conditionExpression(
                "attribute_exists(tenant_id) AND attribute_exists(execution_id) "
                    + "AND #version = :expectedVersion "
                    + "AND #status IN (:queued, :running, :waitingExternal, :waitRetry) "
                    + "AND (attribute_not_exists(#ttl) OR #ttl > :nowSec)")
            .updateExpression(
                "SET #status = :cancelled, #version = :nextVersion, #updatedAt = :now, "
                    + "#errorCode = :errorCode, #errorMessage = :reason "
                    + "REMOVE #leaseOwner, #leaseExpires, #nextDue")
            .expressionAttributeNames(names)
            .expressionAttributeValues(values)
            .returnValues(ReturnValue.ALL_NEW)
            .build();
        if (current.filter(execution -> execution.status() == ExecutionStatus.WAITING_EXTERNAL
            && execution.awaitUnitId() != null && !execution.awaitUnitId().isBlank()).isPresent()) {
            ExecutionRecord<Object, Object> execution = current.orElseThrow();
            return commitAwaitRelease(request, execution, execution.awaitUnitId(),
                AwaitReleaseDisposition.TERMINAL_FAILED, nowEpochMs);
        }
        try {
            Map<String, AttributeValue> attributes = dynamoClient().updateItem(request).attributes();
            if (attributes == null || attributes.isEmpty()) {
                return Optional.empty();
            }
            return Optional.of(toRecord(attributes));
        } catch (ConditionalCheckFailedException ignored) {
            return Optional.empty();
        }
    }

    private List<ExecutionRecord<Object, Object>> findDueExecutionsBlocking(
        long nowEpochMs,
        int limit,
        java.util.Set<String> excludedWaitRetryCircuitIdentities
    ) {
        Map<String, String> names = new HashMap<>(Map.of(
            "#status", STATUS,
            "#nextDue", NEXT_DUE_EPOCH_MS,
            "#leaseOwner", LEASE_OWNER,
            "#leaseExpires", LEASE_EXPIRES_EPOCH_MS,
            "#ttl", TTL_EPOCH_S));
        Map<String, AttributeValue> values = new HashMap<>(Map.of(
            ":now", avN(nowEpochMs),
            ":succeeded", avS(ExecutionStatus.SUCCEEDED.name()),
            ":waitingExternal", avS(ExecutionStatus.WAITING_EXTERNAL.name()),
            ":failed", avS(ExecutionStatus.FAILED.name()),
            ":dlq", avS(ExecutionStatus.DLQ.name()),
            ":cancelled", avS(ExecutionStatus.CANCELLED.name()),
            ":remoteOutcomeUnknown", avS(ExecutionStatus.REMOTE_OUTCOME_UNKNOWN.name()),
            ":nowSec", avN(Instant.ofEpochMilli(nowEpochMs).getEpochSecond())));
        StringBuilder filter = new StringBuilder(
            "#nextDue <= :now " +
                "AND (attribute_not_exists(#leaseOwner) OR #leaseExpires <= :now) " +
                "AND #status <> :succeeded AND #status <> :waitingExternal AND #status <> :failed AND #status <> :dlq " +
                "AND #status <> :cancelled AND #status <> :remoteOutcomeUnknown " +
                "AND (attribute_not_exists(#ttl) OR #ttl > :nowSec)");
        if (!excludedWaitRetryCircuitIdentities.isEmpty() && excludedWaitRetryCircuitIdentities.size() <= 25) {
            names.put("#circuitIdentity", CIRCUIT_IDENTITY);
            values.put(":waitRetry", avS(ExecutionStatus.WAIT_RETRY.name()));
            List<String> placeholders = new ArrayList<>();
            int idx = 0;
            for (String circuitId : excludedWaitRetryCircuitIdentities) {
                String placeholder = ":exclCircuit" + (idx++);
                placeholders.add(placeholder);
                values.put(placeholder, avS(circuitId));
            }
            filter.append(" AND NOT (#status = :waitRetry AND #circuitIdentity IN (")
                .append(String.join(", ", placeholders))
                .append("))");
        }

        int candidateLimit = Math.max(limit * 3, limit);
        List<ExecutionRecord<Object, Object>> due = new ArrayList<>();

        Map<String, AttributeValue> exclusiveStartKey = null;
        while (true) {
            ScanRequest.Builder requestBuilder = ScanRequest.builder()
                .tableName(executionTable())
                .filterExpression(filter.toString())
                .expressionAttributeNames(names)
                .expressionAttributeValues(values)
                .limit(candidateLimit);
            if (exclusiveStartKey != null && !exclusiveStartKey.isEmpty()) {
                requestBuilder.exclusiveStartKey(exclusiveStartKey);
            }

            ScanResponse response = dynamoClient().scan(requestBuilder.build());
            if (response.items() != null) {
                for (Map<String, AttributeValue> item : response.items()) {
                    ExecutionRecord<Object, Object> record = toRecord(item);
                    if (!isExpired(record, nowEpochMs)
                        && !(record.status() == ExecutionStatus.WAIT_RETRY
                            && record.circuitIdentity() != null
                            && excludedWaitRetryCircuitIdentities.contains(record.circuitIdentity()))) {
                        due.add(record);
                    }
                }
            }

            if (due.size() >= candidateLimit || response.lastEvaluatedKey() == null || response.lastEvaluatedKey().isEmpty()) {
                break;
            }
            exclusiveStartKey = response.lastEvaluatedKey();
        }

        if (due.isEmpty()) {
            return List.of();
        }
        due.sort(Comparator.comparingLong(ExecutionRecord::nextDueEpochMs));
        if (due.size() > limit) {
            return List.copyOf(due.subList(0, limit));
        }
        return List.copyOf(due);
    }

    private InFlightExecutionObservation observeInFlightExecutionsBlocking(
        Optional<String> tenantId,
        Optional<String> pipelineId,
        long nowEpochMs
    ) {
        long nowSec = Instant.ofEpochMilli(nowEpochMs).getEpochSecond();
        Map<String, String> names = new HashMap<>();
        names.put("#status", STATUS);
        names.put("#leaseOwner", LEASE_OWNER);
        names.put("#leaseExpires", LEASE_EXPIRES_EPOCH_MS);
        names.put("#ttl", TTL_EPOCH_S);

        Map<String, AttributeValue> values = new HashMap<>();
        values.put(":running", avS(ExecutionStatus.RUNNING.name()));
        values.put(":nowSec", avN(nowSec));

        StringBuilder filter = new StringBuilder(
            "#status = :running AND (attribute_not_exists(#ttl) OR #ttl > :nowSec)");
        if (pipelineId.isPresent()) {
            names.put("#pipeline", PIPELINE_ID);
            values.put(":pipeline", avS(pipelineId.orElseThrow()));
            filter.append(" AND #pipeline = :pipeline");
        }

        int activeLeased = 0;
        int expiredLease = 0;
        Map<String, AttributeValue> exclusiveStartKey = null;

        if (tenantId.isPresent()) {
            names.put("#tenant", TENANT_ID);
            values.put(":tenant", avS(tenantId.orElseThrow()));
            while (true) {
                QueryRequest.Builder query = QueryRequest.builder()
                    .tableName(executionTable())
                    .consistentRead(true)
                    .keyConditionExpression("#tenant = :tenant")
                    .filterExpression(filter.toString())
                    .projectionExpression("#status, #leaseOwner, #leaseExpires, #ttl")
                    .expressionAttributeNames(names)
                    .expressionAttributeValues(values);
                if (exclusiveStartKey != null && !exclusiveStartKey.isEmpty()) {
                    query.exclusiveStartKey(exclusiveStartKey);
                }
                QueryResponse response = dynamoClient().query(query.build());
                if (response.items() != null) {
                    for (Map<String, AttributeValue> item : response.items()) {
                        if (isLiveRunningLeaseItem(item, nowEpochMs, nowSec)) {
                            activeLeased++;
                        } else if (!isExpiredItem(item, nowSec)) {
                            expiredLease++;
                        }
                    }
                }
                if (response.lastEvaluatedKey() == null || response.lastEvaluatedKey().isEmpty()) {
                    break;
                }
                exclusiveStartKey = response.lastEvaluatedKey();
            }
            return new InFlightExecutionObservation(activeLeased, expiredLease);
        }

        while (true) {
            ScanRequest.Builder scan = ScanRequest.builder()
                .tableName(executionTable())
                .consistentRead(true)
                .filterExpression(filter.toString())
                .projectionExpression("#status, #leaseOwner, #leaseExpires, #ttl")
                .expressionAttributeNames(names)
                .expressionAttributeValues(values);
            if (exclusiveStartKey != null && !exclusiveStartKey.isEmpty()) {
                scan.exclusiveStartKey(exclusiveStartKey);
            }
            ScanResponse response = dynamoClient().scan(scan.build());
            if (response.items() != null) {
                for (Map<String, AttributeValue> item : response.items()) {
                    if (isLiveRunningLeaseItem(item, nowEpochMs, nowSec)) {
                        activeLeased++;
                    } else if (!isExpiredItem(item, nowSec)) {
                        expiredLease++;
                    }
                }
            }
            if (response.lastEvaluatedKey() == null || response.lastEvaluatedKey().isEmpty()) {
                break;
            }
            exclusiveStartKey = response.lastEvaluatedKey();
        }
        return new InFlightExecutionObservation(activeLeased, expiredLease);
    }

    private static boolean isExpiredItem(Map<String, AttributeValue> item, long nowSec) {
        long ttl = readLong(item, TTL_EPOCH_S);
        return ttl > 0L && ttl <= nowSec;
    }

    private static boolean isLiveRunningLeaseItem(Map<String, AttributeValue> item, long nowEpochMs, long nowSec) {
        if (isExpiredItem(item, nowSec)) {
            return false;
        }
        String leaseOwner = readString(item, LEASE_OWNER);
        long leaseExpires = readLong(item, LEASE_EXPIRES_EPOCH_MS);
        return leaseOwner != null && !leaseOwner.isBlank() && leaseExpires > nowEpochMs;
    }

    private Optional<ExecutionRecord<Object, Object>> findExistingByScopedExecutionKey(
        String tenantId,
        String scopedExecutionKey,
        long nowEpochMs
    ) {
        GetItemRequest keyRequest = GetItemRequest.builder()
            .tableName(executionKeyTable())
            .key(Map.of(TENANT_EXECUTION_KEY, avS(scopedExecutionKey)))
            .consistentRead(true)
            .build();
        Map<String, AttributeValue> keyItem = dynamoClient().getItem(keyRequest).item();
        if (keyItem == null || keyItem.isEmpty()) {
            return Optional.empty();
        }
        String executionId = readString(keyItem, EXECUTION_ID);
        if (executionId == null || executionId.isBlank()) {
            return Optional.empty();
        }
        Optional<ExecutionRecord<Object, Object>> existing = getExecutionBlocking(tenantId, executionId, nowEpochMs);
        if (existing.isPresent()) {
            return existing;
        }
        deleteExecutionKey(scopedExecutionKey, executionId);
        return Optional.empty();
    }

    private void writeNewExecution(
        String scopedExecutionKey,
        ExecutionRecord<Object, Object> record,
        Optional<String> inputCanonicalTypeId,
        long nowEpochMs,
        long ttlEpochS
    ) {
        Map<String, AttributeValue> executionItem = toItem(record, inputCanonicalTypeId);
        Map<String, AttributeValue> keyItem = new HashMap<>();
        keyItem.put(TENANT_EXECUTION_KEY, avS(scopedExecutionKey));
        keyItem.put(TENANT_ID, avS(record.tenantId()));
        keyItem.put(EXECUTION_ID, avS(record.executionId()));
        keyItem.put(CREATED_AT_EPOCH_MS, avN(nowEpochMs));
        keyItem.put(UPDATED_AT_EPOCH_MS, avN(nowEpochMs));
        keyItem.put(TTL_EPOCH_S, avN(ttlEpochS));

        Put putExecution = Put.builder()
            .tableName(executionTable())
            .item(executionItem)
            .conditionExpression("attribute_not_exists(#tenantId) AND attribute_not_exists(#executionId)")
            .expressionAttributeNames(Map.of("#tenantId", TENANT_ID, "#executionId", EXECUTION_ID))
            .build();

        Put putKey = Put.builder()
            .tableName(executionKeyTable())
            .item(keyItem)
            .conditionExpression("attribute_not_exists(#scopedExecutionKey)")
            .expressionAttributeNames(Map.of("#scopedExecutionKey", TENANT_EXECUTION_KEY))
            .build();

        TransactWriteItemsRequest request = TransactWriteItemsRequest.builder()
            .transactItems(
                TransactWriteItem.builder().put(putExecution).build(),
                TransactWriteItem.builder().put(putKey).build())
            .build();
        dynamoClient().transactWriteItems(request);
    }

    private void deleteExpiredRecord(ExecutionRecord<Object, Object> record) {
        try {
            dynamoClient().deleteItem(DeleteItemRequest.builder()
                .tableName(executionTable())
                .key(executionPrimaryKey(record.tenantId(), record.executionId()))
                .build());
        } catch (Exception ignored) {
            // Best-effort cleanup for expired items.
        }
        deleteExecutionKey(scopedExecutionKey(record.tenantId(), record.executionKey()), record.executionId());
    }

    private void deleteExecutionKey(String scopedExecutionKey, String expectedExecutionId) {
        try {
            DeleteItemRequest.Builder builder = DeleteItemRequest.builder()
                .tableName(executionKeyTable())
                .key(Map.of(TENANT_EXECUTION_KEY, avS(scopedExecutionKey)));
            if (expectedExecutionId != null && !expectedExecutionId.isBlank()) {
                builder.conditionExpression("#execId = :execId")
                    .expressionAttributeNames(Map.of("#execId", EXECUTION_ID))
                    .expressionAttributeValues(Map.of(":execId", avS(expectedExecutionId)));
            }
            dynamoClient().deleteItem(builder.build());
        } catch (Exception ignored) {
            // Best-effort cleanup for stale dedup keys; conditional failures preserve fresh mappings.
        }
    }

    private Map<String, AttributeValue> toItem(ExecutionRecord<Object, Object> record) {
        return toItem(record, Optional.empty());
    }

    private Map<String, AttributeValue> toItem(
        ExecutionRecord<Object, Object> record,
        Optional<String> inputCanonicalTypeId
    ) {
        Map<String, AttributeValue> item = new HashMap<>();
        item.put(TENANT_ID, avS(record.tenantId()));
        item.put(EXECUTION_ID, avS(record.executionId()));
        item.put(EXECUTION_KEY, avS(record.executionKey()));
        item.put(PIPELINE_ID, avS(record.pipelineId()));
        item.put(CONTRACT_VERSION, avS(record.contractVersion()));
        item.put(RELEASE_VERSION, avS(record.releaseVersion()));
        item.put(RESULT_SHAPE, avS(record.resultShape().name()));
        item.put(STATUS, avS(record.status().name()));
        item.put(VERSION, avN(record.version()));
        item.put(CURRENT_STEP_INDEX, avN(record.currentStepIndex()));
        item.put(ATTEMPT, avN(record.attempt()));
        item.put(LEASE_EXPIRES_EPOCH_MS, avN(record.leaseExpiresEpochMs()));
        item.put(NEXT_DUE_EPOCH_MS, avN(record.nextDueEpochMs()));
        item.put(CREATED_AT_EPOCH_MS, avN(record.createdAtEpochMs()));
        item.put(UPDATED_AT_EPOCH_MS, avN(record.updatedAtEpochMs()));
        item.put(TTL_EPOCH_S, avN(record.ttlEpochS()));
        item.put(FIRST_CIRCUIT_DEFERRED_AT_EPOCH_MS, avN(record.firstCircuitDeferredAtEpochMs()));
        item.put(CIRCUIT_DEFERRAL_COUNT, avN(record.circuitDeferralCount()));
        item.put(REDRIVE_INTENT, avS(record.redriveIntent().name()));
        item.put(FAILED_STEP_INDEX, avN(record.failedStepIndex()));
        record.failedCommandId().ifPresent(value -> putIfPresent(item, FAILED_COMMAND_ID, value));
        record.redriveTargetCommandId().ifPresent(value -> putIfPresent(item, REDRIVE_TARGET_COMMAND_ID, value));
        record.redriveReason().ifPresent(value -> putIfPresent(item, REDRIVE_REASON, value));
        record.awaitOccurrenceCause().ifPresent(value -> putIfPresent(item, AWAIT_OCCURRENCE_CAUSE, value));
        record.dispatchPin().ifPresent(pin -> {
            item.put(DISPATCH_ENTRY_ID, avS(pin.entryId()));
            item.put(DISPATCH_DEPLOYMENT_OPERATION_ID, avS(pin.deploymentOperationId()));
        });
        record.pagingState().ifPresent(page -> {
            item.put(PAGE_INDEX, avN(page.pageIndex()));
            item.put(PAGE_SOURCE_IDENTITY, avS(page.sourceIdentity()));
            page.startCheckpoint().ifPresent(value -> item.put(PAGE_START_CHECKPOINT, avS(value)));
            item.put(PAGE_MAX_RECORDS, avN(page.maxRecords()));
            page.suspendedCompletion().ifPresent(completion -> {
                item.put(PAGE_COMPLETION_CONSUMED_RECORDS, avN(completion.consumedRecords()));
                completion.nextCheckpoint().ifPresent(value ->
                    item.put(PAGE_COMPLETION_NEXT_CHECKPOINT, avS(value)));
                item.put(PAGE_COMPLETION_EXHAUSTED, avBool(completion.exhausted()));
            });
        });
        putIfPresent(item, LEASE_OWNER, record.leaseOwner());
        putIfPresent(item, LAST_TRANSITION_KEY, record.lastTransitionKey());
        putInputPayload(item, record, inputCanonicalTypeId, true);
        retainInitialInput(item);
        putIfPresent(item, AWAIT_UNIT_ID, record.awaitUnitId());
        if (record.resultPayload() != null) {
            int remainingInlineBudget = Math.max(0,
                DynamoExecutionPayloadStore.MAX_CHUNK_BYTES - inlinePayloadBytes(item));
            StoredPayload storedResult = storeResultPayload(record, record.resultPayload(), remainingInlineBudget);
            putStoredPayload(item, RESULT_PAYLOAD_JSON, RESULT_PAYLOAD_REFERENCE, RESULT_PAYLOAD_DIGEST, storedResult);
        }
        putIfPresent(item, ERROR_CODE, record.errorCode());
        putIfPresent(item, ERROR_MESSAGE, record.errorMessage());
        putIfPresent(item, CIRCUIT_IDENTITY, record.circuitIdentity());
        return item;
    }

    private void putInputPayload(
        Map<String, AttributeValue> item,
        ExecutionRecord<Object, Object> record,
        Optional<String> inputCanonicalTypeId,
        boolean duplicatedForRetention
    ) {
        Object inputPayload = record.inputPayload();
        if (inputPayload == null) {
            return;
        }
        int maxInlineBytes = duplicatedForRetention
            ? DynamoExecutionPayloadStore.MAX_CHUNK_BYTES / 2
            : DynamoExecutionPayloadStore.MAX_CHUNK_BYTES;
        if (inputPayload instanceof ExecutionInputSnapshot snapshot) {
            item.put(INPUT_SHAPE, avS(snapshot.shape().name()));
            snapshot.pipelineContext().ifPresent(context -> {
                putIfPresent(item, INPUT_PIPELINE_VERSION, context.versionTag());
                putIfPresent(item, INPUT_PIPELINE_REPLAY_MODE, context.replayMode());
                putIfPresent(item, INPUT_PIPELINE_CACHE_POLICY, context.cachePolicy());
            });
            putSerializedInputPayload(item, record, inputCanonicalTypeId, "create", inputPayload, snapshot.payload(),
                maxInlineBytes);
            return;
        }
        putSerializedInputPayload(item, record, inputCanonicalTypeId, "create", inputPayload, inputPayload,
            maxInlineBytes);
    }

    private static int inlinePayloadBytes(Map<String, AttributeValue> item) {
        int total = 0;
        for (String attr : List.of(INPUT_PAYLOAD_JSON, INITIAL_INPUT_PAYLOAD_JSON, RESULT_PAYLOAD_JSON)) {
            AttributeValue value = item.get(attr);
            if (value != null && value.s() != null) {
                total += value.s().getBytes(java.nio.charset.StandardCharsets.UTF_8).length;
            }
        }
        return total;
    }

    private static void retainInitialInput(Map<String, AttributeValue> item) {
        copyAttribute(item, INPUT_SHAPE, INITIAL_INPUT_SHAPE);
        copyAttribute(item, INPUT_PAYLOAD_JSON, INITIAL_INPUT_PAYLOAD_JSON);
        copyAttribute(item, INPUT_PAYLOAD_REFERENCE, INITIAL_INPUT_PAYLOAD_REFERENCE);
        copyAttribute(item, INPUT_PAYLOAD_DIGEST, INITIAL_INPUT_PAYLOAD_DIGEST);
        copyAttribute(item, INPUT_PAYLOAD_TYPE_ID, INITIAL_INPUT_PAYLOAD_TYPE_ID);
        copyAttribute(item, INPUT_PAYLOAD_ENCODING, INITIAL_INPUT_PAYLOAD_ENCODING);
        copyAttribute(item, INPUT_PIPELINE_VERSION, INITIAL_INPUT_PIPELINE_VERSION);
        copyAttribute(item, INPUT_PIPELINE_REPLAY_MODE, INITIAL_INPUT_PIPELINE_REPLAY_MODE);
        copyAttribute(item, INPUT_PIPELINE_CACHE_POLICY, INITIAL_INPUT_PIPELINE_CACHE_POLICY);
    }

    private static void copyAttribute(
        Map<String, AttributeValue> item,
        String source,
        String target
    ) {
        copyAttribute(item, source, item, target);
    }

    private static void copyAttribute(Map<String, AttributeValue> sourceItem, String source,
        Map<String, AttributeValue> targetItem, String target) {
        Optional.ofNullable(sourceItem.get(source)).ifPresent(value -> targetItem.put(target, value));
    }

    private void putSerializedInputPayload(
        Map<String, AttributeValue> item,
        ExecutionRecord<Object, Object> record,
        Optional<String> inputCanonicalTypeId,
        String slot,
        Object originalInput,
        Object inputPayload,
        int maxInlineBytes
    ) {
        SerializedTransitionPayload transitionPayload = null;
        String serialized;
        if (writesTypedDurablePayloads(record)) {
            serialized = serializePayload(record, inputCanonicalTypeId, inputWriteSlot(record), inputPayload);
        } else {
            // Schema-v1 releases still own the external input representation at their worker boundary.
            // Preserve its concrete identity instead of collapsing it into an untyped JSON object.
            transitionPayload = transitionPayloadCodec.encode(inputPayload);
            serialized = transitionPayload.payload();
        }
        StoredPayload storedInput = storeInputPayload(
            record.tenantId(),
            record.executionId(),
            slot,
            originalInput,
            serialized,
            record.updatedAtEpochMs(),
            record.ttlEpochS(),
            maxInlineBytes);
        putStoredPayload(item, INPUT_PAYLOAD_JSON, INPUT_PAYLOAD_REFERENCE, INPUT_PAYLOAD_DIGEST, storedInput);
        if (transitionPayload != null) {
            putIfPresent(item, INPUT_PAYLOAD_TYPE_ID, transitionPayload.payloadTypeId());
            putIfPresent(item, INPUT_PAYLOAD_ENCODING, transitionPayload.payloadEncoding());
        } else if (isTypedDurablePayload(serialized)) {
            putIfPresent(item, INPUT_PAYLOAD_TYPE_ID, "typed-durable");
            putIfPresent(item, INPUT_PAYLOAD_ENCODING, JsonDurablePayloadCodec.ENCODING);
        }
    }

    private StoredPayload storeInputPayload(
        String tenantId,
        String executionId,
        String slot,
        Object originalInput,
        String serialized,
        long nowEpochMs
    ) {
        ExecutionPayloadContext context = executionPayloadContext(tenantId, executionId, nowEpochMs);
        return storeInputPayload(
            tenantId,
            executionId,
            slot,
            originalInput,
            serialized,
            nowEpochMs,
            context.ttlEpochS(),
            DynamoExecutionPayloadStore.MAX_CHUNK_BYTES);
    }

    private StoredPayload storeInputPayload(
        String tenantId,
        String executionId,
        String slot,
        Object originalInput,
        String serialized,
        long nowEpochMs,
        long ttlEpochS,
        int maxInlineBytes
    ) {
        boolean materializedMulti = originalInput instanceof ExecutionInputSnapshot snapshot
            && snapshot.shape() == ExecutionInputShape.MULTI;
        return storePayload(
            tenantId,
            executionId,
            "input:" + slot,
            serialized,
            materializedMulti,
            nowEpochMs,
            ttlEpochS,
            maxInlineBytes);
    }

    private StoredPayload storeResultPayload(
        ExecutionRecord<?, ?> record,
        Object resultPayload
    ) {
        return storeResultPayload(record, resultPayload, DynamoExecutionPayloadStore.MAX_CHUNK_BYTES);
    }

    private StoredPayload storeResultPayload(
        ExecutionRecord<?, ?> record,
        Object resultPayload,
        int maxInlineBytes
    ) {
        if (durablePayloadResolver == null) {
            return storeResultPayload(record.tenantId(), record.executionId(), record.lastTransitionKey(), resultPayload,
                record.updatedAtEpochMs(), record.resultShape() == ExecutionResultShape.MATERIALIZED_MULTI, record.ttlEpochS(),
                maxInlineBytes);
        }
        return storePayload(
            record.tenantId(),
            record.executionId(),
            "result:" + (record.lastTransitionKey() == null ? "terminal" : record.lastTransitionKey()),
            serializePayload(record, ExecutionDurablePayloadResolver.Slot.RESULT,
                canonicalResultPayload(resultPayload)),
            record.resultShape() == ExecutionResultShape.MATERIALIZED_MULTI,
            record.updatedAtEpochMs(),
            record.ttlEpochS(),
            maxInlineBytes);
    }


    private Object canonicalResultPayload(Object resultPayload) {
        if (resultPayload instanceof Iterable<?> items) {
            return java.util.stream.StreamSupport.stream(items.spliterator(), false)
                .map(this::canonicalResultItem)
                .toList();
        }
        return canonicalResultItem(resultPayload);
    }

    private Object canonicalResultItem(Object resultItem) {
        return resultItem instanceof SerializedTransitionPayload serialized
            ? transitionPayloadCodec.decode(serialized)
            : resultItem;
    }

    private StoredPayload storeResultPayload(
        String tenantId,
        String executionId,
        String transitionKey,
        Object resultPayload,
        long nowEpochMs
    ) {
        ExecutionPayloadContext context = executionPayloadContext(tenantId, executionId, nowEpochMs);
        return storeResultPayload(
            tenantId,
            executionId,
            transitionKey,
            resultPayload,
            nowEpochMs,
            context.materializedMulti(),
            context.ttlEpochS(),
            context.remainingResultInlineBudget());
    }

    private StoredPayload storeResultPayload(
        String tenantId,
        String executionId,
        String transitionKey,
        Object resultPayload,
        long nowEpochMs,
        boolean materializedMulti,
        long ttlEpochS
    ) {
        return storeResultPayload(tenantId, executionId, transitionKey, resultPayload, nowEpochMs,
            materializedMulti, ttlEpochS, DynamoExecutionPayloadStore.MAX_CHUNK_BYTES);
    }

    private StoredPayload storeResultPayload(
        String tenantId,
        String executionId,
        String transitionKey,
        Object resultPayload,
        long nowEpochMs,
        boolean materializedMulti,
        long ttlEpochS,
        int maxInlineBytes
    ) {
        return storePayload(
            tenantId,
            executionId,
            "result:" + (transitionKey == null ? "terminal" : transitionKey),
            toJson(serializeResultPayload(resultPayload)),
            materializedMulti,
            nowEpochMs,
            ttlEpochS,
            maxInlineBytes);
    }

    private Object serializeResultPayload(Object resultPayload) {
        if (resultPayload instanceof Iterable<?> items) {
            return java.util.stream.StreamSupport.stream(items.spliterator(), false)
                .map(this::serializeResultItem)
                .toList();
        }
        return serializeResultItem(resultPayload);
    }

    private SerializedTransitionPayload serializeResultItem(Object resultItem) {
        return resultItem instanceof SerializedTransitionPayload serialized
            ? serialized
            : transitionPayloadCodec.encode(resultItem);
    }

    private StoredPayload storePayload(
        String tenantId,
        String executionId,
        String slot,
        String serialized,
        boolean forceExternal,
        long nowEpochMs,
        long ttlEpochS
    ) {
        return storePayload(tenantId, executionId, slot, serialized, forceExternal, nowEpochMs, ttlEpochS,
            DynamoExecutionPayloadStore.MAX_CHUNK_BYTES);
    }

    private StoredPayload storePayload(
        String tenantId,
        String executionId,
        String slot,
        String serialized,
        boolean forceExternal,
        long nowEpochMs,
        long ttlEpochS,
        int maxInlineBytes
    ) {
        String digest = payloadDigest(serialized);
        int limit = Math.min(maxInlineBytes, DynamoExecutionPayloadStore.MAX_CHUNK_BYTES);
        if (!forceExternal && serialized.getBytes(java.nio.charset.StandardCharsets.UTF_8).length <= limit) {
            return StoredPayload.inline(serialized, digest);
        }
        String reference = payloadStore().write(tenantId, executionId, slot, serialized, ttlEpochS);
        return StoredPayload.reference(reference, digest);
    }

    private void putStoredPayload(
        Map<String, AttributeValue> item,
        String inlineAttribute,
        String referenceAttribute,
        String digestAttribute,
        StoredPayload payload
    ) {
        payload.inlinePayload().ifPresent(value -> item.put(inlineAttribute, avS(value)));
        payload.reference().ifPresent(value -> item.put(referenceAttribute, avS(value)));
        payload.digest().ifPresent(value -> item.put(digestAttribute, avS(value)));
    }

    private ExecutionPayloadContext executionPayloadContext(String tenantId, String executionId, long nowEpochMs) {
        var response = dynamoClient().getItem(GetItemRequest.builder()
            .tableName(executionTable())
            .key(executionPrimaryKey(tenantId, executionId))
            .projectionExpression("#resultShape, #ttl, #inputPayload, #initialInputPayload")
            .expressionAttributeNames(Map.of(
                "#resultShape", RESULT_SHAPE,
                "#ttl", TTL_EPOCH_S,
                "#inputPayload", INPUT_PAYLOAD_JSON,
                "#initialInputPayload", INITIAL_INPUT_PAYLOAD_JSON))
            .consistentRead(true)
            .build());
        Map<String, AttributeValue> item = response == null || response.item() == null ? Map.of() : response.item();
        boolean materializedMulti = ExecutionResultShape.MATERIALIZED_MULTI.name().equals(readString(item, RESULT_SHAPE));
        long fallbackTtl = Instant.ofEpochMilli(nowEpochMs)
            .plus(java.time.Duration.ofDays(Math.max(1, orchestratorConfig.executionTtlDays())))
            .getEpochSecond();
        long ttlEpochS = readLong(item, TTL_EPOCH_S);
        int existingInputBytes = inlinePayloadBytes(item);
        int remainingResultInlineBudget = Math.max(0,
            DynamoExecutionPayloadStore.MAX_CHUNK_BYTES - existingInputBytes);
        return new ExecutionPayloadContext(
            materializedMulti,
            ttlEpochS > 0 ? ttlEpochS : fallbackTtl,
            remainingResultInlineBudget);
    }

    private DynamoExecutionPayloadStore payloadStore() {
        DynamoExecutionPayloadStore current = payloadStore;
        if (current != null) {
            return current;
        }
        synchronized (this) {
            if (payloadStore == null) {
                payloadStore = new DynamoExecutionPayloadStore(this::dynamoClient, this::executionPayloadTable);
            }
            return payloadStore;
        }
    }

    private record StoredPayload(Optional<String> inlinePayload, Optional<String> reference, Optional<String> digest) {
        private static StoredPayload inline(String payload, String digest) {
            return new StoredPayload(Optional.of(payload), Optional.empty(), Optional.of(digest));
        }

        private static StoredPayload reference(String payloadReference, String digest) {
            return new StoredPayload(Optional.empty(), Optional.of(payloadReference), Optional.of(digest));
        }
    }

    private record ExecutionPayloadContext(
        boolean materializedMulti,
        long ttlEpochS,
        int remainingResultInlineBudget
    ) {
    }

    private static void putIfPresent(Map<String, AttributeValue> item, String key, String value) {
        if (value == null || value.isBlank()) {
            return;
        }
        item.put(key, avS(value));
    }

    private static Optional<ExecutionDispatchPin> readDispatchPin(Map<String, AttributeValue> item) {
        if (!item.containsKey(DISPATCH_ENTRY_ID) && !item.containsKey(DISPATCH_DEPLOYMENT_OPERATION_ID)) {
            return Optional.empty();
        }
        String entry = readString(item, DISPATCH_ENTRY_ID);
        String operation = readString(item, DISPATCH_DEPLOYMENT_OPERATION_ID);
        if (entry == null || operation == null) {
            throw new IllegalStateException("Retained execution dispatch pin is incomplete");
        }
        return Optional.of(new ExecutionDispatchPin(entry, operation));
    }

    private ExecutionRecord<Object, Object> toRecord(Map<String, AttributeValue> item) {
        String tenantId = readString(item, TENANT_ID);
        String executionId = readString(item, EXECUTION_ID);
        String executionKey = readString(item, EXECUTION_KEY);
        String pipelineId = readString(item, PIPELINE_ID);
        String contractVersion = readString(item, CONTRACT_VERSION);
        String releaseVersion = readString(item, RELEASE_VERSION);
        String resultShapeValue = readString(item, RESULT_SHAPE);
        ExecutionResultShape resultShape;
        if (resultShapeValue == null || resultShapeValue.isBlank()) {
            resultShape = ExecutionResultShape.SINGLE;
        } else {
            try {
                resultShape = ExecutionResultShape.valueOf(resultShapeValue);
            } catch (IllegalArgumentException | NullPointerException e) {
                LOG.warnf("Unknown or corrupted result_shape value '%s' for execution %s; defaulting to SINGLE",
                    resultShapeValue, readString(item, EXECUTION_ID));
                resultShape = ExecutionResultShape.SINGLE;
            }
        }
        ExecutionStatus status = ExecutionStatus.valueOf(readString(item, STATUS));
        long version = readLong(item, VERSION);
        int currentStepIndex = (int) readLong(item, CURRENT_STEP_INDEX);
        int attempt = (int) readLong(item, ATTEMPT);
        String leaseOwner = readString(item, LEASE_OWNER);
        long leaseExpires = readLong(item, LEASE_EXPIRES_EPOCH_MS);
        long nextDue = readLong(item, NEXT_DUE_EPOCH_MS);
        String transitionKey = readString(item, LAST_TRANSITION_KEY);
        Object inputPayload = null;
        String awaitUnitId = readString(item, AWAIT_UNIT_ID);
        Object resultPayload = null;
        String errorCode = readString(item, ERROR_CODE);
        String errorMessage = readString(item, ERROR_MESSAGE);
        long createdAt = readLong(item, CREATED_AT_EPOCH_MS);
        long updatedAt = readLong(item, UPDATED_AT_EPOCH_MS);
        long ttlEpochS = readLong(item, TTL_EPOCH_S);
        long firstCircuitDeferredAt = readLong(item, FIRST_CIRCUIT_DEFERRED_AT_EPOCH_MS);
        int circuitDeferralCount = (int) readLong(item, CIRCUIT_DEFERRAL_COUNT);
        String circuitIdentity = readString(item, CIRCUIT_IDENTITY);
        ExecutionRedriveIntent redriveIntent = readRedriveIntent(item);
        int failedStepIndex = item.containsKey(FAILED_STEP_INDEX)
            ? (int) readLong(item, FAILED_STEP_INDEX)
            : -1;
        Optional<String> failedCommandId = Optional.ofNullable(readString(item, FAILED_COMMAND_ID))
            .filter(value -> !value.isBlank());
        Optional<String> redriveTargetCommandId = Optional.ofNullable(readString(item, REDRIVE_TARGET_COMMAND_ID))
            .filter(value -> !value.isBlank());
        Optional<String> redriveReason = Optional.ofNullable(readString(item, REDRIVE_REASON))
            .filter(value -> !value.isBlank());
        Optional<String> awaitOccurrenceCause = Optional.ofNullable(readString(item, AWAIT_OCCURRENCE_CAUSE))
            .filter(value -> !value.isBlank());
        Optional<PagedExecutionState> pagingState = Optional.ofNullable(readString(item, PAGE_SOURCE_IDENTITY))
            .filter(value -> !value.isBlank())
            .map(identity -> new PagedExecutionState(
                (int) readLong(item, PAGE_INDEX),
                identity,
                Optional.ofNullable(readString(item, PAGE_START_CHECKPOINT)).filter(value -> !value.isBlank()),
                (int) readLong(item, PAGE_MAX_RECORDS),
                item.containsKey(PAGE_COMPLETION_CONSUMED_RECORDS)
                    ? Optional.of(new PagedTransitionCompletion(
                        (int) readLong(item, PAGE_COMPLETION_CONSUMED_RECORDS),
                        Optional.ofNullable(readString(item, PAGE_COMPLETION_NEXT_CHECKPOINT))
                            .filter(value -> !value.isBlank()),
                        readBoolean(item, PAGE_COMPLETION_EXHAUSTED)))
                    : Optional.empty()));
        ExecutionRecord<Object, Object> stored = new ExecutionRecord<>(
            tenantId,
            executionId,
            executionKey,
            pipelineId == null || pipelineId.isBlank()
                ? PipelineContractDescriptor.DEFAULT_PIPELINE_ID
                : pipelineId,
            contractVersion == null || contractVersion.isBlank()
                ? PipelineContractDescriptor.DEFAULT_CONTRACT_VERSION
                : contractVersion,
            releaseVersion == null || releaseVersion.isBlank()
                ? PipelineContractDescriptor.DEFAULT_CONTRACT_VERSION
                : releaseVersion,
            resultShape,
            status,
            version,
            currentStepIndex,
            attempt,
            leaseOwner,
            leaseExpires,
            nextDue,
            transitionKey,
            inputPayload,
            awaitUnitId,
            resultPayload,
            errorCode,
            errorMessage,
            createdAt,
            updatedAt,
            ttlEpochS,
            firstCircuitDeferredAt,
            circuitDeferralCount,
            circuitIdentity == null ? "" : circuitIdentity,
            redriveIntent,
            failedStepIndex,
            failedCommandId,
            redriveTargetCommandId,
            redriveReason,
            pagingState,
            awaitOccurrenceCause, readDispatchPin(item),
            (int) Math.max(0L, readLong(item, EXECUTED_TRANSITIONS)));
        return withPayloads(stored, readInputPayload(stored, item), readResultPayload(stored, item));
    }

    private ExecutionRecord<Object, Object> withPayloads(ExecutionRecord<Object, Object> stored, Object inputPayload, Object resultPayload) {
        return new ExecutionRecord<>(stored.tenantId(), stored.executionId(), stored.executionKey(), stored.pipelineId(),
            stored.contractVersion(), stored.releaseVersion(), stored.resultShape(), stored.status(), stored.version(),
            stored.currentStepIndex(), stored.attempt(), stored.leaseOwner(), stored.leaseExpiresEpochMs(), stored.nextDueEpochMs(),
            stored.lastTransitionKey(), inputPayload, stored.awaitUnitId(), resultPayload, stored.errorCode(), stored.errorMessage(),
            stored.createdAtEpochMs(), stored.updatedAtEpochMs(), stored.ttlEpochS(), stored.firstCircuitDeferredAtEpochMs(),
            stored.circuitDeferralCount(), stored.circuitIdentity(), stored.redriveIntent(), stored.failedStepIndex(),
            stored.failedCommandId(), stored.redriveTargetCommandId(), stored.redriveReason(), stored.pagingState(),
            stored.awaitOccurrenceCause(), stored.dispatchPin(), stored.executedTransitions());
    }

    private ExecutionRecord<Object, Object> withCurrentStepIndex(ExecutionRecord<Object, Object> stored, int currentStepIndex) {
        return new ExecutionRecord<>(stored.tenantId(), stored.executionId(), stored.executionKey(), stored.pipelineId(),
            stored.contractVersion(), stored.releaseVersion(), stored.resultShape(), stored.status(), stored.version(),
            currentStepIndex, stored.attempt(), stored.leaseOwner(), stored.leaseExpiresEpochMs(), stored.nextDueEpochMs(),
            stored.lastTransitionKey(), stored.inputPayload(), stored.awaitUnitId(), stored.resultPayload(), stored.errorCode(),
            stored.errorMessage(), stored.createdAtEpochMs(), stored.updatedAtEpochMs(), stored.ttlEpochS(),
            stored.firstCircuitDeferredAtEpochMs(), stored.circuitDeferralCount(), stored.circuitIdentity(),
            stored.redriveIntent(), stored.failedStepIndex(), stored.failedCommandId(),
            stored.redriveTargetCommandId(), stored.redriveReason(), stored.pagingState(), stored.awaitOccurrenceCause(),
            stored.dispatchPin(), stored.executedTransitions());
    }

    private ExecutionRedriveIntent readRedriveIntent(Map<String, AttributeValue> item) {
        String value = readString(item, REDRIVE_INTENT);
        if (value == null || value.isBlank()) {
            return ExecutionRedriveIntent.REPLAY;
        }
        try {
            return ExecutionRedriveIntent.valueOf(value);
        } catch (IllegalArgumentException ignored) {
            LOG.warnf("Unknown redrive_intent value '%s' for execution %s; defaulting to REPLAY",
                value, readString(item, EXECUTION_ID));
            return ExecutionRedriveIntent.REPLAY;
        }
    }

    private Object readInputPayload(ExecutionRecord<Object, Object> execution, Map<String, AttributeValue> item) {
        AttributeValue payloadValue = item.get(INPUT_PAYLOAD_JSON);
        String payload = payloadValue == null ? null : payloadValue.s();
        if (payload == null || payload.isBlank()) {
            String payloadReference = readString(item, INPUT_PAYLOAD_REFERENCE);
            if (payloadReference != null && !payloadReference.isBlank()) {
                payload = payloadStore().read(payloadReference);
                String digest = readString(item, INPUT_PAYLOAD_DIGEST);
                if (digest != null && !digest.isBlank()) {
                    verifyPayloadDigest(payload, digest, "input", execution.executionId());
                }
            }
        }
        if (payload == null || payload.isBlank()) {
            return null;
        }
        Object decodedPayload = readSerializedInputPayload(execution, item, payload);
        String shapeValue = readString(item, INPUT_SHAPE);
        if (shapeValue == null || shapeValue.isBlank()) {
            return decodedPayload;
        }
        try {
            ExecutionInputShape shape = ExecutionInputShape.valueOf(shapeValue);
            return readPipelineContext(item)
                .<Object>map(context -> new ExecutionInputSnapshot(shape, decodedPayload, context))
                .orElseGet(() -> new ExecutionInputSnapshot(shape, decodedPayload));
        } catch (IllegalArgumentException ignored) {
            return decodedPayload;
        }
    }

    private Optional<PipelineContext> readPipelineContext(Map<String, AttributeValue> item) {
        String versionTag = readString(item, INPUT_PIPELINE_VERSION);
        String replayMode = readString(item, INPUT_PIPELINE_REPLAY_MODE);
        String cachePolicy = readString(item, INPUT_PIPELINE_CACHE_POLICY);
        if (isBlank(versionTag) && isBlank(replayMode) && isBlank(cachePolicy)) {
            return Optional.empty();
        }
        return Optional.of(PipelineContext.fromHeaders(versionTag, replayMode, cachePolicy));
    }

    private static boolean isBlank(String value) {
        return value == null || value.isBlank();
    }

    private Object readSerializedInputPayload(ExecutionRecord<Object, Object> execution, Map<String, AttributeValue> item, String payload) {
        String payloadTypeId = readString(item, INPUT_PAYLOAD_TYPE_ID);
        String payloadEncoding = readString(item, INPUT_PAYLOAD_ENCODING);
        if (payloadTypeId == null || payloadTypeId.isBlank()
            || payloadEncoding == null || payloadEncoding.isBlank()) {
            return durablePayloadResolver == null || !durablePayloadResolver.supportsTypedPayloads(execution)
                ? fromJson(payload)
                : durablePayloadResolver.decodeLegacy(execution, legacyInputSlot(execution), payload);
        }
        if ("typed-durable".equals(payloadTypeId)) {
            if (durablePayloadResolver == null) {
                throw new IllegalStateException("Typed execution input requires the pinned-release durable payload resolver: executionId="
                    + execution.executionId());
            }
            return durablePayloadResolver.decode(execution, inputWriteSlot(execution), payload);
        }
        return transitionPayloadCodec.decode(new SerializedTransitionPayload(
            payloadTypeId,
            payloadEncoding,
            payload));
    }

    private static ExecutionDurablePayloadResolver.Slot legacyInputSlot(ExecutionRecord<?, ?> execution) {
        return execution.currentStepIndex() == 0
            ? ExecutionDurablePayloadResolver.Slot.INPUT
            : ExecutionDurablePayloadResolver.Slot.CONTINUATION_INPUT;
    }

    private static ExecutionDurablePayloadResolver.Slot inputWriteSlot(ExecutionRecord<?, ?> execution) {
        return execution.currentStepIndex() == 0
            ? ExecutionDurablePayloadResolver.Slot.INPUT
            : ExecutionDurablePayloadResolver.Slot.CONTINUATION_INPUT;
    }

    private Object readPayload(AttributeValue value) {
        if (value == null || value.s() == null || value.s().isBlank()) {
            return null;
        }
        return fromJson(value.s());
    }

    private Object readResultPayload(ExecutionRecord<Object, Object> execution, Map<String, AttributeValue> item) {
        String serialized = readString(item, RESULT_PAYLOAD_JSON);
        if (serialized == null || serialized.isBlank()) {
            String payloadReference = readString(item, RESULT_PAYLOAD_REFERENCE);
            if (payloadReference != null && !payloadReference.isBlank()) {
                serialized = payloadStore().read(payloadReference);
                String digest = readString(item, RESULT_PAYLOAD_DIGEST);
                if (digest != null && !digest.isBlank()) {
                    verifyPayloadDigest(serialized, digest, "result", execution.executionId());
                }
            }
        }
        if (serialized == null || serialized.isBlank()) {
            return null;
        }
        if (isTypedDurablePayload(serialized)) {
            if (durablePayloadResolver == null) {
                throw new IllegalStateException("Typed execution result requires the pinned-release durable payload resolver: executionId="
                    + execution.executionId());
            }
            return durablePayloadResolver.decodeResultItems(execution, serialized);
        }
        Object payload = fromJson(serialized);
        Optional<Object> serializedPayload = readSerializedResultPayload(payload);
        if (serializedPayload.isPresent()) {
            return serializedPayload.get();
        }
        if (!(payload instanceof List<?> items)) {
            return payload;
        }
        List<Object> hydrated = new ArrayList<>(items.size());
        for (Object resultItem : items) {
            hydrated.add(readSerializedResultPayload(resultItem).orElse(resultItem));
        }
        return Collections.unmodifiableList(hydrated);
    }

    private static boolean isTypedDurablePayload(String payload) {
        return TypedDurablePayload.fromSerializedBytes(payload.getBytes(java.nio.charset.StandardCharsets.UTF_8)).isPresent();
    }

    private static String payloadDigest(String payload) {
        try {
            return java.util.HexFormat.of().formatHex(java.security.MessageDigest.getInstance("SHA-256")
                .digest(payload.getBytes(java.nio.charset.StandardCharsets.UTF_8)));
        } catch (java.security.NoSuchAlgorithmException error) {
            throw new IllegalStateException("SHA-256 is unavailable for durable payload integrity", error);
        }
    }

    private static void verifyPayloadDigest(String payload, String expectedDigest, String slot, String executionId) {
        if (expectedDigest == null || expectedDigest.isBlank()) {
            throw new IllegalStateException("External durable payload has no digest: executionId=" + executionId + ", slot=" + slot);
        }
        if (!expectedDigest.equals(payloadDigest(payload))) {
            throw new IllegalStateException("External durable payload digest mismatch: executionId=" + executionId + ", slot=" + slot);
        }
    }

    private Optional<Object> readSerializedResultPayload(Object item) {
        if (!(item instanceof Map<?, ?> map)) {
            return Optional.empty();
        }
        Object payloadTypeId = map.get("payloadTypeId");
        Object payloadEncoding = map.get("payloadEncoding");
        Object payload = map.get("payload");
        if (!(payloadTypeId instanceof String typeId) || typeId.isBlank()
            || !(payloadEncoding instanceof String encoding) || encoding.isBlank()
            || !(payload instanceof String serialized)) {
            return Optional.empty();
        }
        // Keep remote-worker outputs serialized; future coordinator-only runtimes may not own app classes.
        return Optional.of(new SerializedTransitionPayload(typeId, encoding, serialized));
    }

    private String executionTable() {
        return orchestratorConfig.dynamo().executionTable();
    }

    private String executionKeyTable() {
        return orchestratorConfig.dynamo().executionKeyTable();
    }

    private String executionPayloadTable() {
        return orchestratorConfig.dynamo().executionPayloadTable();
    }

    private static Map<String, AttributeValue> executionPrimaryKey(String tenantId, String executionId) {
        return Map.of(
            TENANT_ID, avS(tenantId),
            EXECUTION_ID, avS(executionId));
    }

    private static boolean isExpired(ExecutionRecord<Object, Object> record, long nowEpochMs) {
        if (record.ttlEpochS() <= 0) {
            return false;
        }
        long nowEpochS = Instant.ofEpochMilli(nowEpochMs).getEpochSecond();
        return record.ttlEpochS() <= nowEpochS;
    }

    private static AttributeValue avS(String value) {
        return AttributeValue.builder().s(value).build();
    }

    private static AttributeValue avN(long value) {
        return AttributeValue.builder().n(Long.toString(value)).build();
    }

    private static AttributeValue avBool(boolean value) {
        return AttributeValue.builder().bool(value).build();
    }

    private static String readString(Map<String, AttributeValue> item, String key) {
        AttributeValue value = item.get(key);
        if (value == null) {
            return null;
        }
        return value.s();
    }

    private static long readLong(Map<String, AttributeValue> item, String key) {
        AttributeValue value = item.get(key);
        if (value == null || value.n() == null || value.n().isBlank()) {
            return 0L;
        }
        return Long.parseLong(value.n());
    }

    private static boolean readBoolean(Map<String, AttributeValue> item, String key) {
        AttributeValue value = item.get(key);
        return value != null && Boolean.TRUE.equals(value.bool());
    }

    private static String reissueOccurrenceCause(String tenantId, String executionId, long admittedVersion,
        String targetCommandId) {
        String material = tenantId + "\u0000" + executionId + "\u0000" + admittedVersion + "\u0000" + targetCommandId;
        return "reissue-v" + admittedVersion + "-" + UUID.nameUUIDFromBytes(
            material.getBytes(java.nio.charset.StandardCharsets.UTF_8));
    }

    private static String scopedExecutionKey(String tenantId, String executionKey) {
        String safeTenant = Objects.requireNonNull(tenantId, "tenantId must not be null");
        String safeKey = Objects.requireNonNull(executionKey, "executionKey must not be null");
        return safeTenant.length() + ":" + safeTenant + ":" + safeKey.length() + ":" + safeKey;
    }

    private static String truncate(String value) {
        if (value == null) {
            return null;
        }
        if (value.length() <= 512) {
            return value;
        }
        return value.substring(0, 512);
    }

    private String serializePayload(ExecutionRecord<?, ?> execution, ExecutionDurablePayloadResolver.Slot slot, Object value) {
        return serializePayload(execution, Optional.empty(), slot, value);
    }

    private String serializePayload(
        ExecutionRecord<?, ?> execution,
        Optional<String> inputCanonicalTypeId,
        ExecutionDurablePayloadResolver.Slot slot,
        Object value
    ) {
        if (!writesTypedDurablePayloads(execution)) {
            return toJson(value);
        }
        if (inputCanonicalTypeId.isPresent()) {
            return durablePayloadResolver.encode(execution, inputCanonicalTypeId.get(), value);
        }
        return durablePayloadResolver.encode(execution, slot, value);
    }

    private boolean writesTypedDurablePayloads(ExecutionRecord<?, ?> execution) {
        return durablePayloadResolver != null && durablePayloadResolver.supportsTypedPayloads(execution);
    }

    private String toJson(Object value) {
        if (value == null) {
            return null;
        }
        try {
            return PipelineJson.mapper().writeValueAsString(encodeValue(value));
        } catch (Exception e) {
            throw new IllegalStateException("Failed serializing execution payload to JSON.", e);
        }
    }

    private Object fromJson(String value) {
        if (value == null || value.isBlank()) {
            return null;
        }
        try {
            return decodeValue(PipelineJson.mapper().readValue(value, Object.class));
        } catch (IllegalStateException e) {
            throw e;
        } catch (Exception e) {
            throw new IllegalStateException("Failed deserializing execution payload JSON.", e);
        }
    }

    private Object encodeValue(Object value) {
        if (value instanceof Message message) {
            return Map.of(ENCODED_INTERNAL, protobufEnvelope(message));
        }
        if (value instanceof Iterable<?> iterable) {
            return StreamSupport.stream(iterable.spliterator(), false)
                .map(this::encodeValue)
                .toList();
        }
        if (value instanceof Map<?, ?> map) {
            Map<Object, Object> encoded = new HashMap<>(map.size());
            map.forEach((key, nestedValue) -> encoded.put(key, encodeValue(nestedValue)));
            return containsReservedEnvelopeKeys(encoded) ? Map.of(ENCODED_ESCAPED_MAP, encoded) : encoded;
        }
        return value;
    }

    private Object decodeValue(Object value) {
        if (value instanceof List<?> list) {
            return list.stream().map(this::decodeValue).toList();
        }
        if (!(value instanceof Map<?, ?> map)) {
            return value;
        }
        if (isWrappedEnvelope(map)) {
            return decodeProtobufEnvelope(requireEnvelopeMap(map.get(ENCODED_INTERNAL)));
        }
        if (isEscapedUserMap(map)) {
            return decodeValue(requireEnvelopeMap(map.get(ENCODED_ESCAPED_MAP)));
        }
        Map<Object, Object> decoded = new HashMap<>(map.size());
        map.forEach((key, nestedValue) -> decoded.put(key, decodeValue(nestedValue)));
        return decoded;
    }

    private Object decodeProtobufEnvelope(Map<?, ?> map) {
        String messageType = Objects.toString(map.get(ENCODED_MESSAGE_NAME), "");
        String messageJavaClass = Objects.toString(map.get(ENCODED_MESSAGE_JAVA_CLASS), "");
        String payload = Objects.toString(map.get(ENCODED_PAYLOAD), "");
        if (messageType.isBlank() || payload.isBlank()) {
            throw new IllegalStateException("Stored protobuf payload metadata is incomplete.");
        }
        ProtobufMessageParser parser = findProtobufParser(messageType)
            .orElseGet(() -> reflectiveParser(messageType, messageJavaClass));
        try {
            return parser.parseFrom(Base64.getDecoder().decode(payload));
        } catch (IllegalArgumentException e) {
            throw new IllegalStateException(
                "Stored protobuf payload metadata is corrupted for messageType=" + messageType
                    + ": failed to decode " + ENCODED_PAYLOAD + ".",
                e);
        } catch (RuntimeException e) {
            throw new IllegalStateException(
                "Stored protobuf payload metadata is corrupted for messageType=" + messageType
                    + ": protobuf payload bytes are invalid.",
                e);
        }
    }

    private Optional<ProtobufMessageParser> findProtobufParser(String messageType) {
        if (protobufMessageParsers == null) {
            return Optional.empty();
        }
        return Optional.ofNullable(protobufParserLookup().get(normalizeMessageType(messageType)));
    }

    private ProtobufMessageParser reflectiveParser(String messageType, String messageJavaClass) {
        Class<? extends Message> messageClass = loadProtobufMessageClass(messageType, messageJavaClass)
            .orElseThrow(() -> new IllegalStateException("No protobuf parser registered for " + messageType));
        final Method parseFromMethod;
        try {
            parseFromMethod = messageClass.getMethod("parseFrom", byte[].class);
        } catch (ReflectiveOperationException e) {
            throw new IllegalStateException(
                "Failed to initialise protobuf parser reflectively for messageType=" + messageType + ".",
                e);
        }
        return new ProtobufMessageParser() {
            @Override
            public String type() {
                return messageType;
            }

            @Override
            public Message parseFrom(byte[] bytes) {
                try {
                    Object parsed = parseFromMethod.invoke(null, bytes);
                    if (parsed instanceof Message message) {
                        return message;
                    }
                    throw new IllegalStateException(
                        "Static parseFrom(byte[]) on " + messageClass.getName() + " did not return a protobuf Message.");
                } catch (ReflectiveOperationException e) {
                    throw new IllegalStateException(
                        "Failed to parse protobuf payload reflectively for messageType=" + messageType + ".",
                        e);
                }
            }
        };
    }

    private Optional<Class<? extends Message>> loadProtobufMessageClass(String messageType) {
        return loadProtobufMessageClass(messageType, null);
    }

    private Optional<Class<? extends Message>> loadProtobufMessageClass(String messageType, String messageJavaClass) {
        ClassLoader classLoader = Thread.currentThread().getContextClassLoader();
        if (classLoader == null) {
            classLoader = DynamoExecutionStateStore.class.getClassLoader();
        }
        if (messageJavaClass != null && !messageJavaClass.isBlank()) {
            Optional<Class<? extends Message>> exactJavaClass = loadProtobufMessageClassCandidate(classLoader, messageJavaClass);
            if (exactJavaClass.isPresent()) {
                return exactJavaClass;
            }
        }
        for (String candidate : protobufMessageTypeCandidates(messageType)) {
            Optional<Class<? extends Message>> resolved = loadProtobufMessageClassCandidate(classLoader, candidate);
            if (resolved.isPresent()) {
                return resolved;
            }
        }
        return Optional.empty();
    }

    private Optional<Class<? extends Message>> loadProtobufMessageClassCandidate(ClassLoader classLoader, String candidate) {
        try {
            Class<?> loaded = classLoader.loadClass(candidate);
            if (Message.class.isAssignableFrom(loaded)) {
                @SuppressWarnings("unchecked")
                Class<? extends Message> messageClass = (Class<? extends Message>) loaded;
                return Optional.of(messageClass);
            }
        } catch (ClassNotFoundException ignored) {
            // Keep trying progressively more specific candidates.
        }
        return Optional.empty();
    }

    private static List<String> protobufMessageTypeCandidates(String messageType) {
        List<String> candidates = new ArrayList<>();
        if (messageType == null || messageType.isBlank()) {
            return candidates;
        }
        String candidate = normalizeMessageType(messageType);
        addProtobufMessageTypeCandidates(candidates, candidate);
        if (candidate.startsWith("google.protobuf.")) {
            addProtobufMessageTypeCandidates(candidates, "com." + candidate);
        }
        return candidates;
    }

    private static void addProtobufMessageTypeCandidates(List<String> candidates, String candidate) {
        candidates.add(candidate);
        int index = candidate.lastIndexOf('.');
        while (index > 0) {
            candidate = candidate.substring(0, index) + '$' + candidate.substring(index + 1);
            candidates.add(candidate);
            index = candidate.lastIndexOf('.');
        }
    }

    private Map<String, ProtobufMessageParser> protobufParserLookup() {
        Map<String, ProtobufMessageParser> active = protobufParserLookup;
        if (active != null) {
            return active;
        }
        if (protobufMessageParsers == null) {
            throw new IllegalStateException("No protobuf parsers available.");
        }
        synchronized (this) {
            if (protobufParserLookup == null) {
                Map<String, ProtobufMessageParser> resolved = new HashMap<>();
                protobufMessageParsers.stream().forEach(parser ->
                    resolved.put(normalizeMessageType(parser.type()), parser));
                protobufParserLookup = Map.copyOf(resolved);
            }
            return protobufParserLookup;
        }
    }

    private static String messageTypeName(Message message) {
        return message.getDescriptorForType().getFullName();
    }

    private static Map<String, Object> protobufEnvelope(Message message) {
        return Map.of(
            ENCODED_TYPE, ENCODED_MESSAGE_CLASS,
            ENCODED_MESSAGE_NAME, messageTypeName(message),
            ENCODED_MESSAGE_JAVA_CLASS, message.getClass().getName(),
            ENCODED_PAYLOAD, Base64.getEncoder().encodeToString(message.toByteArray()));
    }

    // Reserved _tpf_* keys are internal persistence metadata and must be escaped in user payload maps.
    private static boolean containsReservedEnvelopeKeys(Map<?, ?> map) {
        return map.containsKey(ENCODED_INTERNAL)
            || map.containsKey(ENCODED_ESCAPED_MAP)
            || map.containsKey(ENCODED_TYPE)
            || map.containsKey(ENCODED_MESSAGE_NAME)
            || map.containsKey(ENCODED_MESSAGE_JAVA_CLASS)
            || map.containsKey(ENCODED_PAYLOAD);
    }

    private static boolean isWrappedEnvelope(Map<?, ?> map) {
        return map.size() == 1 && map.containsKey(ENCODED_INTERNAL) && map.get(ENCODED_INTERNAL) instanceof Map<?, ?> nested
            && isProtobufEnvelope(nested);
    }

    private static boolean isEscapedUserMap(Map<?, ?> map) {
        return map.size() == 1 && map.containsKey(ENCODED_ESCAPED_MAP) && map.get(ENCODED_ESCAPED_MAP) instanceof Map<?, ?>;
    }

    private static boolean isProtobufEnvelope(Map<?, ?> map) {
        return (map.size() == 3 || map.size() == 4)
            && ENCODED_MESSAGE_CLASS.equals(map.get(ENCODED_TYPE))
            && map.containsKey(ENCODED_MESSAGE_NAME)
            && (!map.containsKey(ENCODED_MESSAGE_JAVA_CLASS)
                || map.get(ENCODED_MESSAGE_JAVA_CLASS) instanceof String)
            && map.containsKey(ENCODED_PAYLOAD);
    }

    private static Map<?, ?> requireEnvelopeMap(Object value) {
        if (value instanceof Map<?, ?> map) {
            return map;
        }
        throw new IllegalStateException("Stored payload metadata wrapper is malformed.");
    }

    private static String normalizeMessageType(String messageType) {
        return messageType == null ? "" : messageType.replace('$', '.');
    }

    private DynamoDbClient dynamoClient() {
        DynamoDbClient active = client;
        if (active != null) {
            return active;
        }
        synchronized (this) {
            if (client == null) {
                var builder = DynamoDbClient.builder();
                builder.httpClientBuilder(UrlConnectionHttpClient.builder());
                orchestratorConfig.dynamo().region()
                    .filter(region -> !region.isBlank())
                    .ifPresent(region -> builder.region(Region.of(region)));
                orchestratorConfig.dynamo().endpointOverride()
                    .filter(endpoint -> !endpoint.isBlank())
                    .ifPresent(endpoint -> builder.endpointOverride(URI.create(endpoint)));
                client = builder.build();
            }
            return client;
        }
    }

    @Override
    public Uni<Boolean> tryReserveWaitingExternalTransition(
        String tenantId,
        String executionId,
        int maxTransitions,
        long nowEpochMs
    ) {
        if (maxTransitions <= 0) {
            return Uni.createFrom().item(Boolean.FALSE);
        }
        return blocking(() -> tryReserveWaitingExternalTransitionBlocking(
            tenantId, executionId, maxTransitions, nowEpochMs));
    }

    private boolean tryReserveWaitingExternalTransitionBlocking(
        String tenantId,
        String executionId,
        int maxTransitions,
        long nowEpochMs
    ) {
        UpdateItemRequest request = UpdateItemRequest.builder()
            .tableName(executionTable())
            .key(executionPrimaryKey(tenantId, executionId))
            .conditionExpression(
                "#status = :waitingExternal " +
                    "AND (attribute_not_exists(#ttl) OR #ttl > :nowSec) " +
                    "AND (attribute_not_exists(#executedTransitions) OR #executedTransitions < :maxTransitions)")
            .updateExpression(
                "SET #executedTransitions = if_not_exists(#executedTransitions, :zero) + :one, #updated = :now")
            .expressionAttributeNames(Map.of(
                "#status", STATUS,
                "#ttl", TTL_EPOCH_S,
                "#executedTransitions", EXECUTED_TRANSITIONS,
                "#updated", UPDATED_AT_EPOCH_MS))
            .expressionAttributeValues(Map.of(
                ":waitingExternal", avS(ExecutionStatus.WAITING_EXTERNAL.name()),
                ":nowSec", avN(Instant.ofEpochMilli(nowEpochMs).getEpochSecond()),
                ":maxTransitions", avN(maxTransitions),
                ":zero", avN(0),
                ":one", avN(1),
                ":now", avN(nowEpochMs)))
            .build();
        try {
            dynamoClient().updateItem(request);
            return true;
        } catch (ConditionalCheckFailedException ignored) {
            return false;
        }
    }

    @Override
    public Uni<Integer> nextStepRetryAttempt(String tenantId, String executionId) {
        return blocking(() -> {
            Map<String, AttributeValue> item = readExecutionItem(tenantId, executionId);
            if (item == null || item.isEmpty() || !item.containsKey(STEP_RETRIES)) {
                return 1;
            }
            return (int) Math.min(Integer.MAX_VALUE, readLong(item, STEP_RETRIES) + 1L);
        });
    }

    private static <T> Uni<T> blocking(Supplier<T> supplier) {
        return Uni.createFrom().item(supplier).runSubscriptionOn(Infrastructure.getDefaultExecutor());
    }
}
