package org.pipelineframework.command;

import java.nio.charset.StandardCharsets;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.function.Function;
import java.util.function.Supplier;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;
import org.pipelineframework.connector.CommandRecoveryBinding;
import org.pipelineframework.execution.PipelineExecutionContext;
import org.pipelineframework.orchestrator.DurableStoreMetadata;
import org.pipelineframework.orchestrator.RegisteredRestWorkerTargets;

import io.quarkus.arc.properties.IfBuildProperty;
import io.smallrye.mutiny.Uni;
import io.smallrye.mutiny.infrastructure.Infrastructure;
import software.amazon.awssdk.services.dynamodb.DynamoDbClient;
import software.amazon.awssdk.services.dynamodb.model.AttributeValue;
import software.amazon.awssdk.services.dynamodb.model.ConditionalCheckFailedException;
import software.amazon.awssdk.services.dynamodb.model.DynamoDbException;
import software.amazon.awssdk.services.dynamodb.model.PutItemRequest;
import software.amazon.awssdk.services.dynamodb.model.QueryRequest;

/**
 * DynamoDB-backed Command effect authority using immutable, append-only state revisions.
 *
 * <p>The table must use the string partition key {@value #COMMAND_KEY} and numeric sort key
 * {@value #REVISION}. Each transition reads the current revision consistently and conditionally
 * creates the next revision. Concurrent writers therefore compete for the same immutable key;
 * no mutable current-state pointer or {@code UpdateItem} operation is used.</p>
 */
@ApplicationScoped
@IfBuildProperty(name = "pipeline.command.effect-store.provider", stringValue = "dynamo")
public class DynamoCommandEffectStore implements CommandEffectStore, DurableStoreMetadata {
    public static final String COMMAND_KEY = "command_key";
    public static final String REVISION = "revision";
    public static final String RECORD_JSON = "record_json";
    public static final String SCHEMA_VERSION = "schema_version";
    public static final int MAX_RECORD_BYTES = 300 * 1024;

    private static final Base64.Encoder KEY_ENCODER = Base64.getUrlEncoder().withoutPadding();

    private final DynamoDbClient client;
    private final String tableName;
    private final CommandEffectRecordCodec codec;

    @Inject
    public DynamoCommandEffectStore(DynamoDbClient client, CommandEffectStoreConfig config) {
        this(client, Objects.requireNonNull(config, "command effect store config must not be null").dynamo().table());
    }

    /** Creates an app-free DynamoDB store preserving exact PersistedSnapshotV3 JSON without loading customer classes. */
    public static DynamoCommandEffectStore opaque(DynamoDbClient client, String tableName) {
        return new DynamoCommandEffectStore(client, tableName, CommandEffectRecordCodec.opaque());
    }

    /** Creates a store for an explicitly managed client and table. The client remains caller-owned. */
    public DynamoCommandEffectStore(DynamoDbClient client, String tableName) {
        this(client, tableName, new CommandEffectRecordCodec());
    }

    DynamoCommandEffectStore(DynamoDbClient client, String tableName, CommandEffectRecordCodec codec) {
        this.client = Objects.requireNonNull(client, "DynamoDB client must not be null");
        if (tableName == null || tableName.isBlank()) {
            throw new IllegalArgumentException("Command effect DynamoDB table must not be blank");
        }
        this.tableName = tableName;
        this.codec = Objects.requireNonNull(codec, "command effect codec must not be null");
    }

    @Override
    public Uni<Optional<CommandEffectRecord>> find(String tenantId, String commandId) {
        return blocking("find Command effect", () -> latest(tenantId, commandId).map(StoredRevision::record));
    }

    @Override
    public Uni<CommandEffectRecord> createPending(CommandRequest<?> request, long nowEpochMs) {
        return createPendingBound(request, Optional.empty(), nowEpochMs);
    }

    @Override
    public boolean supportsRecovery() {
        return true;
    }

    @Override
    public String providerName() {
        return "dynamo";
    }

    /** Returns the table bound to this store instance. */
    @Override
    public String tableName() {
        return tableName;
    }

    @Override
    public Uni<CommandEffectRecord> createPending(CommandRequest<?> request, CommandRecoveryBinding binding, long nowEpochMs) {
        return createPendingBound(request, Optional.of(Objects.requireNonNull(binding)), nowEpochMs);
    }

    private Uni<CommandEffectRecord> createPendingBound(
        CommandRequest<?> request, Optional<CommandRecoveryBinding> binding, long nowEpochMs
    ) {
        Objects.requireNonNull(request, "command request must not be null");
        return blocking("create pending Command effect", () -> {
            CommandEffectRecord unbound = pending(request, nowEpochMs);
            CommandEffectRecord pending = binding.map(unbound::bindRecovery).orElse(unbound);
            StoredRevision initial = new StoredRevision(
                0L,
                pending,
                request.descriptor().inputType(),
                request.descriptor().outputType());
            append(initial, "Command effect already exists for commandId " + request.commandId());
            return pending;
        });
    }

    @Override
    public Uni<CommandEffectRecord> createAttempt(
        CommandRequest<?> request, CommandAttemptAdmission admission, CommandRecoveryBinding binding, long nowEpochMs
    ) {
        Objects.requireNonNull(binding, "recovery binding must not be null");
        return transition(request.executionContext().tenantId(), request.commandId(), current -> {
            if (!current.inputDeclaredType().equals(request.descriptor().inputType())
                || !current.outputDeclaredType().equals(request.descriptor().outputType())) {
                throw new IllegalArgumentException("Attempt request types do not match the recorded Command effect");
            }
            return current.record().appendAttempt(request, admission, nowEpochMs).bindRecovery(binding);
        });
    }

    @Override
    public Uni<CommandEffectRecord> claimPendingDispatch(CommandRecoveryBinding expected, long nowEpochMs) {
        return transition(expected.tenantId(), expected.commandId(), current -> current.record().claimPendingDispatch(expected, nowEpochMs));
    }

    @Override
    public Uni<CommandEffectRecord> reconcileSucceeded(
        CommandRecoveryBinding expected, CommandEffectStatus expectedStatus, Object output,
        CommandOutcomeSnapshot outcome, CommandReconciliationReceipt receipt, long nowEpochMs
    ) {
        return transition(expected.tenantId(), expected.commandId(), current ->
            current.record().reconcileSucceeded(expected, expectedStatus, output, outcome, receipt, nowEpochMs));
    }

    @Override
    public boolean supportsRetryAttempts() {
        return true;
    }

    @Override
    public Uni<CommandEffectRecord> createRetryAttempt(CommandRequest<?> request, long nowEpochMs) {
        return createAttempt(request, CommandAttemptAdmission.retry(), nowEpochMs);
    }

    @Override
    public boolean supportsAttempt(CommandAttemptPurpose purpose) {
        return purpose == CommandAttemptPurpose.RETRY || purpose == CommandAttemptPurpose.REISSUE;
    }

    @Override
    public Uni<CommandEffectRecord> createAttempt(
        CommandRequest<?> request,
        CommandAttemptAdmission admission,
        long nowEpochMs
    ) {
        Objects.requireNonNull(request, "command request must not be null");
        Objects.requireNonNull(admission, "attempt admission must not be null");
        return transition(
            request.executionContext().tenantId(),
            request.commandId(),
            current -> {
                if (!current.inputDeclaredType().equals(request.descriptor().inputType())
                    || !current.outputDeclaredType().equals(request.descriptor().outputType())) {
                    throw new IllegalArgumentException(
                        "Attempt request types do not match the recorded Command effect " + request.commandId());
                }
                return current.record().appendAttempt(request, admission, nowEpochMs);
            });
    }

    @Override
    public Uni<CommandEffectRecord> markDispatching(
        String tenantId,
        String commandId,
        long nowEpochMs
    ) {
        return transition(tenantId, commandId, current -> current.record().dispatching(
            current.record().currentAttempt().attemptId(), nowEpochMs));
    }

    @Override
    public Uni<CommandEffectRecord> markDispatching(
        String tenantId,
        String commandId,
        String attemptId,
        long nowEpochMs
    ) {
        return transition(tenantId, commandId, current -> current.record().dispatching(attemptId, nowEpochMs));
    }

    @Override
    public Uni<CommandEffectRecord> markSucceeded(
        String tenantId,
        String commandId,
        Object output,
        long nowEpochMs
    ) {
        return transition(tenantId, commandId, current -> {
            CommandEffectRecord source = legacyCompletionSource(current.record(), nowEpochMs);
            return source.succeeded(source.currentAttempt().attemptId(), output, nowEpochMs);
        });
    }

    @Override
    public Uni<CommandEffectRecord> markSucceeded(
        String tenantId,
        String commandId,
        String attemptId,
        Object output,
        long nowEpochMs
    ) {
        return transition(tenantId, commandId,
            current -> current.record().succeeded(attemptId, output, nowEpochMs));
    }

    @Override
    public boolean supportsNativeOutcomeSnapshots() {
        return true;
    }

    @Override
    public Uni<CommandEffectRecord> markSucceeded(
        String tenantId,
        String commandId,
        Object output,
        CommandOutcomeSnapshot outcome,
        long nowEpochMs
    ) {
        return transition(tenantId, commandId, current -> {
            CommandEffectRecord source = legacyCompletionSource(current.record(), nowEpochMs);
            return source.succeeded(source.currentAttempt().attemptId(), output, outcome, nowEpochMs);
        });
    }

    @Override
    public Uni<CommandEffectRecord> markSucceeded(
        String tenantId,
        String commandId,
        String attemptId,
        Object output,
        CommandOutcomeSnapshot outcome,
        long nowEpochMs
    ) {
        return transition(tenantId, commandId,
            current -> current.record().succeeded(attemptId, output, outcome, nowEpochMs));
    }

    @Override
    public Uni<CommandEffectRecord> markFailed(
        String tenantId,
        String commandId,
        Throwable failure,
        long nowEpochMs
    ) {
        return transition(tenantId, commandId, current -> {
            CommandEffectRecord source = legacyCompletionSource(current.record(), nowEpochMs);
            return source.failed(source.currentAttempt().attemptId(), failure, nowEpochMs);
        });
    }

    @Override
    public Uni<CommandEffectRecord> markFailed(
        String tenantId,
        String commandId,
        String attemptId,
        Throwable failure,
        long nowEpochMs
    ) {
        return transition(tenantId, commandId,
            current -> current.record().failed(attemptId, failure, nowEpochMs));
    }

    @Override
    public Uni<CommandEffectRecord> markDlq(
        String tenantId,
        String commandId,
        Throwable failure,
        long nowEpochMs
    ) {
        return transition(tenantId, commandId, current -> {
            CommandEffectRecord source = legacyCompletionSource(current.record(), nowEpochMs);
            return source.dlq(source.currentAttempt().attemptId(), failure, nowEpochMs);
        });
    }

    @Override
    public Uni<CommandEffectRecord> markDlq(
        String tenantId,
        String commandId,
        String attemptId,
        Throwable failure,
        long nowEpochMs
    ) {
        return transition(tenantId, commandId,
            current -> current.record().dlq(attemptId, failure, nowEpochMs));
    }

    @Override
    public Uni<CommandEffectRecord> markOutcome(
        String tenantId,
        String commandId,
        CommandEffectStatus status,
        Throwable failure,
        CommandOutcomeSnapshot outcome,
        long nowEpochMs
    ) {
        return transition(tenantId, commandId, current -> {
            CommandEffectRecord source = legacyCompletionSource(current.record(), nowEpochMs);
            return source.failedWithStatus(
                source.currentAttempt().attemptId(), status, failure, outcome, nowEpochMs);
        });
    }

    @Override
    public Uni<CommandEffectRecord> markOutcome(
        String tenantId,
        String commandId,
        String attemptId,
        CommandEffectStatus status,
        Throwable failure,
        CommandOutcomeSnapshot outcome,
        long nowEpochMs
    ) {
        return transition(tenantId, commandId,
            current -> current.record().failedWithStatus(attemptId, status, failure, outcome, nowEpochMs));
    }

    Uni<Optional<String>> findEncoded(
        RegisteredRestWorkerTargets.AuthenticatedCommandWorker worker,
        String commandId
    ) {
        Objects.requireNonNull(worker, "authenticated worker must not be null");
        Optional<String> pipelineScope = Optional.of(worker.pipelineId());
        return blockingEncoded("find Command effect", () -> latest(pipelineScope, worker.tenantId(), commandId)
            .map(found -> codec.encode(found.record(), found.inputDeclaredType(), found.outputDeclaredType())));
    }

    Uni<String> createPendingEncoded(
        RegisteredRestWorkerTargets.AuthenticatedCommandWorker worker,
        CommandEffectCreatePendingRequest request
    ) {
        Objects.requireNonNull(worker, "authenticated worker must not be null");
        Objects.requireNonNull(request, "createPending request must not be null");
        Optional<String> pipelineScope = Optional.of(worker.pipelineId());
        return blockingEncoded("create pending Command effect", () -> {
            Object decodedInput = request.input().map(codec::decodeWireValue).orElse(null);
            CommandEffectRecord unbound = new CommandEffectRecord(
                worker.tenantId(),
                request.executionId(),
                request.stepId(),
                request.command(),
                request.commandId(),
                CommandEffectStatus.PENDING,
                decodedInput,
                null,
                null,
                null,
                Optional.empty(),
                List.of(new CommandEffectAttemptRecord(
                    request.attemptId(),
                    request.occurrenceId(),
                    1,
                    request.executionId(),
                    CommandAttemptPurpose.INITIAL,
                    CommandEffectStatus.PENDING,
                    Optional.empty(),
                    null,
                    null,
                    Optional.empty(),
                    Optional.empty(),
                    request.nowEpochMs(),
                    request.nowEpochMs())),
                request.nowEpochMs(),
                request.nowEpochMs());
            CommandEffectRecord pending;
            try {
                pending = request.recoveryBinding().map(unbound::bindRecovery).orElse(unbound);
            } catch (IllegalArgumentException | IllegalStateException failure) {
                throw new CommandEffectConflictException(
                    "Invalid Command effect reservation for commandId " + request.commandId(), failure);
            }
            StoredRevision initial = new StoredRevision(
                0L, pending, request.inputDeclaredType(), request.outputDeclaredType());
            return append(pipelineScope, initial, "Command effect already exists for commandId " + request.commandId());
        });
    }

    Uni<String> createAttemptEncoded(
        RegisteredRestWorkerTargets.AuthenticatedCommandWorker worker,
        CommandEffectCreateAttemptRequest request
    ) {
        Objects.requireNonNull(worker, "authenticated worker must not be null");
        Objects.requireNonNull(request, "createAttempt request must not be null");
        Optional<String> pipelineScope = Optional.of(worker.pipelineId());
        return transitionEncoded(pipelineScope, worker.tenantId(), request.commandId(), current -> {
            if (!current.inputDeclaredType().equals(request.inputDeclaredType())
                || !current.outputDeclaredType().equals(request.outputDeclaredType())) {
                throw new IllegalArgumentException(
                    "Attempt request types do not match the recorded Command effect " + request.commandId());
            }
            CommandDescriptor descriptor = new CommandDescriptor(
                request.stepId(),
                request.command(),
                request.inputDeclaredType(),
                request.outputDeclaredType(),
                "coordinator-brokered",
                CommandDuplicatePolicy.RETURN_RECORDED,
                Map.of());
            PipelineExecutionContext executionContext = new PipelineExecutionContext(worker.tenantId(), request.executionId(), 0);
            CommandRequest<Object> synthetic = new CommandRequest<>(
                descriptor,
                request.commandId(),
                request.occurrenceId(),
                request.attemptId(),
                current.record().input(),
                executionContext,
                Map.of());
            CommandEffectRecord appended = current.record().appendAttempt(synthetic, request.admission(), request.nowEpochMs());
            return request.recoveryBinding().map(appended::bindRecovery).orElse(appended);
        });
    }

    Uni<String> claimPendingDispatchEncoded(
        RegisteredRestWorkerTargets.AuthenticatedCommandWorker worker,
        CommandEffectClaimDispatchRequest request
    ) {
        Objects.requireNonNull(worker, "authenticated worker must not be null");
        Objects.requireNonNull(request, "claimPendingDispatch request must not be null");
        Optional<String> pipelineScope = Optional.of(worker.pipelineId());
        return transitionEncoded(pipelineScope, worker.tenantId(), request.expected().commandId(),
            current -> current.record().claimPendingDispatch(request.expected(), request.nowEpochMs()));
    }

    Uni<String> reconcileSucceededEncoded(
        RegisteredRestWorkerTargets.AuthenticatedCommandWorker worker,
        CommandEffectReconcileSucceededRequest request
    ) {
        Objects.requireNonNull(worker, "authenticated worker must not be null");
        Objects.requireNonNull(request, "reconcileSucceeded request must not be null");
        Optional<String> pipelineScope = Optional.of(worker.pipelineId());
        return blockingEncoded("reconcile Command effect", () -> {
            Object decodedOutput = codec.decodeWireValue(request.output());
            return applyTransition(pipelineScope, worker.tenantId(), request.expected().commandId(), current ->
                current.record().reconcileSucceeded(
                    request.expected(),
                    request.expectedStatus(),
                    decodedOutput,
                    request.outcome(),
                    request.receipt(),
                    request.nowEpochMs())).encoded();
        });
    }

    Uni<String> markDispatchingEncoded(
        RegisteredRestWorkerTargets.AuthenticatedCommandWorker worker,
        CommandEffectMarkDispatchingRequest request
    ) {
        Objects.requireNonNull(worker, "authenticated worker must not be null");
        Objects.requireNonNull(request, "markDispatching request must not be null");
        Optional<String> pipelineScope = Optional.of(worker.pipelineId());
        return transitionEncoded(pipelineScope, worker.tenantId(), request.commandId(), current -> {
            verifyBoundAttemptScope(worker, current.record(), request.attemptId());
            String effectiveAttemptId = request.attemptId().orElseGet(() -> current.record().currentAttempt().attemptId());
            return current.record().dispatching(effectiveAttemptId, request.nowEpochMs());
        });
    }

    Uni<String> markSucceededEncoded(
        RegisteredRestWorkerTargets.AuthenticatedCommandWorker worker,
        CommandEffectMarkSucceededRequest request
    ) {
        Objects.requireNonNull(worker, "authenticated worker must not be null");
        Objects.requireNonNull(request, "markSucceeded request must not be null");
        Optional<String> pipelineScope = Optional.of(worker.pipelineId());
        return blockingEncoded("mark succeeded Command effect", () -> {
            Object decodedOutput = request.output().map(codec::decodeWireValue).orElse(null);
            return applyTransition(pipelineScope, worker.tenantId(), request.commandId(), current -> {
                verifyBoundAttemptScope(worker, current.record(), request.attemptId());
                if (request.attemptId().isPresent()) {
                    String attemptId = request.attemptId().orElseThrow();
                    return request.outcome().isPresent()
                        ? current.record().succeeded(attemptId, decodedOutput, request.outcome().orElseThrow(), request.nowEpochMs())
                        : current.record().succeeded(attemptId, decodedOutput, request.nowEpochMs());
                }
                CommandEffectRecord source = legacyCompletionSource(current.record(), request.nowEpochMs());
                String attemptId = source.currentAttempt().attemptId();
                return request.outcome().isPresent()
                    ? source.succeeded(attemptId, decodedOutput, request.outcome().orElseThrow(), request.nowEpochMs())
                    : source.succeeded(attemptId, decodedOutput, request.nowEpochMs());
            }).encoded();
        });
    }

    Uni<String> markOutcomeEncoded(
        RegisteredRestWorkerTargets.AuthenticatedCommandWorker worker,
        CommandEffectMarkOutcomeRequest request
    ) {
        Objects.requireNonNull(worker, "authenticated worker must not be null");
        Objects.requireNonNull(request, "markOutcome request must not be null");
        Optional<String> pipelineScope = Optional.of(worker.pipelineId());
        return transitionEncoded(pipelineScope, worker.tenantId(), request.commandId(), current -> {
            verifyBoundAttemptScope(worker, current.record(), request.attemptId());
            String errorClass = request.errorClass().orElse(null);
            String errorMessage = request.errorMessage().orElse(null);
            CommandOutcomeSnapshot outcome = request.outcome().orElse(null);
            if (request.attemptId().isPresent()) {
                return current.record().failedWithStatus(
                    request.attemptId().orElseThrow(),
                    request.status(),
                    errorClass,
                    errorMessage,
                    outcome,
                    request.nowEpochMs());
            }
            CommandEffectRecord source = legacyCompletionSource(current.record(), request.nowEpochMs());
            return source.failedWithStatus(
                source.currentAttempt().attemptId(),
                request.status(),
                errorClass,
                errorMessage,
                outcome,
                request.nowEpochMs());
        });
    }

    private static void verifyBoundAttemptScope(
        RegisteredRestWorkerTargets.AuthenticatedCommandWorker worker,
        CommandEffectRecord record,
        Optional<String> attemptId
    ) {
        CommandEffectAttemptRecord target = attemptId.isPresent()
            ? record.attempts().stream()
                .filter(attempt -> attemptId.orElseThrow().equals(attempt.attemptId()))
                .findFirst()
                .orElse(record.currentAttempt())
            : record.currentAttempt();
        if (target.recoveryBinding().isEmpty()) {
            return;
        }
        CommandRecoveryBinding binding = target.recoveryBinding().orElseThrow();
        if (!worker.tenantId().equals(binding.tenantId())
            || !worker.pipelineId().equals(binding.pipelineId())
            || !worker.contractVersion().equals(binding.contractVersion())
            || !worker.releaseVersion().equals(binding.releaseVersion())) {
            throw new CommandEffectForbiddenException(
                "Worker release scope does not match active Command recovery binding");
        }
    }

    private Uni<CommandEffectRecord> transition(
        String tenantId,
        String commandId,
        Function<StoredRevision, CommandEffectRecord> transition
    ) {
        return blocking("transition Command effect",
            () -> applyTransition(Optional.empty(), tenantId, commandId, transition).record());
    }

    private Uni<String> transitionEncoded(
        Optional<String> pipelineScope,
        String tenantId,
        String commandId,
        Function<StoredRevision, CommandEffectRecord> transition
    ) {
        return blockingEncoded("transition Command effect",
            () -> applyTransition(pipelineScope, tenantId, commandId, transition).encoded());
    }

    private TransitionResult applyTransition(
        Optional<String> pipelineScope,
        String tenantId,
        String commandId,
        Function<StoredRevision, CommandEffectRecord> transition
    ) {
        StoredRevision current = latest(pipelineScope, tenantId, commandId)
            .orElseThrow(() -> new CommandEffectNotFoundException(
                "No Command effect record found for commandId " + commandId));
        CommandEffectRecord updated;
        try {
            updated = transition.apply(current);
        } catch (CommandEffectForbiddenException failure) {
            throw failure;
        } catch (IllegalArgumentException | IllegalStateException failure) {
            throw new CommandEffectConflictException(
                "Illegal or stale Command effect transition for commandId " + commandId,
                failure);
        }
        StoredRevision next = new StoredRevision(
            Math.incrementExact(current.revision()),
            updated,
            current.inputDeclaredType(),
            current.outputDeclaredType());
        String encoded = append(pipelineScope, next, "Concurrent Command effect transition for commandId " + commandId);
        return new TransitionResult(updated, encoded);
    }

    private Optional<StoredRevision> latest(String tenantId, String commandId) {
        return latest(Optional.empty(), tenantId, commandId);
    }

    private Optional<StoredRevision> latest(Optional<String> pipelineScope, String tenantId, String commandId) {
        requireText(tenantId, "tenantId");
        requireText(commandId, "commandId");
        String key = commandKey(pipelineScope, tenantId, commandId);
        try {
            List<Map<String, AttributeValue>> items = client.query(QueryRequest.builder()
                .tableName(tableName)
                .keyConditionExpression("#commandKey = :commandKey")
                .expressionAttributeNames(Map.of("#commandKey", COMMAND_KEY))
                .expressionAttributeValues(Map.of(":commandKey", stringValue(key)))
                .consistentRead(true)
                .scanIndexForward(false)
                .limit(1)
                .build()).items();
            if (items.isEmpty()) {
                return Optional.empty();
            }
            Map<String, AttributeValue> item = items.getFirst();
            long revision = longValue(item, REVISION);
            int schemaVersion = Math.toIntExact(longValue(item, SCHEMA_VERSION));
            if (!CommandEffectRecordCodec.supportsSchemaVersion(schemaVersion)) {
                throw new CommandEffectStoreException(
                    "Unsupported durable Command effect item schema version " + schemaVersion);
            }
            CommandEffectRecordCodec.DecodedSnapshot decoded = codec.decode(stringValue(item, RECORD_JSON));
            if (!tenantId.equals(decoded.record().tenantId()) || !commandId.equals(decoded.record().commandId())) {
                throw new CommandEffectStoreException(
                    "Durable Command effect key does not match its encoded authority record");
            }
            if (pipelineScope.isPresent()) {
                String expectedPipeline = pipelineScope.orElseThrow();
                for (CommandEffectAttemptRecord attempt : decoded.record().attempts()) {
                    if (attempt.recoveryBinding().isPresent()
                        && !expectedPipeline.equals(attempt.recoveryBinding().orElseThrow().pipelineId())) {
                        throw new CommandEffectForbiddenException(
                            "Durable Command effect record belongs to a different pipeline");
                    }
                }
            }
            return Optional.of(new StoredRevision(
                revision,
                decoded.record(),
                decoded.inputDeclaredType(),
                decoded.outputDeclaredType()));
        } catch (CommandEffectStoreException failure) {
            throw failure;
        } catch (DynamoDbException failure) {
            throw new CommandEffectStoreException(
                "Failed reading Command effect " + commandId + " from DynamoDB", failure);
        }
    }

    private String append(StoredRevision revision, String conflictMessage) {
        return append(Optional.empty(), revision, conflictMessage);
    }

    private String append(Optional<String> pipelineScope, StoredRevision revision, String conflictMessage) {
        String encoded = codec.encode(
            revision.record(), revision.inputDeclaredType(), revision.outputDeclaredType());
        int recordBytes = encoded.getBytes(StandardCharsets.UTF_8).length;
        if (recordBytes > MAX_RECORD_BYTES) {
            throw new CommandEffectPayloadTooLargeException(
                "Durable Command effect record is " + recordBytes + " bytes; maximum is "
                    + MAX_RECORD_BYTES + ". Carry large content with PayloadReference.");
        }
        Map<String, AttributeValue> item = Map.of(
            COMMAND_KEY, stringValue(commandKey(pipelineScope, revision.record().tenantId(), revision.record().commandId())),
            REVISION, numberValue(revision.revision()),
            SCHEMA_VERSION, numberValue(CommandEffectRecordCodec.SCHEMA_VERSION),
            RECORD_JSON, stringValue(encoded));
        try {
            client.putItem(PutItemRequest.builder()
                .tableName(tableName)
                .item(item)
                .conditionExpression("attribute_not_exists(#commandKey) AND attribute_not_exists(#revision)")
                .expressionAttributeNames(Map.of(
                    "#commandKey", COMMAND_KEY,
                    "#revision", REVISION))
                .build());
            return encoded;
        } catch (ConditionalCheckFailedException failure) {
            throw new CommandEffectConflictException(conflictMessage, failure);
        } catch (DynamoDbException failure) {
            throw new CommandEffectStoreException(
                "Failed writing Command effect " + revision.record().commandId() + " to DynamoDB", failure);
        }
    }

    private <T> Uni<T> blocking(String operation, Supplier<T> supplier) {
        return Uni.createFrom().item(() -> {
            try {
                return supplier.get();
            } catch (CommandEffectStoreException failure) {
                throw failure;
            } catch (RuntimeException failure) {
                throw new CommandEffectStoreException("Failed to " + operation, failure);
            }
        }).runSubscriptionOn(Infrastructure.getDefaultWorkerPool());
    }

    private <T> Uni<T> blockingEncoded(String operation, Supplier<T> supplier) {
        return Uni.createFrom().item(() -> {
            try {
                return supplier.get();
            } catch (CommandEffectStoreException | IllegalArgumentException failure) {
                throw failure;
            } catch (RuntimeException failure) {
                throw new CommandEffectStoreException("Failed to " + operation, failure);
            }
        }).runSubscriptionOn(Infrastructure.getDefaultWorkerPool());
    }

    private static CommandEffectRecord pending(CommandRequest<?> request, long nowEpochMs) {
        return new CommandEffectRecord(
            request.executionContext().tenantId(),
            request.executionContext().executionId(),
            request.descriptor().stepId(),
            request.descriptor().command(),
            request.commandId(),
            CommandEffectStatus.PENDING,
            request.input(),
            null,
            null,
            null,
            Optional.empty(),
            List.of(new CommandEffectAttemptRecord(
                request.attemptId(),
                request.occurrenceId(),
                1,
                request.executionContext().executionId(),
                CommandAttemptPurpose.INITIAL,
                CommandEffectStatus.PENDING,
                Optional.empty(),
                null,
                null,
                Optional.empty(),
                Optional.empty(),
                nowEpochMs,
                nowEpochMs)),
            nowEpochMs,
            nowEpochMs);
    }

    private static CommandEffectRecord legacyCompletionSource(CommandEffectRecord record, long nowEpochMs) {
        return record.status() == CommandEffectStatus.PENDING
            ? record.dispatching(record.currentAttempt().attemptId(), nowEpochMs)
            : record;
    }

    private static String commandKey(Optional<String> pipelineScope, String tenantId, String commandId) {
        if (pipelineScope != null && pipelineScope.isPresent()) {
            return encodeKeyPart(tenantId) + "." + encodeKeyPart(pipelineScope.orElseThrow()) + "." + encodeKeyPart(commandId);
        }
        return encodeKeyPart(tenantId) + "." + encodeKeyPart(commandId);
    }

    private static String encodeKeyPart(String value) {
        requireText(value, "Command effect key component");
        return KEY_ENCODER.encodeToString(value.getBytes(StandardCharsets.UTF_8));
    }

    private static AttributeValue stringValue(String value) {
        return AttributeValue.builder().s(value).build();
    }

    private static AttributeValue numberValue(long value) {
        return AttributeValue.builder().n(Long.toString(value)).build();
    }

    private static String stringValue(Map<String, AttributeValue> item, String name) {
        AttributeValue value = item.get(name);
        if (value == null || value.s() == null) {
            throw new CommandEffectStoreException("Durable Command effect item is missing " + name);
        }
        return value.s();
    }

    private static long longValue(Map<String, AttributeValue> item, String name) {
        AttributeValue value = item.get(name);
        if (value == null || value.n() == null) {
            throw new CommandEffectStoreException("Durable Command effect item is missing " + name);
        }
        try {
            return Long.parseLong(value.n());
        } catch (NumberFormatException failure) {
            throw new CommandEffectStoreException(
                "Durable Command effect item has invalid " + name, failure);
        }
    }

    private static void requireText(String value, String field) {
        if (value == null || value.isBlank()) {
            throw new CommandEffectStoreException(field + " must not be blank");
        }
    }

    private record TransitionResult(CommandEffectRecord record, String encoded) {
    }

    private record StoredRevision(
        long revision,
        CommandEffectRecord record,
        String inputDeclaredType,
        String outputDeclaredType
    ) {
    }
}
