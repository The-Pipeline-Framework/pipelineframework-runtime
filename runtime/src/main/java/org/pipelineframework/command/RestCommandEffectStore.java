package org.pipelineframework.command;

import java.net.URI;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;

import io.quarkus.arc.properties.IfBuildProperty;
import io.smallrye.mutiny.Uni;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;
import org.pipelineframework.connector.CommandRecoveryBinding;
import org.pipelineframework.orchestrator.DurableStoreMetadata;
import org.pipelineframework.orchestrator.PipelineOrchestratorConfig;
import org.pipelineframework.orchestrator.WorkerAuthorityConfig;
import org.pipelineframework.orchestrator.WorkerAuthorityResolver;

/**
 * Worker-side {@link CommandEffectStore} backed by the shared Regional Coordinator over signed
 * worker authority ({@code command-effects-authority-v1}).
 *
 * <p>Requires zero worker-side DynamoDB SDK clients or IAM permissions. Typed input/output values
 * are encoded and decoded strictly using the worker's own classpath via
 * {@link CommandEffectRecordCodec}, while the Coordinator enforces tenant isolation, payload caps,
 * and immutable conditional DynamoDB revisions server-side.</p>
 */
@ApplicationScoped
@IfBuildProperty(name = "pipeline.command.effect-store.provider", stringValue = "coordinator")
public class RestCommandEffectStore implements CommandEffectStore, DurableStoreMetadata {
    private static final int MAX_KNOWN_OUTPUT_TYPES = 4_096;

    private final PipelineOrchestratorConfig config;
    private final WorkerAuthorityConfig workerAuthorityConfig;
    private final RestCommandEffectClient client;
    private final CommandEffectRecordCodec codec;
    private final FixedAuthority fixedAuthority;
    private final Map<String, String> knownOutputTypes = new ConcurrentHashMap<>();

    @Inject
    public RestCommandEffectStore(
        PipelineOrchestratorConfig config,
        WorkerAuthorityConfig workerAuthorityConfig,
        RestCommandEffectClient client
    ) {
        this.config = Objects.requireNonNull(config, "orchestrator config must not be null");
        this.workerAuthorityConfig = workerAuthorityConfig;
        this.client = Objects.requireNonNull(client, "rest command effect client must not be null");
        this.codec = new CommandEffectRecordCodec();
        this.fixedAuthority = null;
    }

    /** Creates an explicitly bound store for unit and contract tests. */
    public RestCommandEffectStore(
        URI coordinatorOrigin,
        String credentialRef,
        String workerId,
        String entryId,
        RestCommandEffectClient client
    ) {
        this(coordinatorOrigin, credentialRef, workerId, entryId, client, new CommandEffectRecordCodec());
    }

    RestCommandEffectStore(
        URI coordinatorOrigin,
        String credentialRef,
        String workerId,
        String entryId,
        RestCommandEffectClient client,
        CommandEffectRecordCodec codec
    ) {
        this.config = null;
        this.workerAuthorityConfig = null;
        this.client = Objects.requireNonNull(client, "rest command effect client must not be null");
        this.codec = Objects.requireNonNull(codec, "command effect codec must not be null");
        this.fixedAuthority = new FixedAuthority(
            Objects.requireNonNull(coordinatorOrigin, "coordinatorOrigin must not be null"),
            requireCanonical(credentialRef, "credentialRef"),
            requireCanonical(workerId, "workerId"),
            requireCanonical(entryId, "entryId"));
    }

    /** True only when a valid Coordinator origin, worker identity, entry identity, and credential ref exist. */
    public boolean isConfigured() {
        try {
            resolveAuthority();
            return true;
        } catch (RuntimeException unavailable) {
            return false;
        }
    }

    @Override
    public String providerName() {
        return "coordinator";
    }

    @Override
    public String tableName() {
        return "";
    }

    @Override
    public boolean supportsRecovery() {
        return true;
    }

    @Override
    public boolean supportsRetryAttempts() {
        return true;
    }

    @Override
    public boolean supportsAttempt(CommandAttemptPurpose purpose) {
        return purpose == CommandAttemptPurpose.RETRY || purpose == CommandAttemptPurpose.REISSUE;
    }

    @Override
    public boolean supportsNativeOutcomeSnapshots() {
        return true;
    }

    @Override
    public Uni<Optional<CommandEffectRecord>> find(String tenantId, String commandId) {
        return Uni.createFrom().deferred(() -> {
            requireText(tenantId, "tenantId");
            requireText(commandId, "commandId");
            FixedAuthority authority = resolveAuthority();
            return findDecoded(authority, tenantId, commandId)
                .map(found -> found.map(CommandEffectRecordCodec.DecodedSnapshot::record));
        });
    }

    private Uni<Optional<CommandEffectRecordCodec.DecodedSnapshot>> findDecoded(
        FixedAuthority authority,
        String tenantId,
        String commandId
    ) {
        var request = new CommandEffectFindRequest(
            authority.workerId(),
            authority.entryId(),
            Optional.of(tenantId),
            commandId);
        return client.send(authority.origin(), authority.credentialRef(), RestCommandEffectProtocol.FIND_PATH, request)
            .map(response -> response.encodedSnapshotJson()
                .map(json -> decodeVerifiedSnapshot(json, tenantId, commandId)));
    }

    @Override
    public Uni<CommandEffectRecord> createPending(CommandRequest<?> request, long nowEpochMs) {
        return createPendingBound(request, Optional.empty(), nowEpochMs);
    }

    @Override
    public Uni<CommandEffectRecord> createPending(
        CommandRequest<?> request,
        CommandRecoveryBinding binding,
        long nowEpochMs
    ) {
        return createPendingBound(request, Optional.of(Objects.requireNonNull(binding, "binding must not be null")), nowEpochMs);
    }

    private Uni<CommandEffectRecord> createPendingBound(
        CommandRequest<?> request,
        Optional<CommandRecoveryBinding> binding,
        long nowEpochMs
    ) {
        return Uni.createFrom().deferred(() -> {
            Objects.requireNonNull(request, "command request must not be null");
            FixedAuthority authority = resolveAuthority();
            Optional<CommandEffectTypedValue> encodedInput = codec.encodeWireValue(
                request.input(), Optional.of(request.descriptor().inputType()));
            var wireRequest = new CommandEffectCreatePendingRequest(
                authority.workerId(),
                authority.entryId(),
                Optional.of(request.executionContext().tenantId()),
                request.executionContext().executionId(),
                request.descriptor().stepId(),
                request.descriptor().command(),
                request.commandId(),
                request.occurrenceId(),
                request.attemptId(),
                request.descriptor().inputType(),
                request.descriptor().outputType(),
                encodedInput,
                binding,
                nowEpochMs);
            return sendAndDecodeRequired(
                authority,
                RestCommandEffectProtocol.CREATE_PENDING_PATH,
                wireRequest,
                request.executionContext().tenantId(),
                request.commandId());
        });
    }

    @Override
    public Uni<CommandEffectRecord> createRetryAttempt(CommandRequest<?> request, long nowEpochMs) {
        return createAttempt(request, CommandAttemptAdmission.retry(), nowEpochMs);
    }

    @Override
    public Uni<CommandEffectRecord> createAttempt(
        CommandRequest<?> request,
        CommandAttemptAdmission admission,
        long nowEpochMs
    ) {
        return createAttemptBound(request, admission, Optional.empty(), nowEpochMs);
    }

    @Override
    public Uni<CommandEffectRecord> createAttempt(
        CommandRequest<?> request,
        CommandAttemptAdmission admission,
        CommandRecoveryBinding binding,
        long nowEpochMs
    ) {
        return createAttemptBound(
            request,
            admission,
            Optional.of(Objects.requireNonNull(binding, "binding must not be null")),
            nowEpochMs);
    }

    private Uni<CommandEffectRecord> createAttemptBound(
        CommandRequest<?> request,
        CommandAttemptAdmission admission,
        Optional<CommandRecoveryBinding> binding,
        long nowEpochMs
    ) {
        return Uni.createFrom().deferred(() -> {
            Objects.requireNonNull(request, "command request must not be null");
            Objects.requireNonNull(admission, "attempt admission must not be null");
            FixedAuthority authority = resolveAuthority();
            var wireRequest = new CommandEffectCreateAttemptRequest(
                authority.workerId(),
                authority.entryId(),
                Optional.of(request.executionContext().tenantId()),
                request.executionContext().executionId(),
                request.descriptor().stepId(),
                request.descriptor().command(),
                request.commandId(),
                request.occurrenceId(),
                request.attemptId(),
                request.descriptor().inputType(),
                request.descriptor().outputType(),
                admission,
                binding,
                nowEpochMs);
            return sendAndDecodeRequired(
                authority,
                RestCommandEffectProtocol.CREATE_ATTEMPT_PATH,
                wireRequest,
                request.executionContext().tenantId(),
                request.commandId());
        });
    }

    @Override
    public Uni<CommandEffectRecord> claimPendingDispatch(CommandRecoveryBinding expected, long nowEpochMs) {
        return Uni.createFrom().deferred(() -> {
            Objects.requireNonNull(expected, "expected recovery binding must not be null");
            FixedAuthority authority = resolveAuthority();
            var wireRequest = new CommandEffectClaimDispatchRequest(
                authority.workerId(),
                authority.entryId(),
                expected,
                nowEpochMs);
            return sendAndDecodeRequired(
                authority,
                RestCommandEffectProtocol.CLAIM_PENDING_DISPATCH_PATH,
                wireRequest,
                expected.tenantId(),
                expected.commandId());
        });
    }

    @Override
    public Uni<CommandEffectRecord> reconcileSucceeded(
        CommandRecoveryBinding expected,
        CommandEffectStatus expectedStatus,
        Object output,
        CommandOutcomeSnapshot outcome,
        CommandReconciliationReceipt receipt,
        long nowEpochMs
    ) {
        return Uni.createFrom().deferred(() -> {
            Objects.requireNonNull(expected, "expected recovery binding must not be null");
            Objects.requireNonNull(expectedStatus, "expectedStatus must not be null");
            Objects.requireNonNull(output, "reconciled output must not be null");
            Objects.requireNonNull(outcome, "reconciliation outcome must not be null");
            Objects.requireNonNull(receipt, "reconciliation receipt must not be null");
            FixedAuthority authority = resolveAuthority();
            CommandEffectTypedValue encodedOutput = codec
                .encodeWireValue(output, Optional.of(expected.outputType()))
                .orElseThrow(() -> new CommandEffectStoreException("Reconciled Command output must not be null"));
            var wireRequest = new CommandEffectReconcileSucceededRequest(
                authority.workerId(),
                authority.entryId(),
                expected,
                expectedStatus,
                encodedOutput,
                outcome,
                receipt,
                nowEpochMs);
            return sendAndDecodeRequired(
                authority,
                RestCommandEffectProtocol.RECONCILE_SUCCEEDED_PATH,
                wireRequest,
                expected.tenantId(),
                expected.commandId());
        });
    }

    @Override
    public Uni<CommandEffectRecord> markDispatching(String tenantId, String commandId, long nowEpochMs) {
        return markDispatchingInternal(tenantId, commandId, Optional.empty(), nowEpochMs);
    }

    @Override
    public Uni<CommandEffectRecord> markDispatching(String tenantId, String commandId, String attemptId, long nowEpochMs) {
        return markDispatchingInternal(tenantId, commandId, Optional.of(requireCanonical(attemptId, "attemptId")), nowEpochMs);
    }

    private Uni<CommandEffectRecord> markDispatchingInternal(
        String tenantId,
        String commandId,
        Optional<String> attemptId,
        long nowEpochMs
    ) {
        return Uni.createFrom().deferred(() -> {
            requireText(tenantId, "tenantId");
            requireText(commandId, "commandId");
            FixedAuthority authority = resolveAuthority();
            var wireRequest = new CommandEffectMarkDispatchingRequest(
                authority.workerId(),
                authority.entryId(),
                Optional.of(tenantId),
                commandId,
                attemptId,
                nowEpochMs);
            return sendAndDecodeRequired(
                authority, RestCommandEffectProtocol.MARK_DISPATCHING_PATH, wireRequest, tenantId, commandId);
        });
    }

    @Override
    public Uni<CommandEffectRecord> markSucceeded(String tenantId, String commandId, Object output, long nowEpochMs) {
        return markSucceededInternal(tenantId, commandId, Optional.empty(), output, Optional.empty(), nowEpochMs);
    }

    @Override
    public Uni<CommandEffectRecord> markSucceeded(
        String tenantId,
        String commandId,
        String attemptId,
        Object output,
        long nowEpochMs
    ) {
        return markSucceededInternal(
            tenantId, commandId, Optional.of(requireCanonical(attemptId, "attemptId")), output, Optional.empty(), nowEpochMs);
    }

    @Override
    public Uni<CommandEffectRecord> markSucceeded(
        String tenantId,
        String commandId,
        Object output,
        CommandOutcomeSnapshot outcome,
        long nowEpochMs
    ) {
        return markSucceededInternal(
            tenantId,
            commandId,
            Optional.empty(),
            output,
            Optional.of(Objects.requireNonNull(outcome, "command outcome snapshot must not be null")),
            nowEpochMs);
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
        return markSucceededInternal(
            tenantId,
            commandId,
            Optional.of(requireCanonical(attemptId, "attemptId")),
            output,
            Optional.of(Objects.requireNonNull(outcome, "command outcome snapshot must not be null")),
            nowEpochMs);
    }

    private Uni<CommandEffectRecord> markSucceededInternal(
        String tenantId,
        String commandId,
        Optional<String> attemptId,
        Object output,
        Optional<CommandOutcomeSnapshot> outcome,
        long nowEpochMs
    ) {
        return Uni.createFrom().deferred(() -> {
            requireText(tenantId, "tenantId");
            requireText(commandId, "commandId");
            FixedAuthority authority = resolveAuthority();
            if (output == null) {
                return sendMarkSucceeded(authority, tenantId, commandId, attemptId, Optional.empty(), outcome, nowEpochMs);
            }
            Optional<String> cachedOutputType = lookupOutputType(tenantId, commandId);
            if (cachedOutputType.isPresent()) {
                Optional<CommandEffectTypedValue> encodedOutput = codec.encodeWireValue(output, cachedOutputType);
                return sendMarkSucceeded(authority, tenantId, commandId, attemptId, encodedOutput, outcome, nowEpochMs);
            }
            // Cold store instance with no cached outputDeclaredType: inspect current record before remote commit
            // and keep the fetched declared type locally so concurrent cache eviction cannot skip validation.
            return findDecoded(authority, tenantId, commandId).chain(found -> {
                Optional<String> fetchedOutputType = found
                    .map(CommandEffectRecordCodec.DecodedSnapshot::outputDeclaredType)
                    .map(String::trim)
                    .filter(type -> !type.isEmpty());
                Optional<CommandEffectTypedValue> encodedOutput = codec.encodeWireValue(output, fetchedOutputType);
                return sendMarkSucceeded(authority, tenantId, commandId, attemptId, encodedOutput, outcome, nowEpochMs);
            });
        });
    }

    private Uni<CommandEffectRecord> sendMarkSucceeded(
        FixedAuthority authority,
        String tenantId,
        String commandId,
        Optional<String> attemptId,
        Optional<CommandEffectTypedValue> encodedOutput,
        Optional<CommandOutcomeSnapshot> outcome,
        long nowEpochMs
    ) {
        var wireRequest = new CommandEffectMarkSucceededRequest(
            authority.workerId(),
            authority.entryId(),
            Optional.of(tenantId),
            commandId,
            attemptId,
            encodedOutput,
            outcome,
            nowEpochMs);
        return sendAndDecodeRequired(
            authority, RestCommandEffectProtocol.MARK_SUCCEEDED_PATH, wireRequest, tenantId, commandId);
    }

    @Override
    public Uni<CommandEffectRecord> markFailed(String tenantId, String commandId, Throwable failure, long nowEpochMs) {
        return markOutcomeInternal(
            tenantId, commandId, Optional.empty(), CommandEffectStatus.FAILED_RETRYABLE, failure, Optional.empty(), nowEpochMs);
    }

    @Override
    public Uni<CommandEffectRecord> markFailed(
        String tenantId,
        String commandId,
        String attemptId,
        Throwable failure,
        long nowEpochMs
    ) {
        return markOutcomeInternal(
            tenantId,
            commandId,
            Optional.of(requireCanonical(attemptId, "attemptId")),
            CommandEffectStatus.FAILED_RETRYABLE,
            failure,
            Optional.empty(),
            nowEpochMs);
    }

    @Override
    public Uni<CommandEffectRecord> markDlq(String tenantId, String commandId, Throwable failure, long nowEpochMs) {
        return markOutcomeInternal(
            tenantId, commandId, Optional.empty(), CommandEffectStatus.DLQ, failure, Optional.empty(), nowEpochMs);
    }

    @Override
    public Uni<CommandEffectRecord> markDlq(
        String tenantId,
        String commandId,
        String attemptId,
        Throwable failure,
        long nowEpochMs
    ) {
        return markOutcomeInternal(
            tenantId,
            commandId,
            Optional.of(requireCanonical(attemptId, "attemptId")),
            CommandEffectStatus.DLQ,
            failure,
            Optional.empty(),
            nowEpochMs);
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
        return markOutcomeInternal(
            tenantId, commandId, Optional.empty(), status, failure, Optional.ofNullable(outcome), nowEpochMs);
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
        return markOutcomeInternal(
            tenantId,
            commandId,
            Optional.of(requireCanonical(attemptId, "attemptId")),
            status,
            failure,
            Optional.ofNullable(outcome),
            nowEpochMs);
    }

    private Uni<CommandEffectRecord> markOutcomeInternal(
        String tenantId,
        String commandId,
        Optional<String> attemptId,
        CommandEffectStatus status,
        Throwable failure,
        Optional<CommandOutcomeSnapshot> outcome,
        long nowEpochMs
    ) {
        return Uni.createFrom().deferred(() -> {
            requireText(tenantId, "tenantId");
            requireText(commandId, "commandId");
            Objects.requireNonNull(status, "status must not be null");
            FixedAuthority authority = resolveAuthority();
            Optional<String> errorClass = failure == null ? Optional.empty() : Optional.of(failure.getClass().getName());
            Optional<String> errorMessage = failure == null ? Optional.empty() : Optional.ofNullable(failure.getMessage());
            var wireRequest = new CommandEffectMarkOutcomeRequest(
                authority.workerId(),
                authority.entryId(),
                Optional.of(tenantId),
                commandId,
                attemptId,
                status,
                errorClass,
                errorMessage,
                outcome,
                nowEpochMs);
            return sendAndDecodeRequired(
                authority, RestCommandEffectProtocol.MARK_OUTCOME_PATH, wireRequest, tenantId, commandId);
        });
    }

    private Uni<CommandEffectRecord> sendAndDecodeRequired(
        FixedAuthority authority,
        String path,
        Object wireRequest,
        String expectedTenantId,
        String expectedCommandId
    ) {
        return client.send(authority.origin(), authority.credentialRef(), path, wireRequest)
            .map(response -> {
                String snapshotJson = response.encodedSnapshotJson().orElseThrow(() ->
                    new CommandEffectStoreException("Coordinator returned empty snapshot for commandId " + expectedCommandId));
                return decodeVerified(snapshotJson, expectedTenantId, expectedCommandId);
            });
    }

    private CommandEffectRecord decodeVerified(String snapshotJson, String expectedTenantId, String expectedCommandId) {
        return decodeVerifiedSnapshot(snapshotJson, expectedTenantId, expectedCommandId).record();
    }

    private CommandEffectRecordCodec.DecodedSnapshot decodeVerifiedSnapshot(
        String snapshotJson,
        String expectedTenantId,
        String expectedCommandId
    ) {
        CommandEffectRecordCodec.DecodedSnapshot decoded = codec.decode(snapshotJson);
        if (!expectedTenantId.equals(decoded.record().tenantId())
            || !expectedCommandId.equals(decoded.record().commandId())) {
            throw new CommandEffectStoreException(
                "Coordinator returned Command effect for unexpected tenant or commandId");
        }
        rememberOutputType(expectedTenantId, expectedCommandId, decoded.outputDeclaredType());
        return decoded;
    }

    private void rememberOutputType(String tenantId, String commandId, String outputDeclaredType) {
        if (outputDeclaredType == null || outputDeclaredType.isBlank()) {
            return;
        }
        if (knownOutputTypes.size() >= MAX_KNOWN_OUTPUT_TYPES) {
            knownOutputTypes.clear();
        }
        knownOutputTypes.put(outputTypeCacheKey(tenantId, commandId), outputDeclaredType);
    }

    private Optional<String> lookupOutputType(String tenantId, String commandId) {
        return Optional.ofNullable(knownOutputTypes.get(outputTypeCacheKey(tenantId, commandId)));
    }

    private static String outputTypeCacheKey(String tenantId, String commandId) {
        return tenantId.length() + ":" + tenantId + ":" + commandId;
    }

    private FixedAuthority resolveAuthority() {
        if (fixedAuthority != null) {
            return fixedAuthority;
        }
        WorkerAuthorityResolver.ResolvedAuthority resolved =
            WorkerAuthorityResolver.resolve(workerAuthorityConfig, config);
        String baseUrl = resolved.baseUrl().orElseThrow(() ->
            new CommandEffectStoreException("Coordinator Command effect authority base URL is not configured"));
        URI origin = WorkerAuthorityResolver.requireOrigin(URI.create(baseUrl), config.worker().allowLoopbackHttp());
        String workerId = resolved.workerId().orElseThrow(() ->
            new CommandEffectStoreException("Coordinator Command effect authority workerId is not configured"));
        String entryId = resolved.entryId().orElseThrow(() ->
            new CommandEffectStoreException("Coordinator Command effect authority entryId is not configured"));
        String credentialRef = config.workerRest().sharedSecretRef()
            .map(String::trim)
            .filter(value -> !value.isEmpty())
            .orElseThrow(() -> new CommandEffectStoreException(
                "Coordinator Command effect authority requires a worker credential reference"));
        return new FixedAuthority(origin, credentialRef, workerId, entryId);
    }

    private static void requireText(String value, String field) {
        if (value == null || value.isBlank()) {
            throw new CommandEffectStoreException(field + " must not be blank");
        }
    }

    private static String requireCanonical(String value, String field) {
        if (value == null || value.isBlank() || !value.equals(value.trim())) {
            throw new CommandEffectStoreException(field + " must be a non-blank canonical value");
        }
        return value;
    }

    private record FixedAuthority(URI origin, String credentialRef, String workerId, String entryId) {
    }
}
