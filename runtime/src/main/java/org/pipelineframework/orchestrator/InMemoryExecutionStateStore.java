package org.pipelineframework.orchestrator;

import java.time.Instant;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import jakarta.enterprise.context.ApplicationScoped;

import io.smallrye.mutiny.Uni;
import org.pipelineframework.awaitable.AwaitReleaseDisposition;
import org.pipelineframework.awaitable.AwaitUnitOccurrence;
import org.pipelineframework.awaitable.AwaitUnitReleaseAcknowledgement;

/**
 * In-memory execution state store intended for development and tests.
 */
@ApplicationScoped
public class InMemoryExecutionStateStore
    implements ExecutionStateStore, NativeExecutionAdmissionStore, ExecutionTransitionBudgetStore {

    private final Object lock = new Object();
    private final Map<String, ExecutionRecord<Object, Object>> executionsByScopedId = new HashMap<>();
    private final Map<String, String> executionIdByScopedKey = new HashMap<>();
    private final Map<String, Object> initialInputByScopedId = new HashMap<>();
    private final Map<String, NativeExecutionAdmission> admissions = new HashMap<>();
    private final Map<AwaitReleaseKey, AwaitUnitReleaseAcknowledgement> awaitReleaseAcknowledgements = new HashMap<>();
    private final Map<String, Integer> stepRetriesByScopedId = new HashMap<>();

    @Override
    public Uni<Optional<ExecutionAdmissionResult>> inspectExistingAdmission(ExecutionAdmissionIntent intent) {
        return Uni.createFrom().item(() -> {
            synchronized (lock) {
                return Optional.ofNullable(admissions.get(NativeExecutionAdmission.key(
                    intent.tenantId(), intent.pipelineId(), intent.clientKey()))).map(value -> value.replay(intent));
            }
        });
    }

    @Override
    public Uni<Optional<ExecutionAdmissionReceipt>> lookupAdmission(String tenant, String pipeline, String key) {
        return Uni.createFrom().item(() -> {
            synchronized (lock) {
                var admission = admissions.get(NativeExecutionAdmission.key(tenant, pipeline, key));
                if (admission == null) {
                    return Optional.empty();
                }
                if (!admission.intent().tenantId().equals(tenant) || !admission.intent().pipelineId().equals(pipeline)
                    || !admission.intent().clientKey().equals(key)) {
                    throw new IllegalStateException("Corrupt admission index scope");
                }
                return Optional.of(admission.receipt());
            }
        });
    }

    @Override
    public Uni<ExecutionAdmissionResult> createOrGetNativeAdmittedExecution(ExecutionAdmissionCreateCommand command,
        org.pipelineframework.orchestrator.release.PipelineReleaseEvidence evidence) {
        return Uni.createFrom().item(() -> {
            synchronized (lock) {
                NativeExecutionAdmission.validate(command, evidence);
                var intent = command.intent();
                String key = NativeExecutionAdmission.key(intent.tenantId(), intent.pipelineId(), intent.clientKey());
                var existing = admissions.get(key);
                if (existing != null) {
                    existing.requireEvidence(evidence);
                    return existing.replay(intent);
                }
                // Never adopt or delete legacy key authority, including expired execution keys.
                if (executionIdByScopedKey.containsKey(scopedExecutionKey(
                    command.execution().tenantId(), command.execution().executionKey()))) {
                    throw new IllegalStateException("Legacy execution key has no strict admission authority");
                }
                var created = createOrGetExecution(command.execution()).await().indefinitely();
                var admission = NativeExecutionAdmission.create(command, evidence, created.record().executionId());
                admissions.put(key, admission);
                return new ExecutionAdmissionResult(Optional.of(created), admission.receipt());
            }
        });
    }

    @Override
    public String providerName() {
        return "memory";
    }

    @Override
    public int priority() {
        return -100;
    }

    @Override
    public Optional<String> startupValidationError() {
        return Optional.empty();
    }

    @Override
    public boolean supportsLeaseRenewal() {
        return true;
    }

    @Override
    public Uni<CreateExecutionResult> createOrGetExecution(ExecutionCreateCommand command) {
        return Uni.createFrom().item(() -> {
            synchronized (lock) {
                String scopedKey = scopedExecutionKey(command.tenantId(), command.executionKey());
                String existingExecutionId = executionIdByScopedKey.get(scopedKey);
                if (existingExecutionId != null) {
                    ExecutionRecord<Object, Object> existing =
                        executionsByScopedId.get(scopedExecutionId(command.tenantId(), existingExecutionId));
                    if (existing != null) {
                        if (!isExpired(existing, command.nowEpochMs())) {
                            return new CreateExecutionResult(existing, true);
                        }
                        String scopedId = scopedExecutionId(command.tenantId(), existing.executionId());
                        executionsByScopedId.remove(scopedId);
                        initialInputByScopedId.remove(scopedId);
                        stepRetriesByScopedId.remove(scopedId);
                    }
                    executionIdByScopedKey.remove(scopedKey);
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

                executionIdByScopedKey.put(scopedKey, executionId);
                String scopedId = scopedExecutionId(command.tenantId(), executionId);
                executionsByScopedId.put(scopedId, created);
                if (command.inputPayload() != null) {
                    initialInputByScopedId.put(scopedId, snapshotValue(command.inputPayload()));
                }
                return new CreateExecutionResult(created, false);
            }
        });
    }

    @Override
    public Uni<Optional<ExecutionRecord<Object, Object>>> getExecution(String tenantId, String executionId) {
        return Uni.createFrom().item(() -> {
            synchronized (lock) {
                long nowEpochMs = System.currentTimeMillis();
                String scopedId = scopedExecutionId(tenantId, executionId);
                return Optional.ofNullable(getActiveRecord(scopedId, nowEpochMs));
            }
        });
    }

    @Override
    public Uni<Optional<ExecutionRecord<Object, Object>>> getExecutionByKey(String tenantId, String executionKey) {
        return Uni.createFrom().item(() -> {
            synchronized (lock) {
                long nowEpochMs = System.currentTimeMillis();
                String executionId = executionIdByScopedKey.get(scopedExecutionKey(tenantId, executionKey));
                if (executionId == null) {
                    return Optional.empty();
                }
                return Optional.ofNullable(getActiveRecord(scopedExecutionId(tenantId, executionId), nowEpochMs));
            }
        });
    }

    @Override
    public Uni<Optional<Object>> getInitialExecutionInput(ExecutionRecord<Object, Object> execution) {
        return Uni.createFrom().item(() -> {
            synchronized (lock) {
                String scopedId = scopedExecutionId(execution.tenantId(), execution.executionId());
                var current = getActiveRecord(scopedId, System.currentTimeMillis());
                if (current == null || !execution.executionKey().equals(current.executionKey())) {
                    return Optional.empty();
                }
                return Optional.ofNullable(snapshotValue(initialInputByScopedId.get(scopedId)));
            }
        });
    }

    @Override
    public Uni<List<Optional<ExecutionRecord<Object, Object>>>> getExecutionsByKey(
        String tenantId,
        List<String> executionKeys
    ) {
        List<String> requestedKeys = List.copyOf(executionKeys);
        return Uni.createFrom().item(() -> {
            synchronized (lock) {
                long nowEpochMs = System.currentTimeMillis();
                List<Optional<ExecutionRecord<Object, Object>>> records = new ArrayList<>(requestedKeys.size());
                for (String executionKey : requestedKeys) {
                    String executionId = executionIdByScopedKey.get(scopedExecutionKey(tenantId, executionKey));
                    records.add(executionId == null
                        ? Optional.empty()
                        : Optional.ofNullable(getActiveRecord(scopedExecutionId(tenantId, executionId), nowEpochMs)));
                }
                return List.copyOf(records);
            }
        });
    }

    @Override
    public Uni<Optional<ExecutionRecord<Object, Object>>> claimLease(
        String tenantId,
        String executionId,
        String leaseOwner,
        long nowEpochMs,
        long leaseMs) {
        return Uni.createFrom().item(() -> {
            synchronized (lock) {
                String scopedId = scopedExecutionId(tenantId, executionId);
                ExecutionRecord<Object, Object> current = getActiveRecord(scopedId, nowEpochMs);
                if (current == null
                    || current.status().terminal()
                    || current.status() == ExecutionStatus.WAITING_EXTERNAL
                    || current.status() == ExecutionStatus.REMOTE_OUTCOME_UNKNOWN) {
                    return Optional.empty();
                }
                boolean leaseExpired = current.leaseOwner() == null || current.leaseExpiresEpochMs() <= nowEpochMs;
                boolean due = current.nextDueEpochMs() <= nowEpochMs;
                if (!leaseExpired || !due) {
                    return Optional.empty();
                }
                ExecutionRecord<Object, Object> claimed = new ExecutionRecord<>(
                    current.tenantId(),
                    current.executionId(),
                    current.executionKey(),
                    current.pipelineId(),
                    current.contractVersion(),
                    current.releaseVersion(),
                    current.resultShape(),
                    ExecutionStatus.RUNNING,
                    current.version() + 1,
                    current.currentStepIndex(),
                    current.attempt(),
                    leaseOwner,
                    nowEpochMs + leaseMs,
                    current.nextDueEpochMs(),
                    current.lastTransitionKey(),
                    current.inputPayload(),
                    current.awaitUnitId(),
                    current.resultPayload(),
                    current.errorCode(),
                    current.errorMessage(),
                    current.createdAtEpochMs(),
                    nowEpochMs,
                    current.ttlEpochS(),
                    current.firstCircuitDeferredAtEpochMs(),
                    current.circuitDeferralCount(),
                    current.circuitIdentity(),
                    current.redriveIntent(),
                    current.failedStepIndex(),
                    current.failedCommandId(),
                    current.redriveTargetCommandId(),
                    current.redriveReason(), current.pagingState(), current.awaitOccurrenceCause(), current.dispatchPin(),
                    current.executedTransitions() + 1);
                executionsByScopedId.put(scopedId, claimed);
                return Optional.of(claimed);
            }
        });
    }

    @Override
    public Uni<Optional<ExecutionRecord<Object, Object>>> renewLease(
        String tenantId,
        String executionId,
        long expectedVersion,
        String leaseOwner,
        long nowEpochMs,
        long leaseMs) {
        if (leaseMs <= 0) {
            return Uni.createFrom().failure(new IllegalArgumentException("leaseMs must be > 0 for renewLease."));
        }
        return Uni.createFrom().item(() -> {
            synchronized (lock) {
                String scopedId = scopedExecutionId(tenantId, executionId);
                ExecutionRecord<Object, Object> current = getActiveRecord(scopedId, nowEpochMs);
                if (current == null
                    || current.status() != ExecutionStatus.RUNNING
                    || current.version() != expectedVersion
                    || !Objects.equals(current.leaseOwner(), leaseOwner)
                    || current.leaseExpiresEpochMs() <= nowEpochMs) {
                    return Optional.empty();
                }
                ExecutionRecord<Object, Object> renewed = new ExecutionRecord<>(
                    current.tenantId(),
                    current.executionId(),
                    current.executionKey(),
                    current.pipelineId(),
                    current.contractVersion(),
                    current.releaseVersion(),
                    current.resultShape(),
                    current.status(),
                    current.version(),
                    current.currentStepIndex(),
                    current.attempt(),
                    current.leaseOwner(),
                    nowEpochMs + leaseMs,
                    current.nextDueEpochMs(),
                    current.lastTransitionKey(),
                    current.inputPayload(),
                    current.awaitUnitId(),
                    current.resultPayload(),
                    current.errorCode(),
                    current.errorMessage(),
                    current.createdAtEpochMs(),
                    nowEpochMs,
                    current.ttlEpochS(),
                    current.firstCircuitDeferredAtEpochMs(),
                    current.circuitDeferralCount(),
                    current.circuitIdentity(),
                    current.redriveIntent(),
                    current.failedStepIndex(),
                    current.failedCommandId(),
                    current.redriveTargetCommandId(),
                    current.redriveReason(), current.pagingState(), current.awaitOccurrenceCause(), current.dispatchPin(),
                    current.executedTransitions());
                executionsByScopedId.put(scopedId, renewed);
                return Optional.of(renewed);
            }
        });
    }

    @Override
    public Uni<Optional<ExecutionRecord<Object, Object>>> markSucceeded(
        String tenantId,
        String executionId,
        long expectedVersion,
        String transitionKey,
        Object resultPayload,
        long nowEpochMs) {
        return Uni.createFrom().item(() -> {
            synchronized (lock) {
                String scopedId = scopedExecutionId(tenantId, executionId);
                ExecutionRecord<Object, Object> current = getActiveRecord(scopedId, nowEpochMs);
                if (current == null || current.version() != expectedVersion) {
                    return Optional.empty();
                }
                ExecutionRecord<Object, Object> updated = new ExecutionRecord<>(
                    current.tenantId(),
                    current.executionId(),
                    current.executionKey(),
                    current.pipelineId(),
                    current.contractVersion(),
                    current.releaseVersion(),
                    current.resultShape(),
                    ExecutionStatus.SUCCEEDED,
                    current.version() + 1,
                    current.currentStepIndex(),
                    current.attempt(),
                    null,
                    0L,
                    nowEpochMs,
                    transitionKey,
                    current.inputPayload(),
                    null,
                    resultPayload,
                    null,
                    null,
                    current.createdAtEpochMs(),
                    nowEpochMs,
                    current.ttlEpochS(),
                    current.firstCircuitDeferredAtEpochMs(),
                    current.circuitDeferralCount(),
                    current.circuitIdentity(), current.redriveIntent(), current.failedStepIndex(),
                    current.failedCommandId(), current.redriveTargetCommandId(), current.redriveReason(), current.pagingState(),
                    current.awaitOccurrenceCause(), current.dispatchPin(), current.executedTransitions());
                executionsByScopedId.put(scopedId, updated);
                stepRetriesByScopedId.remove(scopedId);
                return Optional.of(updated);
            }
        });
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
        Objects.requireNonNull(nextPage, "nextPage must not be null");
        return Uni.createFrom().item(() -> {
            synchronized (lock) {
                String scopedId = scopedExecutionId(tenantId, executionId);
                ExecutionRecord<Object, Object> current = getActiveRecord(scopedId, nowEpochMs);
                if (current == null || current.version() != expectedVersion
                    || current.status() != ExecutionStatus.RUNNING
                    || current.pagingState().isEmpty()
                    || nextPage.pageIndex() != current.pagingState().orElseThrow().pageIndex() + 1) {
                    return Optional.empty();
                }
                ExecutionRecord<Object, Object> updated = new ExecutionRecord<>(
                    current.tenantId(), current.executionId(), current.executionKey(), current.pipelineId(),
                    current.contractVersion(), current.releaseVersion(), current.resultShape(),
                    ExecutionStatus.QUEUED, current.version() + 1, 0, 0, null, 0L,
                    nowEpochMs, transitionKey, current.inputPayload(), null, null, null, null,
                    current.createdAtEpochMs(), nowEpochMs, current.ttlEpochS(),
                    current.firstCircuitDeferredAtEpochMs(), current.circuitDeferralCount(),
                    current.circuitIdentity(), ExecutionRedriveIntent.REPLAY, -1, Optional.empty(),
                    Optional.empty(), Optional.empty(), Optional.of(nextPage), current.awaitOccurrenceCause(), current.dispatchPin(),
                    current.executedTransitions());
                executionsByScopedId.put(scopedId, updated);
                stepRetriesByScopedId.remove(scopedId);
                return Optional.of(updated);
            }
        });
    }

    @Override
    public Uni<Optional<ExecutionRecord<Object, Object>>> markWaitingExternal(
        String tenantId,
        String executionId,
        long expectedVersion,
        String transitionKey,
        String awaitUnitId,
        int awaitStepIndex,
        long nowEpochMs) {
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
        long nowEpochMs) {
        Objects.requireNonNull(pageCompletion, "pageCompletion must not be null");
        return Uni.createFrom().item(() -> {
            synchronized (lock) {
                String scopedId = scopedExecutionId(tenantId, executionId);
                ExecutionRecord<Object, Object> current = getActiveRecord(scopedId, nowEpochMs);
                if (current == null || current.version() != expectedVersion) {
                    return Optional.empty();
                }
                if (!awaitOccurrenceMatches(current, awaitUnitId, awaitStepIndex)) {
                    return Optional.empty();
                }
                ExecutionRecord<Object, Object> updated = new ExecutionRecord<>(
                    current.tenantId(),
                    current.executionId(),
                    current.executionKey(),
                    current.pipelineId(),
                    current.contractVersion(),
                    current.releaseVersion(),
                    current.resultShape(),
                    ExecutionStatus.WAITING_EXTERNAL,
                    current.version() + 1,
                    awaitStepIndex,
                    current.attempt(),
                    null,
                    0L,
                    Long.MAX_VALUE,
                    transitionKey,
                    current.inputPayload(),
                    awaitUnitId,
                    null,
                    null,
                    null,
                    current.createdAtEpochMs(),
                    nowEpochMs,
                    current.ttlEpochS(),
                    current.firstCircuitDeferredAtEpochMs(),
                    current.circuitDeferralCount(),
                    current.circuitIdentity(), current.redriveIntent(), current.failedStepIndex(),
                    current.failedCommandId(), current.redriveTargetCommandId(), current.redriveReason(),
                    pageCompletion.map(completion -> current.pagingState().orElseThrow(() ->
                        new IllegalStateException("page completion requires durable paging state"))
                        .withSuspendedCompletion(completion)).or(() -> current.pagingState()),
                    current.awaitOccurrenceCause(), current.dispatchPin(), current.executedTransitions());
                executionsByScopedId.put(scopedId, updated);
                return Optional.of(updated);
            }
        });
    }

    @Override
    public Uni<Optional<ExecutionRecord<Object, Object>>> markAwaitCompleted(
        String tenantId,
        String executionId,
        String awaitUnitId,
        int nextStepIndex,
        long nowEpochMs) {
        return Uni.createFrom().item(() -> {
            synchronized (lock) {
                String scopedId = scopedExecutionId(tenantId, executionId);
                ExecutionRecord<Object, Object> current = getActiveRecord(scopedId, nowEpochMs);
                if (current == null || current.status() != ExecutionStatus.WAITING_EXTERNAL) {
                    return Optional.empty();
                }
                if (current.awaitUnitId() != null && !current.awaitUnitId().equals(awaitUnitId)) {
                    return Optional.empty();
                }
                ExecutionRecord<Object, Object> updated = new ExecutionRecord<>(
                    current.tenantId(),
                    current.executionId(),
                    current.executionKey(),
                    current.pipelineId(),
                    current.contractVersion(),
                    current.releaseVersion(),
                    current.resultShape(),
                    ExecutionStatus.QUEUED,
                    current.version() + 1,
                    nextStepIndex,
                    current.attempt(),
                    null,
                    0L,
                    nowEpochMs,
                    current.lastTransitionKey(),
                    current.inputPayload(),
                    awaitUnitId,
                    null,
                    null,
                    null,
                    current.createdAtEpochMs(),
                    nowEpochMs,
                    current.ttlEpochS(),
                    current.firstCircuitDeferredAtEpochMs(),
                    current.circuitDeferralCount(),
                    current.circuitIdentity(), current.redriveIntent(), current.failedStepIndex(),
                    current.failedCommandId(), current.redriveTargetCommandId(), current.redriveReason(), current.pagingState(),
                    current.awaitOccurrenceCause(), current.dispatchPin(), current.executedTransitions());
                retainAwaitRelease(current, updated, awaitUnitId, AwaitReleaseDisposition.CONTINUATION_QUEUED, nowEpochMs);
                executionsByScopedId.put(scopedId, updated);
                stepRetriesByScopedId.remove(scopedId);
                return Optional.of(updated);
            }
        });
    }

    @Override
    public Uni<Optional<ExecutionRecord<Object, Object>>> markAwaitItemContinuationsCompleted(
        String tenantId,
        String executionId,
        String awaitUnitId,
        int nextStepIndex,
        Object inputPayload,
        long nowEpochMs) {
        if (awaitUnitId == null || awaitUnitId.isBlank()) {
            return Uni.createFrom().failure(new IllegalArgumentException(
                "awaitUnitId must not be blank when releasing await item continuations"));
        }
        return Uni.createFrom().item(() -> {
            synchronized (lock) {
                String scopedId = scopedExecutionId(tenantId, executionId);
                ExecutionRecord<Object, Object> current = getActiveRecord(scopedId, nowEpochMs);
                if (current == null || current.status() != ExecutionStatus.WAITING_EXTERNAL) {
                    return Optional.empty();
                }
                if (!Objects.equals(current.awaitUnitId(), awaitUnitId)) {
                    return Optional.empty();
                }
                ExecutionInputSnapshot normalizedInput = normalizeExecutionInputPayload(inputPayload);
                ExecutionRecord<Object, Object> updated = new ExecutionRecord<>(
                    current.tenantId(),
                    current.executionId(),
                    current.executionKey(),
                    current.pipelineId(),
                    current.contractVersion(),
                    current.releaseVersion(),
                    current.resultShape(),
                    ExecutionStatus.QUEUED,
                    current.version() + 1,
                    nextStepIndex,
                    current.attempt(),
                    null,
                    0L,
                    nowEpochMs,
                    current.lastTransitionKey(),
                    normalizedInput,
                    null,
                    null,
                    null,
                    null,
                    current.createdAtEpochMs(),
                    nowEpochMs,
                    current.ttlEpochS(),
                    current.firstCircuitDeferredAtEpochMs(),
                    current.circuitDeferralCount(),
                    current.circuitIdentity(), current.redriveIntent(), current.failedStepIndex(),
                    current.failedCommandId(), current.redriveTargetCommandId(), current.redriveReason(), current.pagingState(),
                    current.awaitOccurrenceCause(), current.dispatchPin(), current.executedTransitions());
                retainAwaitRelease(current, updated, awaitUnitId, AwaitReleaseDisposition.CONTINUATION_QUEUED, nowEpochMs);
                executionsByScopedId.put(scopedId, updated);
                stepRetriesByScopedId.remove(scopedId);
                return Optional.of(updated);
            }
        });
    }

    @Override
    public Uni<Optional<AwaitUnitReleaseAcknowledgement>> getAwaitUnitReleaseAcknowledgement(
        String tenantId, String executionId, String unitId) {
        var key = new AwaitReleaseKey(tenantId, executionId, unitId);
        return Uni.createFrom().item(() -> {
            synchronized (lock) {
                var acknowledgement = Optional.ofNullable(awaitReleaseAcknowledgements.get(key));
                long nowEpochS = Instant.now().getEpochSecond();
                if (acknowledgement.filter(value -> value.ttlEpochS() > 0 && value.ttlEpochS() <= nowEpochS).isPresent()) {
                    awaitReleaseAcknowledgements.remove(key);
                    return Optional.empty();
                }
                return acknowledgement;
            }
        });
    }

    /** Called only under the parent CAS lock, before making the updated parent visible. */
    private void retainAwaitRelease(ExecutionRecord<Object, Object> current, ExecutionRecord<Object, Object> updated,
        String unitId, AwaitReleaseDisposition disposition, long nowEpochMs) {
        var key = new AwaitReleaseKey(current.tenantId(), current.executionId(), unitId);
        // Legitimate redrive can release the same unit again. Retain its first disposition without rejecting that CAS.
        if (!awaitReleaseAcknowledgements.containsKey(key)) {
            var acknowledgement = new AwaitUnitReleaseAcknowledgement(
                AwaitUnitReleaseAcknowledgement.CURRENT_SCHEMA_VERSION, current.tenantId(), current.executionId(), unitId,
                current.pipelineId(), current.contractVersion(), current.releaseVersion(), current.currentStepIndex(),
                updated.version(), disposition, nowEpochMs, current.ttlEpochS());
            awaitReleaseAcknowledgements.put(key, acknowledgement);
        }
    }

    private record AwaitReleaseKey(String tenantId, String executionId, String unitId) {
        private AwaitReleaseKey {
            Objects.requireNonNull(tenantId, "tenantId");
            Objects.requireNonNull(executionId, "executionId");
            Objects.requireNonNull(unitId, "unitId");
            if (tenantId.isBlank() || executionId.isBlank() || unitId.isBlank()) {
                throw new IllegalArgumentException("Await acknowledgement requires tenant, execution and unit identities");
            }
        }
    }

    private static ExecutionInputSnapshot normalizeExecutionInputPayload(Object inputPayload) {
        if (inputPayload instanceof ExecutionInputSnapshot snapshot) {
            return new ExecutionInputSnapshot(
                snapshot.shape(), copySnapshotPayload(snapshot.payload()), snapshot.pipelineContext(),
                snapshot.invocationPath());
        }
        return new ExecutionInputSnapshot(ExecutionInputShape.RAW, copySnapshotPayload(inputPayload));
    }

    private static Object copySnapshotPayload(Object payload) {
        if (payload instanceof List<?> list) {
            return list.stream().map(InMemoryExecutionStateStore::copySnapshotPayload).toList();
        }
        if (payload instanceof Map<?, ?> map) {
            Map<Object, Object> copy = new LinkedHashMap<>();
            map.forEach((key, value) -> copy.put(
                copySnapshotPayload(key), copySnapshotPayload(value)));
            return Collections.unmodifiableMap(copy);
        }
        return payload;
    }

    private static Object snapshotValue(Object inputPayload) {
        if (inputPayload instanceof ExecutionInputSnapshot snapshot) {
            return new ExecutionInputSnapshot(
                snapshot.shape(), copySnapshotPayload(snapshot.payload()), snapshot.pipelineContext(),
                snapshot.invocationPath());
        }
        return copySnapshotPayload(inputPayload);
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
        long nowEpochMs) {
        return Uni.createFrom().item(() -> {
            synchronized (lock) {
                String scopedId = scopedExecutionId(tenantId, executionId);
                ExecutionRecord<Object, Object> current = getActiveRecord(scopedId, nowEpochMs);
                if (current == null || current.version() != expectedVersion) {
                    return Optional.empty();
                }
                ExecutionRecord<Object, Object> updated = new ExecutionRecord<>(
                    current.tenantId(),
                    current.executionId(),
                    current.executionKey(),
                    current.pipelineId(),
                    current.contractVersion(),
                    current.releaseVersion(),
                    current.resultShape(),
                    ExecutionStatus.WAIT_RETRY,
                    current.version() + 1,
                    current.currentStepIndex(),
                    nextAttempt,
                    null,
                    0L,
                    nextDueEpochMs,
                    transitionKey,
                    current.inputPayload(),
                    current.awaitUnitId(),
                    null,
                    errorCode,
                    truncate(errorMessage),
                    current.createdAtEpochMs(),
                    nowEpochMs,
                    current.ttlEpochS(),
                    current.firstCircuitDeferredAtEpochMs(),
                    current.circuitDeferralCount(),
                    current.circuitIdentity(), current.redriveIntent(), current.failedStepIndex(),
                    current.failedCommandId(), current.redriveTargetCommandId(), current.redriveReason(), current.pagingState(),
                    current.awaitOccurrenceCause(), current.dispatchPin(), current.executedTransitions());
                executionsByScopedId.put(scopedId, updated);
                stepRetriesByScopedId.merge(scopedId, 1, Integer::sum);
                return Optional.of(updated);
            }
        });
    }

    @Override
    public Uni<Optional<ExecutionRecord<Object, Object>>> markRemoteOutcomeUnknown(
        String tenantId,
        String executionId,
        long expectedVersion,
        String transitionKey,
        String errorCode,
        String errorMessage,
        long nowEpochMs) {
        return Uni.createFrom().item(() -> {
            synchronized (lock) {
                String scopedId = scopedExecutionId(tenantId, executionId);
                ExecutionRecord<Object, Object> current = getActiveRecord(scopedId, nowEpochMs);
                if (current == null || current.version() != expectedVersion) {
                    return Optional.empty();
                }
                var updated = unknownRecord(current, transitionKey, errorCode, errorMessage, nowEpochMs);
                executionsByScopedId.put(scopedId, updated);
                return Optional.of(updated);
            }
        });
    }

    private static ExecutionRecord<Object, Object> unknownRecord(ExecutionRecord<Object, Object> current,
            String transitionKey, String errorCode, String errorMessage, long nowEpochMs) {
        return new ExecutionRecord<>(
            current.tenantId(),
            current.executionId(),
            current.executionKey(),
            current.pipelineId(),
            current.contractVersion(),
            current.releaseVersion(),
            current.resultShape(),
            ExecutionStatus.REMOTE_OUTCOME_UNKNOWN,
            current.version() + 1,
            current.currentStepIndex(),
            current.attempt(),
            null,
            0L,
            Long.MAX_VALUE,
            transitionKey,
            current.inputPayload(),
            current.awaitUnitId(),
            null,
            errorCode,
            truncate(errorMessage),
            current.createdAtEpochMs(),
            nowEpochMs,
            current.ttlEpochS(),
            current.firstCircuitDeferredAtEpochMs(),
            current.circuitDeferralCount(),
            current.circuitIdentity(), current.redriveIntent(), current.failedStepIndex(),
            current.failedCommandId(), current.redriveTargetCommandId(), current.redriveReason(), current.pagingState(),
            current.awaitOccurrenceCause(), current.dispatchPin(), current.executedTransitions());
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
        return Uni.createFrom().item(() -> {
            synchronized (lock) {
                String scopedId = scopedExecutionId(tenantId, executionId);
                ExecutionRecord<Object, Object> current = getActiveRecord(scopedId, nowEpochMs);
                if (current == null || current.version() != expectedVersion) {
                    return Optional.empty();
                }
                int adjustedExecutedTransitions = current.status() == ExecutionStatus.RUNNING
                    && "circuit_maintenance_hold".equals(reason)
                    && current.executedTransitions() > 0
                    ? current.executedTransitions() - 1
                    : current.executedTransitions();
                ExecutionRecord<Object, Object> updated = new ExecutionRecord<>(
                    current.tenantId(), current.executionId(), current.executionKey(), current.pipelineId(),
                    current.contractVersion(), current.releaseVersion(), current.resultShape(), ExecutionStatus.WAIT_RETRY,
                    current.version() + 1, current.currentStepIndex(), current.attempt(), null, 0L, nextDueEpochMs,
                    transitionKey, current.inputPayload(), current.awaitUnitId(), null, reason, truncate(errorMessage),
                    current.createdAtEpochMs(), nowEpochMs, current.ttlEpochS(), firstCircuitDeferredAtEpochMs,
                    circuitDeferralCount, circuitIdentity == null ? "" : circuitIdentity,
                    current.redriveIntent(), current.failedStepIndex(), current.failedCommandId(),
                    current.redriveTargetCommandId(), current.redriveReason(), current.pagingState(), current.awaitOccurrenceCause(), current.dispatchPin(),
                    adjustedExecutedTransitions);
                executionsByScopedId.put(scopedId, updated);
                return Optional.of(updated);
            }
        });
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
        long nowEpochMs) {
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
        long nowEpochMs) {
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
        long nowEpochMs) {
        if (finalStatus != ExecutionStatus.FAILED && finalStatus != ExecutionStatus.DLQ) {
            return Uni.createFrom().item(Optional.empty());
        }
        return Uni.createFrom().item(() -> {
            synchronized (lock) {
                String scopedId = scopedExecutionId(tenantId, executionId);
                ExecutionRecord<Object, Object> current = getActiveRecord(scopedId, nowEpochMs);
                if (current == null || current.version() != expectedVersion) {
                    return Optional.empty();
                }
                ExecutionRecord<Object, Object> updated = new ExecutionRecord<>(
                    current.tenantId(),
                    current.executionId(),
                    current.executionKey(),
                    current.pipelineId(),
                    current.contractVersion(),
                    current.releaseVersion(),
                    current.resultShape(),
                    finalStatus,
                    current.version() + 1,
                    current.currentStepIndex(),
                    current.attempt(),
                    null,
                    0L,
                    nowEpochMs,
                    transitionKey,
                    current.inputPayload(),
                    current.awaitUnitId(),
                    null,
                    errorCode,
                    truncate(errorMessage),
                    current.createdAtEpochMs(),
                    nowEpochMs,
                    current.ttlEpochS(),
                    current.firstCircuitDeferredAtEpochMs(),
                    current.circuitDeferralCount(),
                    current.circuitIdentity(),
                    ExecutionRedriveIntent.REPLAY,
                    failedStepIndex,
                    failedCommandId,
                    Optional.empty(),
                    Optional.empty(),
                    current.pagingState(), current.awaitOccurrenceCause(), current.dispatchPin(),
                    current.executedTransitions());
                if (current.status() == ExecutionStatus.WAITING_EXTERNAL
                    && current.awaitUnitId() != null && !current.awaitUnitId().isBlank()) {
                    retainAwaitRelease(current, updated, current.awaitUnitId(), AwaitReleaseDisposition.TERMINAL_FAILED, nowEpochMs);
                }
                executionsByScopedId.put(scopedId, updated);
                stepRetriesByScopedId.remove(scopedId);
                return Optional.of(updated);
            }
        });
    }

    @Override
    public Uni<Optional<ExecutionRecord<Object, Object>>> redriveTerminalExecution(
        String tenantId,
        String executionId,
        long expectedVersion,
        boolean allowFailed,
        String transitionKey,
        long nowEpochMs) {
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
        long nowEpochMs) {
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
        long nowEpochMs) {
        ExecutionRedriveIntent resolvedIntent = Objects.requireNonNull(intent, "intent must not be null");
        Optional<String> resolvedTarget = Optional.ofNullable(targetCommandId).orElseGet(Optional::empty);
        Optional<String> resolvedReason = Optional.ofNullable(reason).orElseGet(Optional::empty);
        boolean reissue = resolvedIntent == ExecutionRedriveIntent.REISSUE_COMMAND;
        if (reissue) {
            if (allowFailed) {
                throw new IllegalArgumentException("Command reissue does not accept allowFailed=true");
            }
            if (resolvedTarget.filter(value -> !value.isBlank()).isEmpty()) {
                throw new IllegalArgumentException("Command reissue requires targetCommandId");
            }
            if (resolvedReason.filter(value -> !value.isBlank()).isEmpty()) {
                throw new IllegalArgumentException("Command reissue requires a nonblank reason");
            }
        }
        Optional<String> retainedTarget = reissue ? resolvedTarget : Optional.empty();
        Optional<String> retainedReason = reissue ? resolvedReason : Optional.empty();
        return Uni.createFrom().item(() -> {
            synchronized (lock) {
                String scopedId = scopedExecutionId(tenantId, executionId);
                ExecutionRecord<Object, Object> current = getActiveRecord(scopedId, nowEpochMs);
                if (current == null
                    || current.version() != expectedVersion
                    || !redrivable(current.status(), allowFailed, resolvedIntent)) {
                    return Optional.empty();
                }
                Object redriveInput = current.inputPayload();
                if (reissue) {
                    if (!initialInputByScopedId.containsKey(scopedId)) {
                        throw new IllegalStateException(
                            "Command reissue requires the retained initial execution input: " + executionId);
                    }
                    redriveInput = snapshotValue(initialInputByScopedId.get(scopedId));
                }
                ExecutionRecord<Object, Object> updated = new ExecutionRecord<>(
                    current.tenantId(),
                    current.executionId(),
                    current.executionKey(),
                    current.pipelineId(),
                    current.contractVersion(),
                    current.releaseVersion(),
                    current.resultShape(),
                    ExecutionStatus.QUEUED,
                    current.version() + 1,
                    reissue ? 0 : current.currentStepIndex(),
                    current.attempt() + 1,
                    null,
                    0L,
                    nowEpochMs,
                    transitionKey,
                    redriveInput,
                    current.awaitUnitId(),
                    null,
                    null,
                    null,
                    current.createdAtEpochMs(),
                    nowEpochMs,
                    current.ttlEpochS(),
                    current.firstCircuitDeferredAtEpochMs(),
                    current.circuitDeferralCount(),
                    current.circuitIdentity(),
                    resolvedIntent,
                    current.failedStepIndex(),
                    current.failedCommandId(),
                    retainedTarget,
                    retainedReason,
                    current.pagingState(), reissue
                        ? Optional.of(reissueOccurrenceCause(current.tenantId(), current.executionId(), current.version() + 1,
                            retainedTarget.orElseThrow()))
                        : current.awaitOccurrenceCause(), current.dispatchPin(), current.executedTransitions());
                executionsByScopedId.put(scopedId, updated);
                stepRetriesByScopedId.remove(scopedId);
                return Optional.of(updated);
            }
        });
    }

    @Override
    public Uni<Optional<ExecutionRecord<Object, Object>>> cancelExecution(
        String tenantId,
        String executionId,
        long expectedVersion,
        String reason,
        long nowEpochMs) {
        String normalizedReason = reason == null || reason.isBlank() ? "operator" : reason.trim();
        return Uni.createFrom().item(() -> {
            synchronized (lock) {
                String scopedId = scopedExecutionId(tenantId, executionId);
                ExecutionRecord<Object, Object> current = getActiveRecord(scopedId, nowEpochMs);
                if (current == null
                    || current.version() != expectedVersion
                    || !cancellable(current.status())) {
                    return Optional.empty();
                }
                ExecutionRecord<Object, Object> updated = new ExecutionRecord<>(
                    current.tenantId(),
                    current.executionId(),
                    current.executionKey(),
                    current.pipelineId(),
                    current.contractVersion(),
                    current.releaseVersion(),
                    current.resultShape(),
                    ExecutionStatus.CANCELLED,
                    current.version() + 1,
                    current.currentStepIndex(),
                    current.attempt(),
                    null,
                    0L,
                    0L,
                    current.lastTransitionKey(),
                    current.inputPayload(),
                    current.awaitUnitId(),
                    null,
                    ExecutionStatus.CANCELLED.name(),
                    truncate(normalizedReason),
                    current.createdAtEpochMs(),
                    nowEpochMs,
                    current.ttlEpochS(),
                    current.firstCircuitDeferredAtEpochMs(),
                    current.circuitDeferralCount(),
                    current.circuitIdentity(),
                    current.redriveIntent(),
                    current.failedStepIndex(),
                    current.failedCommandId(),
                    current.redriveTargetCommandId(),
                    current.redriveReason(),
                    current.pagingState(),
                    current.awaitOccurrenceCause(),
                    current.dispatchPin(), current.executedTransitions());
                if (current.status() == ExecutionStatus.WAITING_EXTERNAL
                    && current.awaitUnitId() != null && !current.awaitUnitId().isBlank()) {
                    retainAwaitRelease(current, updated, current.awaitUnitId(),
                        AwaitReleaseDisposition.TERMINAL_FAILED, nowEpochMs);
                }
                executionsByScopedId.put(scopedId, updated);
                stepRetriesByScopedId.remove(scopedId);
                return Optional.of(updated);
            }
        });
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
        java.util.Set<String> excluded = excludedWaitRetryCircuitIdentities == null
            ? java.util.Set.of()
            : excludedWaitRetryCircuitIdentities;
        return Uni.createFrom().item(() -> {
            synchronized (lock) {
                List<ExecutionRecord<Object, Object>> due = new ArrayList<>();
                var iterator = executionsByScopedId.entrySet().iterator();
                while (iterator.hasNext()) {
                    var entry = iterator.next();
                    ExecutionRecord<Object, Object> record = entry.getValue();
                    if (isExpired(record, nowEpochMs)) {
                        iterator.remove();
                        initialInputByScopedId.remove(entry.getKey());
                        stepRetriesByScopedId.remove(entry.getKey());
                        executionIdByScopedKey.remove(scopedExecutionKey(record.tenantId(), record.executionKey()));
                        continue;
                    }
                    if (record.status().terminal()
                        || record.status() == ExecutionStatus.WAITING_EXTERNAL
                        || record.status() == ExecutionStatus.REMOTE_OUTCOME_UNKNOWN) {
                        continue;
                    }
                    if (record.status() == ExecutionStatus.WAIT_RETRY
                        && record.circuitIdentity() != null
                        && excluded.contains(record.circuitIdentity())) {
                        continue;
                    }
                    boolean dueNow = record.nextDueEpochMs() <= nowEpochMs;
                    boolean leaseFree = record.leaseOwner() == null || record.leaseExpiresEpochMs() <= nowEpochMs;
                    if (dueNow && leaseFree) {
                        due.add(record);
                    }
                }
                due.sort(Comparator.comparingLong(ExecutionRecord::nextDueEpochMs));
                if (limit <= 0) {
                    return List.of();
                }
                if (due.size() > limit) {
                    return List.copyOf(due.subList(0, limit));
                }
                return List.copyOf(due);
            }
        });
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
        return Uni.createFrom().item(() -> {
            synchronized (lock) {
                int activeLeased = 0;
                int expiredLease = 0;
                for (ExecutionRecord<Object, Object> record : executionsByScopedId.values()) {
                    if (isExpired(record, nowEpochMs) || record.status() != ExecutionStatus.RUNNING) {
                        continue;
                    }
                    if (normalizedTenant.isPresent() && !normalizedTenant.orElseThrow().equals(record.tenantId())) {
                        continue;
                    }
                    if (normalizedPipeline.isPresent() && !normalizedPipeline.orElseThrow().equals(record.pipelineId())) {
                        continue;
                    }
                    boolean liveLease = record.leaseOwner() != null
                        && !record.leaseOwner().isBlank()
                        && record.leaseExpiresEpochMs() > nowEpochMs;
                    if (liveLease) {
                        activeLeased++;
                    } else {
                        expiredLease++;
                    }
                }
                return new InFlightExecutionObservation(activeLeased, expiredLease);
            }
        });
    }

    private static boolean isExpired(ExecutionRecord<Object, Object> record, long nowEpochMs) {
        long ttl = record.ttlEpochS();
        if (ttl <= 0) {
            return false;
        }
        long nowEpochS = Instant.ofEpochMilli(nowEpochMs).getEpochSecond();
        return ttl <= nowEpochS;
    }

    private static boolean redrivable(
        ExecutionStatus status,
        boolean allowFailed,
        ExecutionRedriveIntent intent) {
        if (intent == ExecutionRedriveIntent.REISSUE_COMMAND) {
            return !allowFailed && status == ExecutionStatus.SUCCEEDED;
        }
        return status == ExecutionStatus.DLQ
            || (allowFailed && (status == ExecutionStatus.FAILED
                || status == ExecutionStatus.REMOTE_OUTCOME_UNKNOWN));
    }

    private static boolean cancellable(ExecutionStatus status) {
        return status == ExecutionStatus.QUEUED
            || status == ExecutionStatus.RUNNING
            || status == ExecutionStatus.WAITING_EXTERNAL
            || status == ExecutionStatus.WAIT_RETRY;
    }

    private ExecutionRecord<Object, Object> getActiveRecord(String scopedId, long nowEpochMs) {
        ExecutionRecord<Object, Object> current = executionsByScopedId.get(scopedId);
        if (current == null) {
            return null;
        }
        if (!isExpired(current, nowEpochMs)) {
            return current;
        }
        executionsByScopedId.remove(scopedId);
        initialInputByScopedId.remove(scopedId);
        stepRetriesByScopedId.remove(scopedId);
        executionIdByScopedKey.remove(scopedExecutionKey(current.tenantId(), current.executionKey()));
        return null;
    }

    @Override
    public Uni<Boolean> tryReserveWaitingExternalTransition(
        String tenantId,
        String executionId,
        int maxTransitions,
        long nowEpochMs) {
        if (maxTransitions <= 0) {
            return Uni.createFrom().item(Boolean.FALSE);
        }
        return Uni.createFrom().item(() -> {
            synchronized (lock) {
                String scopedId = scopedExecutionId(tenantId, executionId);
                ExecutionRecord<Object, Object> current = getActiveRecord(scopedId, nowEpochMs);
                if (current == null || current.status() != ExecutionStatus.WAITING_EXTERNAL) {
                    return Boolean.FALSE;
                }
                if (current.executedTransitions() >= maxTransitions) {
                    return Boolean.FALSE;
                }
                ExecutionRecord<Object, Object> updated = new ExecutionRecord<>(
                    current.tenantId(),
                    current.executionId(),
                    current.executionKey(),
                    current.pipelineId(),
                    current.contractVersion(),
                    current.releaseVersion(),
                    current.resultShape(),
                    current.status(),
                    current.version(),
                    current.currentStepIndex(),
                    current.attempt(),
                    current.leaseOwner(),
                    current.leaseExpiresEpochMs(),
                    current.nextDueEpochMs(),
                    current.lastTransitionKey(),
                    current.inputPayload(),
                    current.awaitUnitId(),
                    current.resultPayload(),
                    current.errorCode(),
                    current.errorMessage(),
                    current.createdAtEpochMs(),
                    nowEpochMs,
                    current.ttlEpochS(),
                    current.firstCircuitDeferredAtEpochMs(),
                    current.circuitDeferralCount(),
                    current.circuitIdentity(),
                    current.redriveIntent(),
                    current.failedStepIndex(),
                    current.failedCommandId(),
                    current.redriveTargetCommandId(),
                    current.redriveReason(),
                    current.pagingState(),
                    current.awaitOccurrenceCause(),
                    current.dispatchPin(),
                    current.executedTransitions() + 1);
                executionsByScopedId.put(scopedId, updated);
                return Boolean.TRUE;
            }
        });
    }

    @Override
    public Uni<Integer> nextStepRetryAttempt(String tenantId, String executionId) {
        return Uni.createFrom().item(() -> {
            synchronized (lock) {
                String scopedId = scopedExecutionId(tenantId, executionId);
                return stepRetriesByScopedId.getOrDefault(scopedId, 0) + 1;
            }
        });
    }

    private static boolean awaitOccurrenceMatches(
        ExecutionRecord<Object, Object> current, String unitId, int stepIndex) {
        if (unitId == null || unitId.isBlank()) return false;
        try {
            Optional<AwaitUnitOccurrence> occurrence = AwaitUnitOccurrence.fromUnitId(unitId);
            if (current.awaitOccurrenceCause().isEmpty()) return occurrence.isEmpty();
            if (occurrence.isEmpty()) return false;
            AwaitUnitOccurrence value = occurrence.orElseThrow();
            String identityScope = current.executionId() + current.pagingState()
                .map(page -> ":page:" + page.pageIndex()).orElse("");
            return value.matches(current.tenantId(), current.executionId(), value.stepId(), stepIndex)
                && value.identityScope().equals(identityScope)
                && value.occurrenceCause().equals(current.awaitOccurrenceCause().orElseThrow());
        } catch (IllegalArgumentException malformed) {
            return false;
        }
    }

    private static String reissueOccurrenceCause(String tenantId, String executionId, long admittedVersion,
        String targetCommandId) {
        String material = tenantId + "\u0000" + executionId + "\u0000" + admittedVersion + "\u0000" + targetCommandId;
        return "reissue-v" + admittedVersion + "-" + UUID.nameUUIDFromBytes(material.getBytes(StandardCharsets.UTF_8));
    }

    private static String scopedExecutionId(String tenantId, String executionId) {
        return compositeScopedKey("tenantId", tenantId, "executionId", executionId);
    }

    private static String scopedExecutionKey(String tenantId, String executionKey) {
        return compositeScopedKey("tenantId", tenantId, "executionKey", executionKey);
    }

    private static String compositeScopedKey(String leftName, String left, String rightName, String right) {
        String safeLeft = Objects.requireNonNull(left, leftName + " must not be null");
        String safeRight = Objects.requireNonNull(right, rightName + " must not be null");
        return safeLeft.length() + ":" + safeLeft + ":" + safeRight.length() + ":" + safeRight;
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
}
