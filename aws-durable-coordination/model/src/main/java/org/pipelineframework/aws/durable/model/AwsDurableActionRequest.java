package org.pipelineframework.aws.durable.model;

import java.util.Objects;
import java.util.Optional;
import org.pipelineframework.awaitable.AwaitInteractionCursor;

public record AwsDurableActionRequest(
    AwsDurableOperation operation,
    String tenantId,
    Optional<String> executionId,
    Optional<String> idempotencyKey,
    Optional<String> pipelineId,
    Optional<String> contractVersion,
    Optional<String> releaseVersion,
    Optional<String> inputJson,
    Optional<AwsDurableAwaitIdentity> awaitIdentity,
    Optional<String> providerExecutionName,
    Optional<String> providerExecutionArn,
    Optional<String> providerCallbackId,
    Optional<Long> expectedVersion,
    Optional<String> reason,
    long generation,
    Optional<AwaitInteractionCursor> awaitSelectionCursor,
    Optional<org.pipelineframework.awaitable.AwaitCompletionCursor> completionCursor,
    Optional<Integer> completionPageLimit
) {
    public AwsDurableActionRequest(
        AwsDurableOperation operation, String tenantId, Optional<String> executionId, Optional<String> idempotencyKey,
        Optional<String> pipelineId, Optional<String> contractVersion, Optional<String> releaseVersion,
        Optional<String> inputJson, Optional<AwsDurableAwaitIdentity> awaitIdentity,
        Optional<String> providerExecutionName, Optional<String> providerExecutionArn, Optional<String> providerCallbackId,
        Optional<Long> expectedVersion, Optional<String> reason, long generation,
        Optional<AwaitInteractionCursor> awaitSelectionCursor) {
        this(operation, tenantId, executionId, idempotencyKey, pipelineId, contractVersion, releaseVersion, inputJson,
            awaitIdentity, providerExecutionName, providerExecutionArn, providerCallbackId, expectedVersion, reason,
            generation, awaitSelectionCursor, Optional.empty(), Optional.empty());
    }

    public AwsDurableActionRequest(
        AwsDurableOperation operation, String tenantId, Optional<String> executionId, Optional<String> idempotencyKey,
        Optional<String> pipelineId, Optional<String> contractVersion, Optional<String> releaseVersion,
        Optional<String> inputJson, Optional<AwsDurableAwaitIdentity> awaitIdentity,
        Optional<String> providerExecutionName, Optional<String> providerExecutionArn, Optional<String> providerCallbackId,
        Optional<Long> expectedVersion, Optional<String> reason, long generation) {
        this(operation, tenantId, executionId, idempotencyKey, pipelineId, contractVersion, releaseVersion, inputJson,
            awaitIdentity, providerExecutionName, providerExecutionArn, providerCallbackId, expectedVersion, reason,
            generation, Optional.empty());
    }

    public AwsDurableActionRequest withAwaitSelectionCursor(Optional<AwaitInteractionCursor> cursor) {
        return new AwsDurableActionRequest(operation, tenantId, executionId, idempotencyKey, pipelineId, contractVersion,
            releaseVersion, inputJson, awaitIdentity, providerExecutionName, providerExecutionArn, providerCallbackId,
            expectedVersion, reason, generation, cursor, completionCursor, completionPageLimit);
    }

    public AwsDurableActionRequest withCompletionSelection(
        int limit, Optional<org.pipelineframework.awaitable.AwaitCompletionCursor> cursor) {
        return new AwsDurableActionRequest(operation, tenantId, executionId, idempotencyKey, pipelineId, contractVersion,
            releaseVersion, inputJson, awaitIdentity, providerExecutionName, providerExecutionArn, providerCallbackId,
            expectedVersion, reason, generation, awaitSelectionCursor, cursor, Optional.of(limit));
    }

    public static AwsDurableActionRequest completionQuery(String tenantId, int limit,
        Optional<org.pipelineframework.awaitable.AwaitCompletionCursor> cursor) {
        return new AwsDurableActionRequest(AwsDurableOperation.QUERY_AWAIT_COMPLETIONS, tenantId,
            Optional.empty(), Optional.empty(), Optional.empty(), Optional.empty(), Optional.empty(), Optional.empty(),
            Optional.empty(), Optional.empty(), Optional.empty(), Optional.empty(), Optional.empty(), Optional.empty(), 1)
            .withCompletionSelection(limit, cursor);
    }

    public static AwsDurableActionRequest completionObservation(AwsDurableAwaitIdentity identity) {
        var base = awaitCheckpoint(identity);
        return new AwsDurableActionRequest(AwsDurableOperation.READ_AWAIT_COMPLETION, base.tenantId(), base.executionId(),
            base.idempotencyKey(), base.pipelineId(), base.contractVersion(), base.releaseVersion(), base.inputJson(),
            base.awaitIdentity(), base.providerExecutionName(), base.providerExecutionArn(), base.providerCallbackId(),
            base.expectedVersion(), base.reason(), base.generation());
    }

    public static AwsDurableActionRequest awaitResumed(AwsDurableAwaitIdentity identity,
        AwsDurableDriverCheckpoint checkpoint, String providerExecutionArn) {
        Objects.requireNonNull(identity, "identity");
        var base = forExecution(AwsDurableOperation.RECORD_AWAIT_RESUMED, checkpoint);
        return new AwsDurableActionRequest(AwsDurableOperation.RECORD_AWAIT_RESUMED,
            base.tenantId(), base.executionId(), base.idempotencyKey(), base.pipelineId(),
            base.contractVersion(), base.releaseVersion(), Optional.empty(), Optional.of(identity), Optional.empty(),
            Optional.of(providerExecutionArn), Optional.empty(), Optional.empty(), Optional.empty(), base.generation());
    }

    public AwsDurableActionRequest {
        completionCursor = Objects.requireNonNull(completionCursor, "completionCursor");
        completionPageLimit = Objects.requireNonNull(completionPageLimit, "completionPageLimit");
        completionPageLimit.ifPresent(value -> {
            if (value < 1 || value > 100) throw new IllegalArgumentException("Completion page limit must be between 1 and 100");
        });
        awaitSelectionCursor = Objects.requireNonNull(awaitSelectionCursor, "awaitSelectionCursor");
        operation = Objects.requireNonNull(operation, "operation");
        tenantId = AwsDurableValidation.required(tenantId, "tenantId");
        if (completionCursor.isPresent()) completionCursor.orElseThrow().requireScope(tenantId);
        executionId = AwsDurableValidation.optional(executionId, "executionId");
        idempotencyKey = AwsDurableValidation.optional(idempotencyKey, "idempotencyKey");
        pipelineId = AwsDurableValidation.optional(pipelineId, "pipelineId");
        contractVersion = AwsDurableValidation.optional(contractVersion, "contractVersion");
        releaseVersion = AwsDurableValidation.optional(releaseVersion, "releaseVersion");
        inputJson = AwsDurableValidation.optional(inputJson, "inputJson");
        awaitIdentity = Objects.requireNonNull(awaitIdentity, "awaitIdentity");
        providerExecutionName = AwsDurableValidation.optional(providerExecutionName, "providerExecutionName");
        providerExecutionArn = AwsDurableValidation.optional(providerExecutionArn, "providerExecutionArn");
        providerCallbackId = AwsDurableValidation.optional(providerCallbackId, "providerCallbackId");
        expectedVersion = Objects.requireNonNull(expectedVersion, "expectedVersion");
        reason = AwsDurableValidation.optional(reason, "reason");
        if (generation < 1) {
            throw new IllegalArgumentException("generation must be positive");
        }
    }

    public static AwsDurableActionRequest submit(AwsDurableExecutionInput input) {
        return new AwsDurableActionRequest(
            AwsDurableOperation.SUBMIT,
            input.tenantId(),
            Optional.empty(),
            Optional.of(input.idempotencyKey()),
            Optional.of(input.pipelineId()),
            Optional.of(input.contractVersion()),
            Optional.of(input.releaseVersion()),
            Optional.of(input.inputJson()),
            Optional.empty(),
            Optional.empty(),
            Optional.empty(),
            Optional.empty(),
            Optional.empty(),
            Optional.empty(),
            input.generation());
    }

    /** Observes admission for a client key within its exact original Release without submitting work. */
    public static AwsDurableActionRequest executionAdmission(
        String tenantId, String idempotencyKey, String pipelineId, String contractVersion, String releaseVersion) {
        return new AwsDurableActionRequest(AwsDurableOperation.READ_EXECUTION_ADMISSION, tenantId,
            Optional.empty(), Optional.of(AwsDurableValidation.required(idempotencyKey, "idempotencyKey")),
            Optional.of(AwsDurableValidation.required(pipelineId, "pipelineId")),
            Optional.of(AwsDurableValidation.required(contractVersion, "contractVersion")),
            Optional.of(AwsDurableValidation.required(releaseVersion, "releaseVersion")),
            Optional.empty(), Optional.empty(), Optional.empty(), Optional.empty(), Optional.empty(),
            Optional.empty(), Optional.empty(), 1);
    }

    public static AwsDurableActionRequest status(AwsDurableDriverCheckpoint checkpoint) {
        return forExecution(AwsDurableOperation.STATUS, checkpoint);
    }

    /** Reads the current locator using only semantic identity; the request generation is unused. */
    public static AwsDurableActionRequest currentExecutionLocator(AwsDurableExecutionCheckpoint checkpoint) {
        return forExecution(AwsDurableOperation.READ_CURRENT_EXECUTION_LOCATOR,
            new AwsDurableDriverCheckpoint(checkpoint, 1));
    }

    public static AwsDurableActionRequest readAwaitInteraction(AwsDurableExecutionCheckpoint checkpoint,
        AwsDurableAwaitIdentity identity) {
        return forAwaitInteraction(AwsDurableOperation.READ_AWAIT_INTERACTION, checkpoint, identity, Optional.empty());
    }

    /** The JSON command is admitted only through the explicit human completion operation. */
    public static AwsDurableActionRequest completeHumanAwait(AwsDurableExecutionCheckpoint checkpoint,
        AwsDurableAwaitIdentity identity, String commandJson) {
        return forAwaitInteraction(AwsDurableOperation.COMPLETE_HUMAN_AWAIT, checkpoint, identity,
            Optional.of(AwsDurableValidation.required(commandJson, "commandJson")));
    }

    private static AwsDurableActionRequest forAwaitInteraction(AwsDurableOperation operation,
        AwsDurableExecutionCheckpoint checkpoint, AwsDurableAwaitIdentity identity, Optional<String> input) {
        if (!checkpoint.tenantId().equals(identity.tenantId()) || !checkpoint.executionId().equals(identity.executionId())) {
            throw new IllegalArgumentException("Await identity differs from execution pin");
        }
        var base = forExecution(operation, new AwsDurableDriverCheckpoint(checkpoint, identity.generation()));
        return new AwsDurableActionRequest(operation, base.tenantId(), base.executionId(), Optional.empty(),
            base.pipelineId(), base.contractVersion(), base.releaseVersion(), input, Optional.of(identity),
            Optional.empty(), Optional.empty(), Optional.empty(), Optional.empty(), Optional.empty(), base.generation());
    }

    /** Carries the existing canonical item-continuation command unchanged as JSON. */
    public static AwsDurableActionRequest itemContinuation(AwsDurableExecutionCheckpoint checkpoint, String commandJson) {
        return new AwsDurableActionRequest(AwsDurableOperation.PROCESS_AWAIT_CONTINUATION, checkpoint.tenantId(),
            Optional.of(checkpoint.executionId()), Optional.empty(), Optional.of(checkpoint.pipelineId()),
            Optional.of(checkpoint.contractVersion()), Optional.of(checkpoint.releaseVersion()), Optional.of(commandJson),
            Optional.empty(), Optional.empty(), Optional.empty(), Optional.empty(), Optional.empty(), Optional.empty(), 1);
    }

    public static AwsDurableActionRequest registerAdmission(AwsDurableExecutionInput input, String name, String arn) {
        return new AwsDurableActionRequest(AwsDurableOperation.REGISTER_EXECUTION, input.tenantId(),
            input.resumeExecutionId(), Optional.of(input.idempotencyKey()), Optional.of(input.pipelineId()),
            Optional.of(input.contractVersion()), Optional.of(input.releaseVersion()), Optional.empty(), Optional.empty(),
            Optional.of(name), Optional.of(arn), Optional.empty(), Optional.empty(), Optional.empty(), input.generation());
    }

    public static AwsDurableActionRequest registerExecution(AwsDurableDriverCheckpoint checkpoint, String name, String arn) {
        var base = forExecution(AwsDurableOperation.REGISTER_EXECUTION, checkpoint);
        return new AwsDurableActionRequest(base.operation(), base.tenantId(), base.executionId(), base.idempotencyKey(),
            base.pipelineId(), base.contractVersion(), base.releaseVersion(), base.inputJson(), base.awaitIdentity(),
            Optional.of(name), Optional.of(arn), base.providerCallbackId(), base.expectedVersion(), base.reason(), base.generation());
    }

    public static AwsDurableActionRequest result(AwsDurableDriverCheckpoint checkpoint) {
        return forExecution(AwsDurableOperation.RESULT, checkpoint);
    }

    public static AwsDurableActionRequest redrive(
        AwsDurableDriverCheckpoint checkpoint,
        long expectedVersion,
        String reason
    ) {
        if (expectedVersion < 0) {
            throw new IllegalArgumentException("expectedVersion must be non-negative");
        }
        AwsDurableActionRequest base = forExecution(AwsDurableOperation.REDRIVE, checkpoint);
        return new AwsDurableActionRequest(
            base.operation(), base.tenantId(), base.executionId(), base.idempotencyKey(), base.pipelineId(),
            base.contractVersion(), base.releaseVersion(), base.inputJson(), base.awaitIdentity(),
            base.providerExecutionName(), base.providerExecutionArn(), base.providerCallbackId(),
            Optional.of(expectedVersion), Optional.of(AwsDurableValidation.required(reason, "reason")), base.generation());
    }

    public static AwsDurableActionRequest cancel(
        AwsDurableExecutionCheckpoint pin,
        long expectedVersion,
        String reason
    ) {
        Objects.requireNonNull(pin, "pin");
        if (expectedVersion < 0) {
            throw new IllegalArgumentException("expectedVersion must be non-negative");
        }
        return new AwsDurableActionRequest(
            AwsDurableOperation.CANCEL,
            pin.tenantId(),
            Optional.of(pin.executionId()),
            Optional.empty(),
            Optional.of(pin.pipelineId()),
            Optional.of(pin.contractVersion()),
            Optional.of(pin.releaseVersion()),
            Optional.empty(),
            Optional.empty(),
            Optional.empty(),
            Optional.empty(),
            Optional.empty(),
            Optional.of(expectedVersion),
            Optional.of(AwsDurableValidation.required(reason, "reason")),
            1);
    }

    /** Explicitly places or renews a bounded proactive maintenance hold for a tenant scope or circuit identity. */
    public static AwsDurableActionRequest placeMaintenanceHold(
        String tenantId,
        Optional<String> pipelineId,
        String requestJson
    ) {
        return new AwsDurableActionRequest(
            AwsDurableOperation.PLACE_MAINTENANCE_HOLD,
            tenantId,
            Optional.empty(),
            Optional.empty(),
            AwsDurableValidation.optional(pipelineId, "pipelineId"),
            Optional.empty(),
            Optional.empty(),
            Optional.of(AwsDurableValidation.required(requestJson, "requestJson")),
            Optional.empty(),
            Optional.empty(),
            Optional.empty(),
            Optional.empty(),
            Optional.empty(),
            Optional.empty(),
            1);
    }

    /** Explicitly releases a proactive maintenance hold for a tenant scope or circuit identity. */
    public static AwsDurableActionRequest releaseMaintenanceHold(
        String tenantId,
        Optional<String> pipelineId,
        Optional<String> requestJson
    ) {
        return new AwsDurableActionRequest(
            AwsDurableOperation.RELEASE_MAINTENANCE_HOLD,
            tenantId,
            Optional.empty(),
            Optional.empty(),
            AwsDurableValidation.optional(pipelineId, "pipelineId"),
            Optional.empty(),
            Optional.empty(),
            AwsDurableValidation.optional(requestJson, "requestJson"),
            Optional.empty(),
            Optional.empty(),
            Optional.empty(),
            Optional.empty(),
            Optional.empty(),
            Optional.empty(),
            1);
    }

    /** Observes authoritative proactive maintenance hold state and drain readiness. */
    public static AwsDurableActionRequest readMaintenanceHold(
        String tenantId,
        Optional<String> pipelineId,
        Optional<String> requestJson
    ) {
        return new AwsDurableActionRequest(
            AwsDurableOperation.READ_MAINTENANCE_HOLD,
            tenantId,
            Optional.empty(),
            Optional.empty(),
            AwsDurableValidation.optional(pipelineId, "pipelineId"),
            Optional.empty(),
            Optional.empty(),
            AwsDurableValidation.optional(requestJson, "requestJson"),
            Optional.empty(),
            Optional.empty(),
            Optional.empty(),
            Optional.empty(),
            Optional.empty(),
            Optional.empty(),
            1);
    }

    public static AwsDurableActionRequest sweep(AwsDurableDriverCheckpoint checkpoint) {
        return forExecution(AwsDurableOperation.SWEEP, checkpoint);
    }

    public static AwsDurableActionRequest pendingAwait(AwsDurableDriverCheckpoint checkpoint) {
        return forExecution(AwsDurableOperation.QUERY_PENDING_AWAIT, checkpoint);
    }

    public static AwsDurableActionRequest awaitCheckpoint(AwsDurableAwaitIdentity identity) {
        return new AwsDurableActionRequest(
            AwsDurableOperation.READ_AWAIT_CHECKPOINT,
            identity.tenantId(),
            Optional.of(identity.executionId()),
            Optional.empty(),
            Optional.empty(),
            Optional.empty(),
            Optional.empty(),
            Optional.empty(),
            Optional.of(identity),
            Optional.empty(),
            Optional.empty(),
            Optional.empty(),
            Optional.empty(),
            Optional.empty(),
            identity.generation());
    }

    public static AwsDurableActionRequest executionAwaits(AwsDurableDriverCheckpoint checkpoint) {
        return forExecution(AwsDurableOperation.READ_EXECUTION_AWAITS, checkpoint);
    }

    public static AwsDurableActionRequest bind(
        AwsDurableAwaitIdentity awaitIdentity,
        String providerExecutionName,
        String providerExecutionArn,
        String providerCallbackId
    ) {
        return new AwsDurableActionRequest(
            AwsDurableOperation.BIND_CALLBACK,
            awaitIdentity.tenantId(),
            Optional.of(awaitIdentity.executionId()),
            Optional.empty(),
            Optional.empty(),
            Optional.empty(),
            Optional.empty(),
            Optional.empty(),
            Optional.of(awaitIdentity),
            Optional.of(AwsDurableValidation.required(providerExecutionName, "providerExecutionName")),
            Optional.of(AwsDurableValidation.required(providerExecutionArn, "providerExecutionArn")),
            Optional.of(AwsDurableValidation.required(providerCallbackId, "providerCallbackId")),
            Optional.empty(),
            Optional.empty(),
            awaitIdentity.generation());
    }

    public static AwsDurableActionRequest register(
        AwsDurableDriverCheckpoint checkpoint,
        String providerExecutionName,
        String providerExecutionArn,
        String providerCallbackId
    ) {
        AwsDurableActionRequest base = forExecution(AwsDurableOperation.REGISTER_CALLBACK, checkpoint);
        return new AwsDurableActionRequest(
            base.operation(), base.tenantId(), base.executionId(), base.idempotencyKey(), base.pipelineId(),
            base.contractVersion(), base.releaseVersion(), base.inputJson(), base.awaitIdentity(),
            Optional.of(AwsDurableValidation.required(providerExecutionName, "providerExecutionName")),
            Optional.of(AwsDurableValidation.required(providerExecutionArn, "providerExecutionArn")),
            Optional.of(AwsDurableValidation.required(providerCallbackId, "providerCallbackId")),
            base.expectedVersion(), base.reason(), base.generation());
    }

    public static AwsDurableActionRequest register(
        AwsDurableDriverCheckpoint checkpoint, AwsDurableAwaitIdentity identity,
        String providerExecutionName, String providerExecutionArn, String providerCallbackId) {
        AwsDurableActionRequest base = register(checkpoint, providerExecutionName, providerExecutionArn, providerCallbackId);
        return new AwsDurableActionRequest(base.operation(), base.tenantId(), base.executionId(), base.idempotencyKey(),
            base.pipelineId(), base.contractVersion(), base.releaseVersion(), base.inputJson(), Optional.of(identity),
            base.providerExecutionName(), base.providerExecutionArn(), base.providerCallbackId(),
            base.expectedVersion(), base.reason(), base.generation());
    }

    private static AwsDurableActionRequest forExecution(AwsDurableOperation operation, AwsDurableDriverCheckpoint checkpoint) {
        return new AwsDurableActionRequest(
            operation,
            checkpoint.tenantId(),
            Optional.of(checkpoint.executionId()),
            Optional.empty(),
            Optional.of(checkpoint.pipelineId()),
            Optional.of(checkpoint.contractVersion()),
            Optional.of(checkpoint.releaseVersion()),
            Optional.empty(),
            Optional.empty(),
            Optional.empty(),
            Optional.empty(),
            Optional.empty(),
            Optional.empty(),
            Optional.empty(),
            checkpoint.generation());
    }
}
