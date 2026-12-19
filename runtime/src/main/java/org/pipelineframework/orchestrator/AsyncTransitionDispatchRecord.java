package org.pipelineframework.orchestrator;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalInt;

import org.pipelineframework.awaitable.admission.AwaitAdmissionReservation;

/**
 * Immutable pre-send dispatch record persisted before an asynchronous worker {@code Invoke(EVENT)}.
 *
 * <p>Its deterministic storage key omits {@code executionVersion} (matching {@link ForeignDispatchIntent})
 * so a reclaimed expired lease for the same unresolved {@code transitionKey} collides and fails closed
 * with {@link RemoteTransitionOutcomeUnknownException} rather than silently re-invoking the worker.
 */
public record AsyncTransitionDispatchRecord(
    String dispatchId,
    String tenantId,
    String executionId,
    String pipelineId,
    String contractVersion,
    String releaseVersion,
    long executionVersion,
    int stepIndex,
    int attempt,
    String transitionKey,
    String workerId,
    String entryId,
    long dispatchedAtEpochMs,
    long deadlineEpochMs,
    OptionalInt declaredWorkerMemoryMb,
    long requestPayloadBytes,
    Optional<AwaitAdmissionReservation> distributedReservation,
    boolean settled,
    Optional<Long> settledAtEpochMs
) {
    public AsyncTransitionDispatchRecord {
        dispatchId = requireNonBlank(dispatchId, "dispatchId");
        tenantId = requireNonBlank(tenantId, "tenantId");
        executionId = requireNonBlank(executionId, "executionId");
        pipelineId = requireNonBlank(pipelineId, "pipelineId");
        contractVersion = requireNonBlank(contractVersion, "contractVersion");
        releaseVersion = requireNonBlank(releaseVersion, "releaseVersion");
        if (executionVersion < 0L) {
            throw new IllegalArgumentException("executionVersion must be non-negative");
        }
        if (stepIndex < 0) {
            throw new IllegalArgumentException("stepIndex must be non-negative");
        }
        if (attempt < 0) {
            throw new IllegalArgumentException("attempt must be non-negative");
        }
        transitionKey = requireNonBlank(transitionKey, "transitionKey");
        workerId = requireNonBlank(workerId, "workerId");
        entryId = requireNonBlank(entryId, "entryId");
        if (dispatchedAtEpochMs < 0L) {
            throw new IllegalArgumentException("dispatchedAtEpochMs must be non-negative");
        }
        if (deadlineEpochMs <= dispatchedAtEpochMs) {
            throw new IllegalArgumentException("deadlineEpochMs must be greater than dispatchedAtEpochMs");
        }
        declaredWorkerMemoryMb = Objects.requireNonNull(declaredWorkerMemoryMb, "declaredWorkerMemoryMb");
        if (requestPayloadBytes < 0L) {
            throw new IllegalArgumentException("requestPayloadBytes must be non-negative");
        }
        distributedReservation = Objects.requireNonNull(distributedReservation, "distributedReservation");
        settledAtEpochMs = Objects.requireNonNull(settledAtEpochMs, "settledAtEpochMs");
    }

    /**
     * Deterministic pre-send fence key omitting {@code executionVersion} to prevent silent duplicate
     * worker invocations after lease expiry.
     */
    public String storageKey() {
        return storageKeyFor(tenantId, executionId, transitionKey);
    }

    public static String storageKeyFor(String tenantId, String executionId, String transitionKey) {
        String canonical = requireNonBlank(tenantId, "tenantId") + "\n"
            + requireNonBlank(executionId, "executionId") + "\n"
            + requireNonBlank(transitionKey, "transitionKey");
        try {
            byte[] digest = MessageDigest.getInstance("SHA-256")
                .digest(canonical.getBytes(StandardCharsets.UTF_8));
            return "async-dispatch:v1:" + HexFormat.of().formatHex(digest);
        } catch (NoSuchAlgorithmException impossible) {
            throw new IllegalStateException("SHA-256 unavailable", impossible);
        }
    }

    /**
     * Computes Coordinator-measured elapsed wall milliseconds clamped to the hard dispatch deadline window.
     */
    public long boundedWorkerWallMs(long observedAtEpochMs) {
        long maxWindowMs = Math.max(0L, deadlineEpochMs - dispatchedAtEpochMs);
        long elapsedMs = Math.max(0L, observedAtEpochMs - dispatchedAtEpochMs);
        return Math.min(elapsedMs, maxWindowMs);
    }

    public AsyncTransitionDispatchRecord markSettled(long settledAt) {
        return new AsyncTransitionDispatchRecord(
            dispatchId, tenantId, executionId, pipelineId, contractVersion, releaseVersion,
            executionVersion, stepIndex, attempt, transitionKey, workerId, entryId,
            dispatchedAtEpochMs, deadlineEpochMs, declaredWorkerMemoryMb, requestPayloadBytes,
            distributedReservation, true, Optional.of(settledAt));
    }

    private static String requireNonBlank(String value, String name) {
        if (Objects.requireNonNull(value, name + " must not be null").isBlank()) {
            throw new IllegalArgumentException(name + " must not be blank");
        }
        return value;
    }
}
