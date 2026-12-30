package org.pipelineframework.invocation;

import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Clock;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import jakarta.annotation.PreDestroy;

import io.smallrye.mutiny.Uni;
import io.smallrye.mutiny.infrastructure.Infrastructure;
import org.pipelineframework.config.PipelineResilienceConfig;
import org.pipelineframework.runtime.core.resilience.CircuitIdentity;
import org.pipelineframework.runtime.core.resilience.CircuitOutcome;
import org.pipelineframework.runtime.core.resilience.CircuitPolicy;
import org.pipelineframework.runtime.core.resilience.SharedCircuitHold;
import org.pipelineframework.runtime.core.resilience.SharedCircuitHoldConflictException;
import org.pipelineframework.runtime.core.resilience.SharedCircuitHoldRequest;
import org.pipelineframework.runtime.core.resilience.SharedCircuitProbe;
import org.pipelineframework.runtime.core.resilience.SharedCircuitProbeDecision;
import org.pipelineframework.runtime.core.resilience.SharedCircuitSnapshot;
import org.pipelineframework.runtime.core.resilience.SharedCircuitStateStore;
import org.pipelineframework.runtime.core.resilience.SharedCircuitStatus;
import software.amazon.awssdk.http.urlconnection.UrlConnectionHttpClient;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.dynamodb.DynamoDbClient;
import software.amazon.awssdk.services.dynamodb.model.AttributeValue;
import software.amazon.awssdk.services.dynamodb.model.ConditionalCheckFailedException;
import software.amazon.awssdk.services.dynamodb.model.ConditionCheck;
import software.amazon.awssdk.services.dynamodb.model.Delete;
import software.amazon.awssdk.services.dynamodb.model.GetItemRequest;
import software.amazon.awssdk.services.dynamodb.model.Put;
import software.amazon.awssdk.services.dynamodb.model.PutItemRequest;
import software.amazon.awssdk.services.dynamodb.model.TransactWriteItem;
import software.amazon.awssdk.services.dynamodb.model.TransactWriteItemsRequest;
import software.amazon.awssdk.services.dynamodb.model.TransactionCanceledException;

/**
 * Single-region DynamoDB authority for SHARED_DEPENDENCY circuits.
 *
 * <p>State writes are immutable in-process records replaced with a conditional {@code PutItem};
 * this deliberately avoids update/upsert expressions. Dynamo TTL attributes are cleanup only:
 * every lease condition checks its logical expiry.</p>
 */
final class DynamoSharedCircuitStateStore implements SharedCircuitStateStore, SharedCircuitStoreReadiness {
    private static final String PK = "PK";
    private static final String SK = "SK";
    private static final String STATE_SK = "STATE";
    private static final String POLICY = "policy";
    private static final String STATUS = "status";
    private static final String EPOCH = "epoch";
    private static final String VERSION = "version";
    private static final String OPEN_UNTIL = "open_until_ms";
    private static final String BUCKETS = "failure_buckets";
    private static final String HOLD_ID = "hold_id";
    private static final String HOLD_OWNER = "hold_owner";
    private static final String HOLD_REASON = "hold_reason";
    private static final String HELD_AT = "held_at_ms";
    private static final String HOLD_EXPIRES = "hold_expires_ms";
    private static final String HOLD_MAX_EXPIRES = "hold_max_expires_ms";
    private static final String LEASE_TOKEN = "lease_token";
    private static final String LEASE_EXPIRES = "lease_expires_ms";
    private static final String LEASE_OWNER = "lease_owner";
    private static final String TTL = "ttl_epoch_s";
    private static final int BUCKET_COUNT = 60;
    private static final int MAX_CAS_RETRIES = 8;

    private final PipelineResilienceConfig.SharedConfig config;
    private final Clock clock;
    private volatile DynamoDbClient client;

    DynamoSharedCircuitStateStore(PipelineResilienceConfig.SharedConfig config, Clock clock) {
        this.config = Objects.requireNonNull(config, "config must not be null");
        this.clock = Objects.requireNonNull(clock, "clock must not be null");
    }

    DynamoSharedCircuitStateStore(DynamoDbClient client, PipelineResilienceConfig.SharedConfig config, Clock clock) {
        this(config, clock);
        this.client = Objects.requireNonNull(client, "client must not be null");
    }

    @Override
    public boolean isSharedCircuitStoreConfigured() {
        return config.dynamoTable().map(String::trim).filter(value -> !value.isEmpty()).isPresent();
    }

    @Override
    public CompletionStage<SharedCircuitSnapshot> read(CircuitIdentity identity, CircuitPolicy policy) {
        return read(identity, policy, clock.instant());
    }

    @Override
    public CompletionStage<SharedCircuitSnapshot> read(
        CircuitIdentity identity,
        CircuitPolicy policy,
        Instant now
    ) {
        Objects.requireNonNull(identity, "identity must not be null");
        Objects.requireNonNull(policy, "policy must not be null");
        Objects.requireNonNull(now, "now must not be null");
        return blocking(() -> readState(identity, policy, now).snapshot());
    }

    @Override
    public CompletionStage<SharedCircuitSnapshot> readState(CircuitIdentity identity, Instant now) {
        Objects.requireNonNull(identity, "identity must not be null");
        Objects.requireNonNull(now, "now must not be null");
        return blocking(() -> readRawStateReconcilingExpiry(identity, now).snapshot());
    }

    @Override
    public CompletionStage<SharedCircuitSnapshot> placeMaintenanceHold(
        CircuitIdentity identity,
        SharedCircuitHoldRequest request,
        Instant now
    ) {
        Objects.requireNonNull(identity, "identity must not be null");
        Objects.requireNonNull(request, "request must not be null");
        Objects.requireNonNull(now, "now must not be null");
        return blocking(() -> placeHoldBlocking(identity, request, now));
    }

    @Override
    public CompletionStage<SharedCircuitSnapshot> releaseMaintenanceHold(
        CircuitIdentity identity,
        Optional<String> expectedHoldId,
        Instant now
    ) {
        Objects.requireNonNull(identity, "identity must not be null");
        Objects.requireNonNull(expectedHoldId, "expectedHoldId must not be null");
        Optional<String> normalizedExpected;
        if (expectedHoldId.isPresent()) {
            String trimmed = expectedHoldId.orElseThrow().trim();
            if (trimmed.isEmpty()) {
                return CompletableFuture.failedFuture(
                    new IllegalArgumentException("expectedHoldId must not be blank when present"));
            }
            normalizedExpected = Optional.of(trimmed);
        } else {
            normalizedExpected = Optional.empty();
        }
        Objects.requireNonNull(now, "now must not be null");
        return blocking(() -> releaseHoldBlocking(identity, normalizedExpected, now));
    }

    @Override
    public CompletionStage<SharedCircuitSnapshot> recordHealthFailures(
        CircuitIdentity identity,
        CircuitPolicy policy,
        int failures,
        Instant observedAt
    ) {
        if (failures < 1) {
            return read(identity, policy, observedAt);
        }
        return blocking(() -> recordFailures(identity, policy, failures, observedAt));
    }

    @Override
    public CompletionStage<SharedCircuitProbeDecision> acquireHalfOpenProbe(
        CircuitIdentity identity,
        CircuitPolicy policy,
        String owner,
        Instant now
    ) {
        return blocking(() -> acquireProbe(identity, policy, owner, now));
    }

    @Override
    public CompletionStage<Void> completeProbe(
        CircuitIdentity identity,
        CircuitPolicy policy,
        SharedCircuitProbe probe,
        CircuitOutcome outcome,
        Instant completedAt
    ) {
        return blockingVoid(() -> completeProbeBlocking(identity, policy, probe, outcome, completedAt));
    }

    private SharedCircuitSnapshot placeHoldBlocking(
        CircuitIdentity identity,
        SharedCircuitHoldRequest request,
        Instant now
    ) {
        Instant floorMillis = now.truncatedTo(ChronoUnit.MILLIS);
        for (int retry = 0; retry < MAX_CAS_RETRIES; retry++) {
            Instant clockNow = clock.instant().truncatedTo(ChronoUnit.MILLIS);
            Instant attemptNow = clockNow.isAfter(floorMillis) ? clockNow : floorMillis;
            StateRecord current = readRawStateReconcilingExpiry(identity, attemptNow);
            Instant expiresAt = attemptNow.plus(request.ttl()).truncatedTo(ChronoUnit.MILLIS);
            if (!expiresAt.isAfter(attemptNow)) {
                expiresAt = attemptNow.plusMillis(1L);
            }
            boolean freshHold = current.snapshot.status() != SharedCircuitStatus.HELD;
            StateRecord updated;
            if (!freshHold) {
                SharedCircuitHold active = current.snapshot.hold().orElseThrow();
                if (!active.holdId().equals(request.holdId())) {
                    throw new SharedCircuitHoldConflictException(
                        "Circuit '" + identity.value() + "' is already under maintenance hold '" + active.holdId() + "'");
                }
                Instant renewedExpiry = expiresAt.isAfter(active.expiresAt()) ? expiresAt : active.expiresAt();
                Optional<Instant> requestedCeiling = request.maxCumulativeDuration()
                    .map(limit -> active.heldAt().plus(limit).truncatedTo(ChronoUnit.MILLIS));
                Optional<Instant> effectiveCeiling = tighterCeiling(current.holdMaxExpiresAt, requestedCeiling);
                if (effectiveCeiling.isPresent() && renewedExpiry.isAfter(effectiveCeiling.orElseThrow())) {
                    throw new IllegalArgumentException(
                        "Maintenance hold renewal for '" + identity.value()
                            + "' exceeds maximum cumulative hold duration");
                }
                SharedCircuitHold renewed = new SharedCircuitHold(
                    active.holdId(),
                    request.owner(),
                    request.reason(),
                    active.heldAt(),
                    renewedExpiry);
                SharedCircuitSnapshot renewedSnapshot = new SharedCircuitSnapshot(
                    SharedCircuitStatus.HELD,
                    current.snapshot.epoch(),
                    current.snapshot.version() + 1L,
                    renewedExpiry,
                    Optional.of(renewed));
                updated = new StateRecord(renewedSnapshot, current.fingerprint, Map.of(), true, effectiveCeiling);
            } else {
                SharedCircuitHold hold = new SharedCircuitHold(
                    request.holdId(),
                    request.owner(),
                    request.reason(),
                    attemptNow,
                    expiresAt);
                Optional<Instant> holdMaxExpiresAt = request.maxCumulativeDuration()
                    .map(limit -> attemptNow.plus(limit).truncatedTo(ChronoUnit.MILLIS));
                SharedCircuitSnapshot heldSnapshot = new SharedCircuitSnapshot(
                    SharedCircuitStatus.HELD,
                    current.snapshot.epoch() + 1L,
                    current.snapshot.version() + 1L,
                    expiresAt,
                    Optional.of(hold));
                updated = new StateRecord(heldSnapshot, current.fingerprint, Map.of(), true, holdMaxExpiresAt);
            }
            if (putState(identity, current, updated)) {
                if (freshHold) {
                    Instant committedAt = clock.instant().truncatedTo(ChronoUnit.MILLIS);
                    if (committedAt.isAfter(attemptNow)) {
                        return anchorFreshHoldCommitTimestamp(identity, updated, request, committedAt);
                    }
                }
                return updated.snapshot();
            }
        }
        throw new IllegalStateException("Shared circuit state changed too frequently for " + identity.value());
    }

    /**
     * Advances a freshly committed hold's {@code heldAt} to the post-commit timestamp when the
     * initial conditional {@code PutItem} experienced wall-clock latency or SDK retries, ensuring
     * the cross-replica drain propagation fence starts no earlier than the actual DynamoDB commit.
     */
    private SharedCircuitSnapshot anchorFreshHoldCommitTimestamp(
        CircuitIdentity identity,
        StateRecord committedRecord,
        SharedCircuitHoldRequest request,
        Instant committedAt
    ) {
        StateRecord current = committedRecord;
        for (int retry = 0; retry < MAX_CAS_RETRIES; retry++) {
            if (current.snapshot.status() != SharedCircuitStatus.HELD || current.snapshot.hold().isEmpty()) {
                return current.snapshot();
            }
            SharedCircuitHold active = current.snapshot.hold().orElseThrow();
            if (!active.holdId().equals(request.holdId()) || !active.heldAt().isBefore(committedAt)) {
                return current.snapshot();
            }
            Instant adjustedExpiry = committedAt.plus(request.ttl()).truncatedTo(ChronoUnit.MILLIS);
            if (!adjustedExpiry.isAfter(committedAt)) {
                adjustedExpiry = committedAt.plusMillis(1L);
            }
            Instant newExpiry = adjustedExpiry.isAfter(active.expiresAt()) ? adjustedExpiry : active.expiresAt();
            Optional<Instant> adjustedMaxExpiresAt = request.maxCumulativeDuration()
                .map(limit -> committedAt.plus(limit).truncatedTo(ChronoUnit.MILLIS));
            Optional<Instant> finalMaxExpiresAt = current.holdMaxExpiresAt.equals(committedRecord.holdMaxExpiresAt)
                ? (adjustedMaxExpiresAt.isPresent() ? adjustedMaxExpiresAt : current.holdMaxExpiresAt)
                : tighterCeiling(current.holdMaxExpiresAt, adjustedMaxExpiresAt);
            if (finalMaxExpiresAt.isPresent() && newExpiry.isAfter(finalMaxExpiresAt.orElseThrow())) {
                newExpiry = finalMaxExpiresAt.orElseThrow();
            }
            SharedCircuitHold anchoredHold = new SharedCircuitHold(
                active.holdId(),
                active.owner(),
                active.reason(),
                committedAt,
                newExpiry);
            SharedCircuitSnapshot anchoredSnapshot = new SharedCircuitSnapshot(
                SharedCircuitStatus.HELD,
                current.snapshot.epoch(),
                current.snapshot.version() + 1L,
                newExpiry,
                Optional.of(anchoredHold));
            StateRecord anchoredRecord = new StateRecord(
                anchoredSnapshot, current.fingerprint, Map.of(), true, finalMaxExpiresAt);
            if (putState(identity, current, anchoredRecord)) {
                return anchoredSnapshot;
            }
            current = readRawStateReconcilingExpiry(identity, clock.instant().truncatedTo(ChronoUnit.MILLIS));
        }
        return current.snapshot();
    }

    private SharedCircuitSnapshot releaseHoldBlocking(
        CircuitIdentity identity,
        Optional<String> expectedHoldId,
        Instant now
    ) {
        for (int retry = 0; retry < MAX_CAS_RETRIES; retry++) {
            StateRecord current = readRawStateReconcilingExpiry(identity, now);
            if (!current.exists || current.snapshot.status() != SharedCircuitStatus.HELD) {
                return current.snapshot();
            }
            SharedCircuitHold active = current.snapshot.hold().orElseThrow();
            if (expectedHoldId.isPresent() && !active.holdId().equals(expectedHoldId.orElseThrow())) {
                throw new SharedCircuitHoldConflictException(
                    "Circuit '" + identity.value() + "' is held by '" + active.holdId()
                        + "', not '" + expectedHoldId.orElseThrow() + "'");
            }
            SharedCircuitSnapshot closed = new SharedCircuitSnapshot(
                SharedCircuitStatus.CLOSED,
                current.snapshot.epoch() + 1L,
                current.snapshot.version() + 1L,
                Instant.MIN,
                Optional.empty());
            StateRecord updated = new StateRecord(closed, current.fingerprint, Map.of(), true);
            if (putState(identity, current, updated)) {
                return closed;
            }
        }
        throw new IllegalStateException("Shared circuit state changed too frequently for " + identity.value());
    }

    private SharedCircuitSnapshot recordFailures(
        CircuitIdentity identity,
        CircuitPolicy policy,
        int failures,
        Instant observedAt
    ) {
        for (int retry = 0; retry < MAX_CAS_RETRIES; retry++) {
            StateRecord current = readState(identity, policy, observedAt);
            if (current.snapshot.status() != SharedCircuitStatus.CLOSED) {
                return current.snapshot;
            }
            Map<Long, Integer> buckets = pruneBuckets(current.buckets, policy, observedAt);
            long bucket = bucketStart(policy, observedAt);
            buckets.merge(bucket, failures, Integer::sum);
            int totalFailures = buckets.values().stream().mapToInt(Integer::intValue).sum();
            SharedCircuitSnapshot updatedSnapshot = totalFailures >= policy.failureThreshold()
                ? new SharedCircuitSnapshot(SharedCircuitStatus.OPEN, current.snapshot.epoch() + 1,
                    current.snapshot.version() + 1, observedAt.plus(policy.openDuration()))
                : new SharedCircuitSnapshot(SharedCircuitStatus.CLOSED, current.snapshot.epoch(),
                    current.snapshot.version() + 1, Instant.MIN);
            StateRecord updated = new StateRecord(updatedSnapshot, fingerprint(policy), buckets, true);
            if (putState(identity, current, updated)) {
                return updatedSnapshot;
            }
        }
        throw new IllegalStateException("Shared circuit state changed too frequently for " + identity.value());
    }

    private SharedCircuitProbeDecision acquireProbe(
        CircuitIdentity identity,
        CircuitPolicy policy,
        String owner,
        Instant now
    ) {
        for (int retry = 0; retry < MAX_CAS_RETRIES; retry++) {
            StateRecord current = readState(identity, policy, now);
            if (current.snapshot.status() == SharedCircuitStatus.HELD) {
                return new SharedCircuitProbeDecision(current.snapshot, Optional.empty(), current.snapshot.openUntil());
            }
            if (current.snapshot.status() == SharedCircuitStatus.CLOSED) {
                return new SharedCircuitProbeDecision(current.snapshot, Optional.empty(), now);
            }
            if (current.snapshot.status() == SharedCircuitStatus.OPEN && now.isBefore(current.snapshot.openUntil())) {
                return new SharedCircuitProbeDecision(current.snapshot, Optional.empty(), current.snapshot.openUntil());
            }
            StateRecord halfOpen = current;
            if (current.snapshot.status() == SharedCircuitStatus.OPEN) {
                SharedCircuitSnapshot snapshot = new SharedCircuitSnapshot(SharedCircuitStatus.HALF_OPEN,
                    current.snapshot.epoch() + 1, current.snapshot.version() + 1, Instant.MIN);
                String boundFingerprint = current.fingerprint.isEmpty() ? fingerprint(policy) : current.fingerprint;
                halfOpen = new StateRecord(snapshot, boundFingerprint, current.buckets, true);
                Optional<SharedCircuitProbe> first = firstAvailableProbe(identity, policy, owner, now, halfOpen, current);
                if (first.isPresent()) {
                    return new SharedCircuitProbeDecision(halfOpen.snapshot, first, now);
                }
                continue;
            }
            Optional<SharedCircuitProbe> probe = claimExistingHalfOpenSlot(identity, policy, owner, now, halfOpen);
            if (probe.isPresent()) {
                return new SharedCircuitProbeDecision(halfOpen.snapshot, probe, now);
            }
            if (readState(identity, policy, now).snapshot.version() != halfOpen.snapshot.version()) {
                continue;
            }
            return new SharedCircuitProbeDecision(halfOpen.snapshot, Optional.empty(), earliestProbeExpiry(identity,
                halfOpen.snapshot.epoch(), now, policy));
        }
        throw new IllegalStateException("Shared half-open circuit changed too frequently for " + identity.value());
    }

    private Optional<SharedCircuitProbe> firstAvailableProbe(
        CircuitIdentity identity,
        CircuitPolicy policy,
        String owner,
        Instant now,
        StateRecord halfOpen,
        StateRecord expected
    ) {
        String tableName = table();
        for (int slot = 0; slot < policy.halfOpenMaxPermits(); slot++) {
            SharedCircuitProbe probe = newProbe(halfOpen.snapshot.epoch(), slot, policy, now);
            try {
                dynamoClient().transactWriteItems(TransactWriteItemsRequest.builder().transactItems(List.of(
                    TransactWriteItem.builder().put(Put.builder()
                        .tableName(tableName).item(stateItem(identity, halfOpen))
                        .conditionExpression("#version = :expected")
                        .expressionAttributeNames(Map.of("#version", VERSION))
                        .expressionAttributeValues(Map.of(":expected", number(expected.snapshot.version())))
                        .build()).build(),
                    TransactWriteItem.builder().put(probePut(identity, probe, owner, now)).build())).build());
                return Optional.of(probe);
            } catch (TransactionCanceledException ignored) {
                // Either another replica advanced the state or this fixed slot was leased. Try the next slot.
            }
        }
        return Optional.empty();
    }

    private Optional<SharedCircuitProbe> claimExistingHalfOpenSlot(
        CircuitIdentity identity,
        CircuitPolicy policy,
        String owner,
        Instant now,
        StateRecord state
    ) {
        String tableName = table();
        for (int slot = 0; slot < policy.halfOpenMaxPermits(); slot++) {
            SharedCircuitProbe probe = newProbe(state.snapshot.epoch(), slot, policy, now);
            try {
                dynamoClient().transactWriteItems(TransactWriteItemsRequest.builder().transactItems(List.of(
                    TransactWriteItem.builder().conditionCheck(ConditionCheck.builder().tableName(tableName)
                        .key(stateKey(identity))
                        .conditionExpression("#status = :half AND #epoch = :epoch AND #version = :version")
                        .expressionAttributeNames(Map.of("#status", STATUS, "#epoch", EPOCH, "#version", VERSION))
                        .expressionAttributeValues(Map.of(":half", string(SharedCircuitStatus.HALF_OPEN.name()),
                            ":epoch", number(state.snapshot.epoch()), ":version", number(state.snapshot.version())))
                        .build()).build(),
                    TransactWriteItem.builder().put(probePut(identity, probe, owner, now)).build())).build());
                return Optional.of(probe);
            } catch (TransactionCanceledException ignored) {
                // Another current lease occupies this slot.
            }
        }
        return Optional.empty();
    }

    private void completeProbeBlocking(
        CircuitIdentity identity,
        CircuitPolicy policy,
        SharedCircuitProbe probe,
        CircuitOutcome outcome,
        Instant completedAt
    ) {
        StateRecord current = readState(identity, policy, completedAt);
        if (current.snapshot.status() != SharedCircuitStatus.HALF_OPEN || current.snapshot.epoch() != probe.epoch()) {
            return;
        }
        if (outcome == CircuitOutcome.NEUTRAL) {
            deleteProbe(identity, probe);
            return;
        }
        SharedCircuitSnapshot next = outcome == CircuitOutcome.SUCCESS
            ? new SharedCircuitSnapshot(SharedCircuitStatus.CLOSED, current.snapshot.epoch() + 1,
                current.snapshot.version() + 1, Instant.MIN)
            : new SharedCircuitSnapshot(SharedCircuitStatus.OPEN, current.snapshot.epoch() + 1,
                current.snapshot.version() + 1, completedAt.plus(policy.openDuration()));
        String boundFingerprint = current.fingerprint.isEmpty() ? fingerprint(policy) : current.fingerprint;
        StateRecord updated = new StateRecord(next, boundFingerprint,
            outcome == CircuitOutcome.SUCCESS ? Map.of() : current.buckets, true);
        String tableName = table();
        try {
            dynamoClient().transactWriteItems(TransactWriteItemsRequest.builder().transactItems(List.of(
                TransactWriteItem.builder().put(Put.builder().tableName(tableName).item(stateItem(identity, updated))
                    .conditionExpression("#version = :version AND #epoch = :epoch AND #status = :half")
                    .expressionAttributeNames(Map.of("#version", VERSION, "#epoch", EPOCH, "#status", STATUS))
                    .expressionAttributeValues(Map.of(":version", number(current.snapshot.version()),
                        ":epoch", number(probe.epoch()), ":half", string(SharedCircuitStatus.HALF_OPEN.name())))
                    .build()).build(),
                TransactWriteItem.builder().delete(Delete.builder().tableName(tableName).key(probeKey(identity, probe))
                    .conditionExpression("#token = :token AND #expires >= :now")
                    .expressionAttributeNames(Map.of("#token", LEASE_TOKEN, "#expires", LEASE_EXPIRES))
                    .expressionAttributeValues(Map.of(":token", string(probe.leaseToken()),
                        ":now", number(completedAt.toEpochMilli())))
                    .build()).build())).build());
        } catch (TransactionCanceledException ignored) {
            // A stale epoch, expired lease, or a winning concurrent completion cannot alter newer state.
        }
    }

    private void deleteProbe(CircuitIdentity identity, SharedCircuitProbe probe) {
        String tableName = table();
        try {
            dynamoClient().deleteItem(software.amazon.awssdk.services.dynamodb.model.DeleteItemRequest.builder()
                .tableName(tableName).key(probeKey(identity, probe))
                .conditionExpression("#token = :token")
                .expressionAttributeNames(Map.of("#token", LEASE_TOKEN))
                .expressionAttributeValues(Map.of(":token", string(probe.leaseToken())))
                .build());
        } catch (ConditionalCheckFailedException ignored) {
            // Lease expiry/replacement makes a neutral completion stale.
        }
    }

    private Instant earliestProbeExpiry(
        CircuitIdentity identity,
        long epoch,
        Instant now,
        CircuitPolicy policy
    ) {
        String tableName = table();
        Optional<Instant> earliestLeaseExpiry = Optional.empty();
        for (int slot = 0; slot < policy.halfOpenMaxPermits(); slot++) {
            Map<String, AttributeValue> item = dynamoClient().getItem(GetItemRequest.builder().tableName(tableName)
                .key(Map.of(PK, string(partitionKey(identity)), SK, string(probeSortKey(epoch, slot))))
                .consistentRead(true).build()).item();
            long expiry = numeric(item.get(LEASE_EXPIRES));
            if (expiry > now.toEpochMilli()) {
                Instant candidate = Instant.ofEpochMilli(expiry);
                if (earliestLeaseExpiry.isEmpty() || candidate.isBefore(earliestLeaseExpiry.orElseThrow())) {
                    earliestLeaseExpiry = Optional.of(candidate);
                }
            }
        }
        Instant retryAfter = now.plus(policy.halfOpenRetryDelay());
        if (earliestLeaseExpiry.isEmpty() || !earliestLeaseExpiry.orElseThrow().isAfter(retryAfter)) {
            return retryAfter;
        }
        return earliestLeaseExpiry.orElseThrow();
    }

    private StateRecord readState(CircuitIdentity identity, CircuitPolicy policy, Instant now) {
        StateRecord state = readRawStateReconcilingExpiry(identity, now);
        if (!state.exists) {
            return new StateRecord(SharedCircuitSnapshot.closed(), fingerprint(policy), Map.of(), false);
        }
        if (!state.fingerprint.isEmpty() && !state.fingerprint.equals(fingerprint(policy))) {
            throw new IllegalStateException("Shared circuit policy fingerprint mismatch for " + identity.value());
        }
        return state;
    }

    private StateRecord readRawStateReconcilingExpiry(CircuitIdentity identity, Instant now) {
        for (int retry = 0; retry < MAX_CAS_RETRIES; retry++) {
            StateRecord current = readRawState(identity);
            if (current.snapshot.status() != SharedCircuitStatus.HELD || now.isBefore(current.snapshot.openUntil())) {
                return current;
            }
            SharedCircuitSnapshot closed = new SharedCircuitSnapshot(
                SharedCircuitStatus.CLOSED,
                current.snapshot.epoch() + 1L,
                current.snapshot.version() + 1L,
                Instant.MIN,
                Optional.empty());
            StateRecord updated = new StateRecord(closed, current.fingerprint, Map.of(), true);
            if (putState(identity, current, updated)) {
                return updated;
            }
        }
        throw new IllegalStateException("Shared circuit state changed too frequently for " + identity.value());
    }

    private StateRecord readRawState(CircuitIdentity identity) {
        String tableName = table();
        Map<String, AttributeValue> item = dynamoClient().getItem(GetItemRequest.builder().tableName(tableName)
            .key(stateKey(identity)).consistentRead(true).build()).item();
        if (item == null || item.isEmpty()) {
            return new StateRecord(SharedCircuitSnapshot.closed(), "", Map.of(), false);
        }
        return fromStateItem(item);
    }

    private boolean putState(CircuitIdentity identity, StateRecord expected, StateRecord updated) {
        String tableName = table();
        boolean initial = !expected.exists;
        String condition = initial ? "attribute_not_exists(#pk)" : "#version = :expected";
        Map<String, String> names = initial ? Map.of("#pk", PK) : Map.of("#version", VERSION);
        PutItemRequest.Builder request = PutItemRequest.builder()
            .tableName(tableName)
            .item(stateItem(identity, updated))
            .conditionExpression(condition)
            .expressionAttributeNames(names);
        if (!initial) {
            request.expressionAttributeValues(Map.of(":expected", number(expected.snapshot.version())));
        }
        try {
            dynamoClient().putItem(request.build());
            return true;
        } catch (ConditionalCheckFailedException ignored) {
            return false;
        }
    }

    private static SharedCircuitProbe newProbe(long epoch, int slot, CircuitPolicy policy, Instant now) {
        return new SharedCircuitProbe(epoch, slot, UUID.randomUUID().toString(), now.plus(policy.halfOpenProbeLeaseDuration()));
    }

    private static Map<Long, Integer> pruneBuckets(Map<Long, Integer> input, CircuitPolicy policy, Instant now) {
        long cutoff = now.minus(policy.failureWindow()).toEpochMilli();
        Map<Long, Integer> result = new HashMap<>();
        input.forEach((start, count) -> {
            if (start >= cutoff && count > 0) {
                result.put(start, count);
            }
        });
        return result;
    }

    private static long bucketStart(CircuitPolicy policy, Instant instant) {
        long width = Math.max(1L, policy.failureWindow().toMillis() / BUCKET_COUNT);
        return Math.floorDiv(instant.toEpochMilli(), width) * width;
    }

    private Put probePut(CircuitIdentity identity, SharedCircuitProbe probe, String owner, Instant now) {
        return Put.builder().tableName(table()).item(probeItem(identity, probe, owner))
            .conditionExpression("attribute_not_exists(#pk) OR #expires < :now")
            .expressionAttributeNames(Map.of("#pk", PK, "#expires", LEASE_EXPIRES))
            .expressionAttributeValues(Map.of(":now", number(now.toEpochMilli()))).build();
    }

    private static Map<String, AttributeValue> stateKey(CircuitIdentity identity) {
        return Map.of(PK, string(partitionKey(identity)), SK, string(STATE_SK));
    }

    private static Map<String, AttributeValue> probeKey(CircuitIdentity identity, SharedCircuitProbe probe) {
        return Map.of(PK, string(partitionKey(identity)), SK, string(probeSortKey(probe.epoch(), probe.slot())));
    }

    private static Map<String, AttributeValue> stateItem(CircuitIdentity identity, StateRecord state) {
        Map<String, AttributeValue> item = new HashMap<>(stateKey(identity));
        item.put(POLICY, string(state.fingerprint));
        item.put(STATUS, string(state.snapshot.status().name()));
        item.put(EPOCH, number(state.snapshot.epoch()));
        item.put(VERSION, number(state.snapshot.version()));
        item.put(OPEN_UNTIL, number(openUntilEpochMs(state.snapshot.openUntil())));
        state.snapshot.hold().ifPresent(hold -> {
            item.put(HOLD_ID, string(hold.holdId()));
            item.put(HOLD_OWNER, string(hold.owner()));
            item.put(HOLD_REASON, string(hold.reason()));
            item.put(HELD_AT, number(hold.heldAt().toEpochMilli()));
            item.put(HOLD_EXPIRES, number(hold.expiresAt().toEpochMilli()));
        });
        state.holdMaxExpiresAt.ifPresent(ceiling -> item.put(HOLD_MAX_EXPIRES, number(ceiling.toEpochMilli())));
        Map<String, AttributeValue> buckets = new HashMap<>();
        state.buckets.forEach((start, count) -> buckets.put(Long.toString(start), number(count)));
        item.put(BUCKETS, AttributeValue.builder().m(buckets).build());
        return Map.copyOf(item);
    }

    private static Map<String, AttributeValue> probeItem(CircuitIdentity identity, SharedCircuitProbe probe, String owner) {
        return Map.of(PK, string(partitionKey(identity)), SK, string(probeSortKey(probe.epoch(), probe.slot())),
            LEASE_TOKEN, string(probe.leaseToken()), LEASE_OWNER, string(owner),
            LEASE_EXPIRES, number(probe.expiresAt().toEpochMilli()),
            TTL, number(Math.max(1L, probe.expiresAt().getEpochSecond())));
    }

    private static StateRecord fromStateItem(Map<String, AttributeValue> item) {
        SharedCircuitStatus status = SharedCircuitStatus.valueOf(text(item.get(STATUS)));
        long epoch = numeric(item.get(EPOCH));
        long version = numeric(item.get(VERSION));
        long openUntilMs = numeric(item.get(OPEN_UNTIL));
        Optional<SharedCircuitHold> hold = Optional.empty();
        Optional<Instant> holdMaxExpiresAt = Optional.empty();
        Instant openUntil;
        if (status == SharedCircuitStatus.HELD) {
            long expiresMs = item.containsKey(HOLD_EXPIRES) ? numeric(item.get(HOLD_EXPIRES)) : openUntilMs;
            Instant expiresAt = Instant.ofEpochMilli(expiresMs);
            Instant heldAt = Instant.ofEpochMilli(numeric(item.get(HELD_AT)));
            hold = Optional.of(new SharedCircuitHold(
                text(item.get(HOLD_ID)),
                text(item.get(HOLD_OWNER)),
                text(item.get(HOLD_REASON)),
                heldAt,
                expiresAt));
            if (item.containsKey(HOLD_MAX_EXPIRES)) {
                holdMaxExpiresAt = Optional.of(Instant.ofEpochMilli(numeric(item.get(HOLD_MAX_EXPIRES))));
            }
            openUntil = expiresAt;
        } else {
            openUntil = openUntilMs == 0L ? Instant.MIN : Instant.ofEpochMilli(openUntilMs);
        }
        SharedCircuitSnapshot snapshot = new SharedCircuitSnapshot(status, epoch, version, openUntil, hold);
        Map<Long, Integer> buckets = new HashMap<>();
        Optional.ofNullable(item.get(BUCKETS)).map(AttributeValue::m).orElse(Map.of()).forEach((start, count) ->
            buckets.put(Long.parseLong(start), Math.toIntExact(numeric(count))));
        return new StateRecord(snapshot, text(item.get(POLICY)), Map.copyOf(buckets), true, holdMaxExpiresAt);
    }

    private DynamoDbClient dynamoClient() {
        DynamoDbClient active = client;
        if (active != null) {
            return active;
        }
        synchronized (this) {
            if (client == null) {
                var builder = DynamoDbClient.builder().httpClientBuilder(UrlConnectionHttpClient.builder());
                config.region().map(String::trim).filter(value -> !value.isEmpty()).ifPresent(value -> builder.region(Region.of(value)));
                config.endpointOverride().map(String::trim).filter(value -> !value.isEmpty())
                    .ifPresent(value -> builder.endpointOverride(URI.create(value)));
                client = builder.build();
            }
            return client;
        }
    }

    private String table() {
        return config.dynamoTable().map(String::trim).filter(value -> !value.isEmpty())
            .orElseThrow(() -> new IllegalStateException("pipeline.resilience.shared.dynamo-table must not be blank"));
    }

    @PreDestroy
    void close() {
        DynamoDbClient active = client;
        if (active != null) {
            active.close();
        }
    }

    private static <T> CompletionStage<T> blocking(java.util.function.Supplier<T> supplier) {
        return Uni.createFrom().item(supplier).runSubscriptionOn(Infrastructure.getDefaultWorkerPool())
            .subscribeAsCompletionStage();
    }

    private static CompletionStage<Void> blockingVoid(Runnable runnable) {
        return Uni.createFrom().voidItem().invoke(runnable).runSubscriptionOn(Infrastructure.getDefaultWorkerPool())
            .subscribeAsCompletionStage();
    }

    private static String fingerprint(CircuitPolicy policy) {
        String value = policy.requiredScope() + "|" + policy.failureThreshold() + "|" + policy.failureWindow()
            + "|" + policy.openDuration() + "|" + policy.halfOpenMaxPermits() + "|"
            + policy.halfOpenRetryDelay() + "|" + policy.halfOpenProbeLeaseDuration();
        try {
            byte[] digest = MessageDigest.getInstance("SHA-256").digest(value.getBytes(StandardCharsets.UTF_8));
            StringBuilder result = new StringBuilder(digest.length * 2);
            for (byte valueByte : digest) {
                result.append(String.format("%02x", valueByte));
            }
            return result.toString();
        } catch (NoSuchAlgorithmException exception) {
            throw new IllegalStateException("SHA-256 is unavailable", exception);
        }
    }

    private static String partitionKey(CircuitIdentity identity) {
        return "CIRCUIT#" + identity.value();
    }

    private static String probeSortKey(long epoch, int slot) {
        return "PROBE#" + epoch + "#" + slot;
    }

    private static AttributeValue string(String value) {
        return AttributeValue.builder().s(value).build();
    }

    private static AttributeValue number(long value) {
        return AttributeValue.builder().n(Long.toString(value)).build();
    }

    private static String text(AttributeValue value) {
        return value == null || value.s() == null ? "" : value.s();
    }

    private static long numeric(AttributeValue value) {
        return value == null || value.n() == null ? 0L : Long.parseLong(value.n());
    }

    private static long openUntilEpochMs(Instant openUntil) {
        return Instant.MIN.equals(openUntil) ? 0L : openUntil.toEpochMilli();
    }

    private static Optional<Instant> tighterCeiling(Optional<Instant> first, Optional<Instant> second) {
        if (first.isEmpty()) {
            return second;
        }
        if (second.isEmpty()) {
            return first;
        }
        Instant firstInstant = first.orElseThrow();
        Instant secondInstant = second.orElseThrow();
        return Optional.of(firstInstant.isBefore(secondInstant) ? firstInstant : secondInstant);
    }

    private record StateRecord(
        SharedCircuitSnapshot snapshot,
        String fingerprint,
        Map<Long, Integer> buckets,
        boolean exists,
        Optional<Instant> holdMaxExpiresAt
    ) {
        private StateRecord(
            SharedCircuitSnapshot snapshot,
            String fingerprint,
            Map<Long, Integer> buckets,
            boolean exists
        ) {
            this(snapshot, fingerprint, buckets, exists, Optional.empty());
        }

        private StateRecord {
            Objects.requireNonNull(snapshot, "snapshot must not be null");
            Objects.requireNonNull(fingerprint, "fingerprint must not be null");
            buckets = Map.copyOf(Objects.requireNonNull(buckets, "buckets must not be null"));
            Objects.requireNonNull(holdMaxExpiresAt, "holdMaxExpiresAt must not be null");
        }
    }
}
