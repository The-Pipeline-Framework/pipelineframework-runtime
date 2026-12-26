package org.pipelineframework.orchestrator.release;

import org.pipelineframework.orchestrator.release.PipelineReleaseRecord;
import org.pipelineframework.orchestrator.release.PipelineReleaseRegistry;
import org.pipelineframework.orchestrator.release.PipelineReleaseStatus;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import io.smallrye.mutiny.Uni;

/**
 * In-memory release registry for local/dev coordinator skeletons.
 */
public class InMemoryPipelineReleaseRegistry implements PipelineReleaseRegistry {

    private final Object lock = new Object();
    private final Map<String, PipelineReleaseRecord> releasesByKey = new HashMap<>();
    private final Map<List<String>, PipelineReleaseEntryBinding> entryBindings = new HashMap<>();
    private final Map<List<String>, String> activationPreconditions = new HashMap<>();
    private final Map<List<String>, ActivationOperationReceipt> activationOperations = new HashMap<>();
    private final Map<List<String>, DeactivationOperationReceipt> deactivationOperations = new HashMap<>();
    private final Map<List<String>, List<MemoryHeadEvent>> activationEvents = new HashMap<>();

    @Override
    public Uni<PipelineReleaseEntryBinding> registerEntryBinding(PipelineReleaseEntryBinding binding) {
        return Uni.createFrom().item(() -> {
            synchronized (lock) {
                var release = Optional.ofNullable(releasesByKey.get(key(binding.tenantId(), binding.pipelineId(), binding.releaseVersion())))
                    .orElseThrow(() -> new IllegalStateException("Entry binding requires a registered Release"));
                binding.requireRelease(release);
                var existing = entryBindings.putIfAbsent(binding.key(), binding);
                if (existing != null && !existing.equals(binding)) {
                    throw new IllegalStateException("Release entry is already bound to different deployment evidence");
                }
                return existing == null ? binding : existing;
            }
        });
    }

    @Override
    public Uni<Optional<PipelineReleaseEntryBinding>> getEntryBinding(
        String tenant, String pipeline, String contract, String release, String entry) {
        return Uni.createFrom().item(() -> {
            synchronized (lock) {
                return Optional.ofNullable(entryBindings.get(List.of(tenant, pipeline, contract, release, entry)));
            }
        });
    }

    @Override
    public boolean supportsCurrentActivationObservation() { return true; }

    @Override
    public Uni<CurrentActivationObservation> currentActivationObservation(String tenant, String pipeline) {
        return Uni.createFrom().item(() -> {
            synchronized (lock) {
                var events = activationEvents.getOrDefault(List.of(tenant, pipeline), List.of());
                if (events.isEmpty()) {
                    boolean legacyActive = releasesByKey.values().stream().anyMatch(record -> tenant.equals(record.tenantId())
                        && pipeline.equals(record.pipelineId()) && record.status() == PipelineReleaseStatus.ACTIVE);
                    return new CurrentActivationObservation(1, tenant, pipeline, legacyActive
                        ? CurrentActivationObservation.State.LEGACY_UNKNOWN : CurrentActivationObservation.State.NONE, Optional.empty());
                }
                var last = events.getLast();
                if (last instanceof MemoryHeadEvent.Deactivated) {
                    return new CurrentActivationObservation(1, tenant, pipeline, CurrentActivationObservation.State.NONE, Optional.empty());
                }
                var event = (MemoryHeadEvent.Activated) last;
                var release = releasesByKey.get(key(tenant, pipeline, event.releaseVersion()));
                if (release == null) throw new IllegalStateException("Current activation lacks immutable registered Release");
                return new CurrentActivationObservation(1, tenant, pipeline, CurrentActivationObservation.State.IDENTIFIED,
                    Optional.of(new CurrentActivationEvent(event.activationId(), release.contractVersion(), release.releaseVersion(),
                        PipelineReleaseEvidence.from(release), event.activatedAtEpochMs())));
            }
        });
    }

    @Override
    public boolean supportsActivationOperations() {
        return true;
    }

    @Override
    public Uni<Optional<ActivationOperationReceipt>> getActivationOperation(
        String tenantId, String pipelineId, String operationKey) {
        return Uni.createFrom().item(() -> {
            synchronized (lock) {
                return Optional.ofNullable(activationOperations.get(List.of(tenantId, pipelineId, operationKey)));
            }
        });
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

    @Override
    public Uni<Optional<DeactivationOperationReceipt>> getDeactivationOperation(
        String tenantId, String pipelineId, String operationKey) {
        return Uni.createFrom().item(() -> {
            if (tenantId == null || tenantId.isBlank()) {
                throw new IllegalArgumentException("tenantId must not be blank");
            }
            if (pipelineId == null || pipelineId.isBlank()) {
                throw new IllegalArgumentException("pipelineId must not be blank");
            }
            if (operationKey == null || operationKey.isBlank()) {
                throw new IllegalArgumentException("operationKey must not be blank");
            }
            synchronized (lock) {
                return Optional.ofNullable(deactivationOperations.get(List.of(tenantId, pipelineId, operationKey)));
            }
        });
    }

    @Override
    public Uni<DeactivationOperationReceipt> deactivateOnceIfCurrent(
        DeactivationOperationCommand command, CurrentActivationObservation expected) {
        return Uni.createFrom().deferred(() -> {
            CurrentActivationEvent expectedEvent = ActivationPrecondition.forDeactivation(command, expected);
            return Uni.createFrom().item(() -> {
                synchronized (lock) {
                    List<String> operation = List.of(command.tenantId(), command.pipelineId(), command.operationKey());
                    DeactivationOperationReceipt existing = deactivationOperations.get(operation);
                    if (existing != null) {
                        existing.requireIntent(command, expectedEvent);
                        return existing;
                    }
                    List<String> scope = List.of(command.tenantId(), command.pipelineId());
                    var events = activationEvents.getOrDefault(scope, List.of());
                    boolean legacyUnknown = events.isEmpty() && releasesByKey.values().stream().anyMatch(record ->
                        command.tenantId().equals(record.tenantId()) && command.pipelineId().equals(record.pipelineId())
                            && record.status() == PipelineReleaseStatus.ACTIVE);
                    String currentId = currentActivationId(events);
                    ActivationPrecondition.requireMatch(expectedEvent.activationId(), currentId, legacyUnknown);
                    var activeEvent = (MemoryHeadEvent.Activated) events.getLast();
                    if (!activeEvent.releaseVersion().equals(expectedEvent.releaseVersion())
                        || activeEvent.activatedAtEpochMs() != expectedEvent.activatedAtEpochMs()) {
                        throw new IllegalStateException("Expected activation metadata does not match the current activation head");
                    }
                    PipelineReleaseRecord registered = releasesByKey.get(key(
                        command.tenantId(), command.pipelineId(), expectedEvent.releaseVersion()));
                    if (registered == null) {
                        throw new IllegalStateException("Current activation lacks immutable registered Release");
                    }
                    if (!registered.contractVersion().equals(expectedEvent.contractVersion())
                        || !PipelineReleaseEvidence.from(registered).equals(expectedEvent.immutableReleaseIdentity())) {
                        throw new IllegalStateException("Expected activation Release evidence does not match the registered Release");
                    }
                    DeactivationOperationReceipt receipt = new DeactivationOperationReceipt(
                        1,
                        command.operationKey(),
                        java.util.UUID.randomUUID().toString(),
                        command.tenantId(),
                        command.pipelineId(),
                        expectedEvent.activationId(),
                        registered.contractVersion(),
                        registered.releaseVersion(),
                        PipelineReleaseEvidence.from(registered),
                        command.deactivatedAtEpochMs());
                    releasesByKey.replaceAll((key, record) -> {
                        if (record.tenantId().equals(command.tenantId())
                            && record.pipelineId().equals(command.pipelineId())
                            && record.status() == PipelineReleaseStatus.ACTIVE) {
                            return record.withStatus(PipelineReleaseStatus.REGISTERED, command.deactivatedAtEpochMs());
                        }
                        return record;
                    });
                    List<MemoryHeadEvent> updated = new java.util.ArrayList<>(events);
                    updated.add(new MemoryHeadEvent.Deactivated(
                        receipt.deactivationId(),
                        receipt.deactivatedActivationId(),
                        receipt.deactivatedReleaseVersion(),
                        receipt.deactivatedAtEpochMs()));
                    activationEvents.put(scope, List.copyOf(updated));
                    deactivationOperations.put(operation, receipt);
                    return receipt;
                }
            });
        });
    }

    private Uni<ActivationOperationReceipt> activateOnce(ActivationOperationCommand command, String expected) {
        return Uni.createFrom().item(() -> {
            synchronized (lock) {
                PipelineReleaseRecord release = command.release();
                List<String> operation = List.of(release.tenantId(), release.pipelineId(), command.operationKey());
                ActivationOperationReceipt existing = activationOperations.get(operation);
                if (existing != null) {
                    existing.requireIntent(command);
                    ActivationPrecondition.requireReplay(activationPreconditions.get(operation), expected);
                    return existing;
                }
                PipelineReleaseRecord registered = releasesByKey.get(key(release.tenantId(), release.pipelineId(), release.releaseVersion()));
                if (registered == null || !registered.tenantId().equals(release.tenantId())
                    || !registered.pipelineId().equals(release.pipelineId())
                    || !PipelineReleaseRecordMetadata.sameImmutableMetadata(registered, release)) {
                    throw new IllegalStateException("Activation requires matching registered immutable Release metadata");
                }
                var events = activationEvents.getOrDefault(List.of(release.tenantId(), release.pipelineId()), List.of());
                boolean legacyUnknown = expected != null && events.isEmpty() && releasesByKey.values().stream().anyMatch(record ->
                    release.tenantId().equals(record.tenantId()) && release.pipelineId().equals(record.pipelineId())
                        && record.status() == PipelineReleaseStatus.ACTIVE);
                ActivationPrecondition.requireMatch(expected, currentActivationId(events), legacyUnknown);
                ActivationOperationReceipt receipt = new ActivationOperationReceipt(1, command.operationKey(),
                    java.util.UUID.randomUUID().toString(), release.tenantId(), release.pipelineId(),
                    release.contractVersion(), release.releaseVersion(), PipelineReleaseEvidence.from(registered), command.activatedAtEpochMs());
                activateLocked(release.tenantId(), release.pipelineId(), release.releaseVersion(),
                    command.activatedAtEpochMs(), receipt.activationId());
                activationOperations.put(operation, receipt);
                activationPreconditions.put(operation, expected);
                return receipt;
            }
        });
    }

    @Override
    public Uni<PipelineReleaseRecord> register(PipelineReleaseRecord record) {
        return Uni.createFrom().item(() -> {
            synchronized (lock) {
                String key = key(record.tenantId(), record.pipelineId(), record.releaseVersion());
                PipelineReleaseRecord existing = releasesByKey.get(key);
                if (existing != null) {
                    if (!PipelineReleaseRecordMetadata.sameImmutableMetadata(existing, record)) {
                        throw new IllegalStateException(
                            "Release version is already registered with different metadata");
                    }
                    return existing;
                }
                releasesByKey.put(key, record);
                return record;
            }
        });
    }

    @Override
    public Uni<List<PipelineReleaseRecord>> list(String tenantId, String pipelineId) {
        return Uni.createFrom().item(() -> {
            synchronized (lock) {
                return releasesByKey.values().stream()
                    .filter(record -> record.tenantId().equals(tenantId) && record.pipelineId().equals(pipelineId))
                    .sorted(Comparator.comparingLong(PipelineReleaseRecord::createdAtEpochMs))
                    .toList();
            }
        });
    }

    @Override
    public Uni<Optional<PipelineReleaseRecord>> get(String tenantId, String pipelineId, String releaseVersion) {
        return Uni.createFrom().item(() -> {
            synchronized (lock) {
                return Optional.ofNullable(releasesByKey.get(key(tenantId, pipelineId, releaseVersion)));
            }
        });
    }

    @Override
    public Uni<Optional<PipelineReleaseRecord>> active(String tenantId, String pipelineId) {
        return Uni.createFrom().item(() -> {
            synchronized (lock) {
                return releasesByKey.values().stream()
                    .filter(record -> record.tenantId().equals(tenantId)
                        && record.pipelineId().equals(pipelineId)
                        && record.status() == PipelineReleaseStatus.ACTIVE)
                    .findFirst();
            }
        });
    }

    @Override
    public Uni<Optional<PipelineReleaseRecord>> activate(
        String tenantId,
        String pipelineId,
        String releaseVersion,
        long nowEpochMs) {
        return Uni.createFrom().item(() -> {
            synchronized (lock) {
                return activateLocked(tenantId, pipelineId, releaseVersion, nowEpochMs, java.util.UUID.randomUUID().toString());
            }
        });
    }

    private Optional<PipelineReleaseRecord> activateLocked(String tenantId, String pipelineId,
        String releaseVersion, long nowEpochMs, String activationId) {
                String selectedKey = key(tenantId, pipelineId, releaseVersion);
                if (!releasesByKey.containsKey(selectedKey)) {
                    return Optional.empty();
                }
                releasesByKey.replaceAll((key, record) -> {
                    if (!record.tenantId().equals(tenantId) || !record.pipelineId().equals(pipelineId)) {
                        return record;
                    }
                    if (key.equals(selectedKey)) {
                        return record.withStatus(PipelineReleaseStatus.ACTIVE, nowEpochMs);
                    }
                    if (record.status() == PipelineReleaseStatus.ACTIVE) {
                        return record.withStatus(PipelineReleaseStatus.REGISTERED, nowEpochMs);
                    }
                    return record;
                });
                List<String> scope = List.of(tenantId, pipelineId);
                List<MemoryHeadEvent> events = new java.util.ArrayList<>(activationEvents.getOrDefault(scope, List.of()));
                events.add(new MemoryHeadEvent.Activated(activationId, releaseVersion, nowEpochMs));
                activationEvents.put(scope, List.copyOf(events));
                return Optional.of(releasesByKey.get(selectedKey));
    }

    private static String currentActivationId(List<MemoryHeadEvent> events) {
        if (events.isEmpty()) {
            return "";
        }
        return events.getLast() instanceof MemoryHeadEvent.Activated active ? active.activationId() : "";
    }

    private sealed interface MemoryHeadEvent permits MemoryHeadEvent.Activated, MemoryHeadEvent.Deactivated {
        record Activated(String activationId, String releaseVersion, long activatedAtEpochMs) implements MemoryHeadEvent { }
        record Deactivated(
            String deactivationId,
            String deactivatedActivationId,
            String releaseVersion,
            long deactivatedAtEpochMs) implements MemoryHeadEvent { }
    }

    private static String key(String tenantId, String pipelineId, String releaseVersion) {
        return tenantId + "\u001f" + pipelineId + "\u001f" + releaseVersion;
    }

}
