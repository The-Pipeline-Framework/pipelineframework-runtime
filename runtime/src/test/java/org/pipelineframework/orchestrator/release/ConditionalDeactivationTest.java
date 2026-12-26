package org.pipelineframework.orchestrator.release;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

import java.nio.file.Path;
import java.util.List;
import java.util.Optional;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pipelineframework.orchestrator.LocalControlPlaneSecretResolver;
import org.pipelineframework.orchestrator.PipelineOrchestratorConfig;

class ConditionalDeactivationTest {
    @TempDir Path directory;

    @Test
    void deactivatesIdentifiedHeadToNonePreservingReleasesEntryBindingsAndActivationHistory() {
        var registry = new InMemoryPipelineReleaseRegistry();
        var releaseA = release("release-a", PipelineReleaseStatus.REGISTERED);
        var releaseB = release("release-b", PipelineReleaseStatus.REGISTERED);
        var bindingA = entryBinding(releaseA);
        registry.register(releaseA).await().indefinitely();
        registry.register(releaseB).await().indefinitely();
        registry.registerEntryBinding(bindingA).await().indefinitely();

        var initialNone = registry.currentActivationObservation("tenant", "pipeline").await().indefinitely();
        var activation = registry.activateOnceIfCurrent(
            new ActivationOperationCommand("activate-a", releaseA, 1000), initialNone).await().indefinitely();
        var activeHead = registry.currentActivationObservation("tenant", "pipeline").await().indefinitely();
        assertEquals(CurrentActivationObservation.State.IDENTIFIED, activeHead.state());

        var command = new DeactivationOperationCommand("deactivate-a", "tenant", "pipeline", 2000);
        var receipt = registry.deactivateOnceIfCurrent(command, activeHead).await().indefinitely();

        assertEquals(1, receipt.schemaVersion());
        assertEquals("deactivate-a", receipt.operationKey());
        assertFalse(receipt.deactivationId().isBlank());
        assertEquals("tenant", receipt.tenantId());
        assertEquals("pipeline", receipt.pipelineId());
        assertEquals(activation.activationId(), receipt.deactivatedActivationId());
        assertEquals(releaseA.contractVersion(), receipt.deactivatedContractVersion());
        assertEquals(releaseA.releaseVersion(), receipt.deactivatedReleaseVersion());
        assertEquals(PipelineReleaseEvidence.from(releaseA), receipt.deactivatedReleaseIdentity());
        assertEquals(2000, receipt.deactivatedAtEpochMs());

        var observedAfter = registry.currentActivationObservation("tenant", "pipeline").await().indefinitely();
        assertEquals(CurrentActivationObservation.State.NONE, observedAfter.state());
        assertTrue(observedAfter.identifiedEvent().isEmpty());
        assertTrue(registry.active("tenant", "pipeline").await().indefinitely().isEmpty());

        var retainedA = registry.get("tenant", "pipeline", "release-a").await().indefinitely().orElseThrow();
        assertEquals(PipelineReleaseStatus.REGISTERED, retainedA.status());
        assertTrue(PipelineReleaseRecordMetadata.sameImmutableMetadata(releaseA, retainedA));
        var listed = registry.list("tenant", "pipeline").await().indefinitely();
        assertEquals(2, listed.size());
        assertTrue(listed.stream().allMatch(record -> record.status() == PipelineReleaseStatus.REGISTERED));
        assertEquals(bindingA, registry.getEntryBinding("tenant", "pipeline", releaseA.contractVersion(),
            releaseA.releaseVersion(), bindingA.entryId()).await().indefinitely().orElseThrow());
        assertEquals(activation, registry.getActivationOperation("tenant", "pipeline", "activate-a")
            .await().indefinitely().orElseThrow());
        assertEquals(receipt, registry.getDeactivationOperation("tenant", "pipeline", "deactivate-a")
            .await().indefinitely().orElseThrow());
        assertTrue(registry.getDeactivationOperation("other", "pipeline", "deactivate-a").await().indefinitely().isEmpty());
        assertTrue(registry.getDeactivationOperation("tenant", "other", "deactivate-a").await().indefinitely().isEmpty());
        assertTrue(registry.getDeactivationOperation("tenant", "pipeline", "unknown").await().indefinitely().isEmpty());
    }

    @Test
    void idempotentReplayReturnsOriginalReceiptAndAllowsReactivationFromNone() {
        var registry = new InMemoryPipelineReleaseRegistry();
        var releaseA = release("release-a", PipelineReleaseStatus.REGISTERED);
        var releaseB = release("release-b", PipelineReleaseStatus.REGISTERED);
        registry.register(releaseA).await().indefinitely();
        registry.register(releaseB).await().indefinitely();

        var initialNone = registry.currentActivationObservation("tenant", "pipeline").await().indefinitely();
        registry.activateOnceIfCurrent(new ActivationOperationCommand("act-a", releaseA, 1000), initialNone)
            .await().indefinitely();
        var headA = registry.currentActivationObservation("tenant", "pipeline").await().indefinitely();

        var deactivation = registry.deactivateOnceIfCurrent(
            new DeactivationOperationCommand("deact-a", "tenant", "pipeline", 2000), headA).await().indefinitely();
        var deactivatedNone = registry.currentActivationObservation("tenant", "pipeline").await().indefinitely();
        assertEquals(CurrentActivationObservation.State.NONE, deactivatedNone.state());

        assertThrows(IllegalStateException.class, () -> registry.activateOnceIfCurrent(
            new ActivationOperationCommand("stale-act-b", releaseB, 3000), headA).await().indefinitely());
        assertTrue(registry.getActivationOperation("tenant", "pipeline", "stale-act-b").await().indefinitely().isEmpty());

        var activationB = registry.activateOnceIfCurrent(
            new ActivationOperationCommand("act-b", releaseB, 3000), deactivatedNone).await().indefinitely();
        var headB = registry.currentActivationObservation("tenant", "pipeline").await().indefinitely();
        assertEquals(activationB.activationId(), headB.identifiedEvent().orElseThrow().activationId());

        // Replay of earlier deactivation returns its original receipt without deactivating release B.
        var replayed = registry.deactivateOnceIfCurrent(
            new DeactivationOperationCommand("deact-a", "tenant", "pipeline", 9000), headA).await().indefinitely();
        assertEquals(deactivation, replayed);
        assertEquals(headB, registry.currentActivationObservation("tenant", "pipeline").await().indefinitely());
        assertEquals("release-b", registry.active("tenant", "pipeline").await().indefinitely().orElseThrow().releaseVersion());

        // Reusing the same operation key with a different expected head fails closed.
        assertThrows(IllegalStateException.class, () -> registry.deactivateOnceIfCurrent(
            new DeactivationOperationCommand("deact-a", "tenant", "pipeline", 9000), headB).await().indefinitely());
        assertEquals(headB, registry.currentActivationObservation("tenant", "pipeline").await().indefinitely());
    }

    @Test
    void rejectsNoneLegacyUnknownForeignScopeStaleHeadAndForgedMetadata() {
        var registry = new InMemoryPipelineReleaseRegistry();
        var releaseA = release("release-a", PipelineReleaseStatus.REGISTERED);
        var releaseB = release("release-b", PipelineReleaseStatus.REGISTERED);
        registry.register(releaseA).await().indefinitely();
        registry.register(releaseB).await().indefinitely();

        var none = registry.currentActivationObservation("tenant", "pipeline").await().indefinitely();
        var cmd = new DeactivationOperationCommand("deact", "tenant", "pipeline", 2000);
        assertThrows(IllegalArgumentException.class, () -> registry.deactivateOnceIfCurrent(cmd, none).await().indefinitely());
        var unknown = new CurrentActivationObservation(1, "tenant", "pipeline",
            CurrentActivationObservation.State.LEGACY_UNKNOWN, Optional.empty());
        assertThrows(IllegalArgumentException.class, () -> registry.deactivateOnceIfCurrent(cmd, unknown).await().indefinitely());

        registry.activateOnceIfCurrent(new ActivationOperationCommand("act-a", releaseA, 1000), none).await().indefinitely();
        var headA = registry.currentActivationObservation("tenant", "pipeline").await().indefinitely();
        var foreignTenant = new CurrentActivationObservation(1, "other", "pipeline",
            CurrentActivationObservation.State.IDENTIFIED, headA.identifiedEvent());
        assertThrows(IllegalArgumentException.class, () -> registry.deactivateOnceIfCurrent(cmd, foreignTenant).await().indefinitely());

        var forgedTimestamp = new CurrentActivationObservation(1, "tenant", "pipeline",
            CurrentActivationObservation.State.IDENTIFIED, Optional.of(new CurrentActivationEvent(
                headA.identifiedEvent().orElseThrow().activationId(),
                releaseA.contractVersion(),
                releaseA.releaseVersion(),
                PipelineReleaseEvidence.from(releaseA),
                9999)));
        assertThrows(IllegalStateException.class, () -> registry.deactivateOnceIfCurrent(cmd, forgedTimestamp).await().indefinitely());

        registry.activateOnceIfCurrent(new ActivationOperationCommand("act-b", releaseB, 1500), headA).await().indefinitely();
        assertThrows(IllegalStateException.class, () -> registry.deactivateOnceIfCurrent(cmd, headA).await().indefinitely());
        assertEquals("release-b", registry.active("tenant", "pipeline").await().indefinitely().orElseThrow().releaseVersion());
        assertTrue(registry.getDeactivationOperation("tenant", "pipeline", "deact").await().indefinitely().isEmpty());

        var headB = registry.currentActivationObservation("tenant", "pipeline").await().indefinitely();
        registry.deactivateOnceIfCurrent(new DeactivationOperationCommand("deact-b", "tenant", "pipeline", 2500), headB)
            .await().indefinitely();
        assertThrows(IllegalStateException.class, () -> registry.deactivateOnceIfCurrent(
            new DeactivationOperationCommand("deact-b-again", "tenant", "pipeline", 2600), headB).await().indefinitely());
        assertTrue(registry.getDeactivationOperation("tenant", "pipeline", "deact-b-again").await().indefinitely().isEmpty());
    }

    @Test
    void forgedIdentifiedObservationCannotDeactivateLegacyUnknownHead() {
        var registry = new InMemoryPipelineReleaseRegistry();
        var releaseA = release("release-a", PipelineReleaseStatus.ACTIVE);
        registry.register(releaseA).await().indefinitely();
        assertEquals(CurrentActivationObservation.State.LEGACY_UNKNOWN,
            registry.currentActivationObservation("tenant", "pipeline").await().indefinitely().state());

        var forged = new CurrentActivationObservation(1, "tenant", "pipeline",
            CurrentActivationObservation.State.IDENTIFIED, Optional.of(new CurrentActivationEvent(
                "forged-id", releaseA.contractVersion(), releaseA.releaseVersion(),
                PipelineReleaseEvidence.from(releaseA), 1000)));
        assertThrows(IllegalStateException.class, () -> registry.deactivateOnceIfCurrent(
            new DeactivationOperationCommand("deact", "tenant", "pipeline", 2000), forged).await().indefinitely());
        assertEquals(CurrentActivationObservation.State.LEGACY_UNKNOWN,
            registry.currentActivationObservation("tenant", "pipeline").await().indefinitely().state());
        assertTrue(registry.getDeactivationOperation("tenant", "pipeline", "deact").await().indefinitely().isEmpty());
    }

    @Test
    void commandReceiptAndUnsupportedRegistriesEnforceValidationAndFailClosed() {
        assertThrows(IllegalArgumentException.class, () -> new DeactivationOperationCommand("", "tenant", "pipeline", 1));
        assertThrows(IllegalArgumentException.class, () -> new DeactivationOperationCommand("key", " ", "pipeline", 1));
        assertThrows(IllegalArgumentException.class, () -> new DeactivationOperationCommand("key", "tenant", "", 1));
        assertThrows(IllegalArgumentException.class, () -> new DeactivationOperationCommand("key", "tenant", "pipeline", 0));

        var releaseA = release("release-a", PipelineReleaseStatus.REGISTERED);
        var evidence = PipelineReleaseEvidence.from(releaseA);
        assertThrows(IllegalArgumentException.class, () -> new DeactivationOperationReceipt(
            2, "key", "deact", "tenant", "pipeline", "act", "contract", "release-a", evidence, 1000));
        assertThrows(IllegalArgumentException.class, () -> new DeactivationOperationReceipt(
            1, "key", "deact", "tenant", "other-pipeline", "act", "contract", "release-a", evidence, 1000));
        assertThrows(IllegalArgumentException.class, () -> new DeactivationOperationReceipt(
            1, "key", "deact", "tenant", "pipeline", "act", "contract", "release-a", evidence, 0));

        var registry = new InMemoryPipelineReleaseRegistry();
        assertThrows(IllegalArgumentException.class,
            () -> registry.getDeactivationOperation("tenant", "pipeline", " ").await().indefinitely());

        var observed = new CurrentActivationObservation(1, "tenant", "pipeline",
            CurrentActivationObservation.State.IDENTIFIED, Optional.of(new CurrentActivationEvent(
                "act", "contract", "release-a", evidence, 1000)));
        var cmd = new DeactivationOperationCommand("key", "tenant", "pipeline", 2000);
        for (PipelineReleaseRegistry unsupported : List.of(
            new FileBackedPipelineReleaseRegistry(directory),
            mock(PipelineReleaseRegistry.class, CALLS_REAL_METHODS))) {
            assertThrows(UnsupportedOperationException.class,
                () -> unsupported.deactivateOnceIfCurrent(cmd, observed).await().indefinitely());
            assertThrows(UnsupportedOperationException.class,
                () -> unsupported.getDeactivationOperation("tenant", "pipeline", "key").await().indefinitely());
        }
    }

    @Test
    void deactivatedHeadReturnsNoneOnAdminObservationAndNotFoundOnAdminActive() {
        var registry = new InMemoryPipelineReleaseRegistry();
        var releaseA = release("release-a", PipelineReleaseStatus.REGISTERED);
        var bindingA = entryBinding(releaseA);
        registry.register(releaseA).await().indefinitely();
        registry.registerEntryBinding(bindingA).await().indefinitely();
        var initialNone = registry.currentActivationObservation("tenant", "pipeline").await().indefinitely();
        registry.activateOnceIfCurrent(new ActivationOperationCommand("act-a", releaseA, 1000), initialNone)
            .await().indefinitely();
        var activeHead = registry.currentActivationObservation("tenant", "pipeline").await().indefinitely();
        registry.deactivateOnceIfCurrent(new DeactivationOperationCommand("deact-a", "tenant", "pipeline", 2000), activeHead)
            .await().indefinitely();

        var config = mock(PipelineOrchestratorConfig.class);
        var adminConfig = mock(PipelineOrchestratorConfig.AdminConfig.class);
        when(config.admin()).thenReturn(adminConfig);
        when(adminConfig.enabled()).thenReturn(true);
        when(adminConfig.adminToken()).thenReturn(Optional.of("token"));
        when(adminConfig.adminTokenRef()).thenReturn(Optional.empty());

        var admin = new HostedReleaseAdminResource();
        admin.orchestratorConfig = config;
        admin.releaseRegistry = registry;
        admin.releaseRegistrar = mock(PipelineReleaseRegistrar.class);
        admin.secretResolver = new LocalControlPlaneSecretResolver();

        var currentResource = new HostedCurrentActivationResource();
        currentResource.admin = admin;
        var currentResponse = currentResource.get("tenant", "pipeline", "Bearer token").await().indefinitely();
        assertEquals(200, currentResponse.getStatus());
        var observation = assertInstanceOf(CurrentActivationObservation.class, currentResponse.getEntity());
        assertEquals(CurrentActivationObservation.State.NONE, observation.state());
        assertEquals(404, admin.active("tenant", "pipeline", "Bearer token").await().indefinitely().getStatus());
        assertEquals(bindingA, registry.getEntryBinding("tenant", "pipeline", releaseA.contractVersion(),
            releaseA.releaseVersion(), bindingA.entryId()).await().indefinitely().orElseThrow());
    }

    private static PipelineReleaseRecord release(String version, PipelineReleaseStatus status) {
        var artifact = new PipelineReleaseArtifactDescriptor("archive", "lambda-zip", "s3://releases/" + version,
            "sha256:" + "a".repeat(64), List.of(), List.of());
        var entry = new PipelineReleaseDeployment.Entry("action", "archive", "module", ".",
            "com.example.Action", "AWS_DURABLE_ACTION", List.of());
        var deployment = new PipelineReleaseDeployment("aws-durable", List.of(entry), List.of(), null);
        var descriptor = new PipelineReleaseDescriptor(2, "pipeline", "contract", version,
            "archive", List.of(artifact), deployment);
        return new PipelineReleaseRecord("tenant", "pipeline", "contract", version, status,
            descriptor, artifact.artifactId(), artifact.digest(), artifact.uri(), 10, artifact.digest(),
            null, 1000, 1000, 0);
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
