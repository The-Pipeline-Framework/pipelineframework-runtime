package org.pipelineframework.awaitable;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.time.Duration;
import java.util.Map;
import java.util.Optional;

import org.junit.jupiter.api.Test;

import io.smallrye.mutiny.Uni;
import org.pipelineframework.orchestrator.ExecutionRecord;
import org.pipelineframework.orchestrator.ExecutionStateStore;
import org.pipelineframework.orchestrator.JsonDurablePayloadCodec;
import org.pipelineframework.orchestrator.PipelineBundleCapabilities;
import org.pipelineframework.orchestrator.PipelineBundleStepDescriptor;
import org.pipelineframework.orchestrator.release.PipelineContractDescriptor;
import org.pipelineframework.orchestrator.release.PipelineReleaseRecord;
import org.pipelineframework.orchestrator.release.PipelineReleaseRegistry;

class AwaitDurablePayloadResolverTest {

    @Test
    void resolvesThePinnedReleaseBindingAndRestoresTheExactCanonicalType() {
        ExecutionStateStore executionStore = mock(ExecutionStateStore.class);
        PipelineReleaseRegistry releases = mock(PipelineReleaseRegistry.class);
        AwaitCompletionDescriptorRegistry descriptors = mock(AwaitCompletionDescriptorRegistry.class);
        @SuppressWarnings("unchecked")
        ExecutionRecord<Object, Object> execution = mock(ExecutionRecord.class);
        when(execution.pipelineId()).thenReturn("payments");
        when(execution.contractVersion()).thenReturn("3");
        when(execution.releaseVersion()).thenReturn("release-7");
        when(executionStore.getExecution("tenant", "execution")).thenReturn(Uni.createFrom().item(Optional.of(execution)));

        PipelineContractDescriptor contract = new PipelineContractDescriptor(
            2, "payments", "3", "contract-hash", null, null, null, false, null,
            java.util.List.of(new PipelineBundleStepDescriptor(2, "branch-after-await", "internal", "ONE_TO_ONE",
                Decision.class.getName(), Decision.class.getName(), null, null,
                Map.of("transportType", "kafka", "runtimeDescriptor", pinnedDescriptorMetadata()))),
            PipelineBundleCapabilities.defaults(),
            Map.of(
                "Request", binding(Request.class, "request-fingerprint"),
                "Decision", binding(Decision.class, "decision-fingerprint")),
            "catalog-fingerprint");
        PipelineReleaseRecord release = mock(PipelineReleaseRecord.class);
        when(release.tenantId()).thenReturn("tenant");
        when(release.pipelineId()).thenReturn("payments");
        when(release.contractVersion()).thenReturn("3");
        when(release.releaseVersion()).thenReturn("release-7");
        when(release.contract()).thenReturn(contract);
        when(releases.get("tenant", "payments", "release-7")).thenReturn(Uni.createFrom().item(Optional.of(release)));

        AwaitDurablePayloadResolver resolver = new AwaitDurablePayloadResolver();
        resolver.executionStateStore = executionStore;
        resolver.releaseRegistry = releases;
        resolver.descriptors = descriptors;
        resolver.codec = new JsonDurablePayloadCodec();
        when(descriptors.descriptorByStepIdNow("await")).thenReturn(descriptor());
        AwaitInteractionRecord interaction = interaction();

        String encodedRequest = resolver.encode(interaction, AwaitDurablePayloadResolver.Slot.REQUEST, new Request("r-1"));
        String encodedResponse = resolver.encode(interaction, AwaitDurablePayloadResolver.Slot.RESPONSE, new Decision("approved"));

        Object restoredRequest = resolver.decode(interaction, AwaitDurablePayloadResolver.Slot.REQUEST, encodedRequest);
        Object restoredResponse = resolver.decode(interaction, AwaitDurablePayloadResolver.Slot.RESPONSE, encodedResponse);

        assertEquals(new Request("r-1"), assertInstanceOf(Request.class, restoredRequest));
        assertEquals(new Decision("approved"), assertInstanceOf(Decision.class, restoredResponse));
        assertTrue(encodedRequest.contains("\"canonicalTypeId\":\"Request\""));
        assertTrue(encodedResponse.contains("\"canonicalTypeId\":\"Decision\""));
    }

    @Test
    void refusesTypedDecodeFailureWithoutFallingBackToAMap() {
        AwaitDurablePayloadResolver resolver = resolverForPinnedRelease();
        String malformed = "{\"canonicalTypeId\":\"Decision\",\"typeExpressionFingerprint\":\"wrong\","
            + "\"catalogFingerprint\":\"catalog-fingerprint\",\"encoding\":\"json\",\"encodingVersion\":1,\"payload\":\"e30=\"}";

        assertThrows(IllegalStateException.class,
            () -> resolver.decode(interaction(), AwaitDurablePayloadResolver.Slot.RESPONSE, malformed));
    }

    @Test
    void legacyClassWrapperRestoresThroughThePinnedCanonicalBinding() {
        AwaitDurablePayloadResolver resolver = resolverForPinnedRelease();
        String legacy = "{\"_tpf_java_class\":\"untrusted.legacy.Decision\",\"_tpf_payload\":{\"status\":\"approved\"}}";

        Object restored = resolver.decodeLegacy(interaction(), AwaitDurablePayloadResolver.Slot.RESPONSE, legacy);

        assertEquals(new Decision("approved"), assertInstanceOf(Decision.class, restored));
    }

    @Test
    void leavesSchemaV1AwaitInteractionsOnTheirLegacyPayloadFormat() {
        ExecutionStateStore executionStore = mock(ExecutionStateStore.class);
        PipelineReleaseRegistry releases = mock(PipelineReleaseRegistry.class);
        @SuppressWarnings("unchecked")
        ExecutionRecord<Object, Object> execution = mock(ExecutionRecord.class);
        when(execution.pipelineId()).thenReturn("consumer-validation");
        when(execution.contractVersion()).thenReturn("1");
        when(execution.releaseVersion()).thenReturn("1");
        when(executionStore.getExecution(any(), any())).thenReturn(Uni.createFrom().item(Optional.of(execution)));
        PipelineReleaseRecord release = mock(PipelineReleaseRecord.class);
        when(release.tenantId()).thenReturn("tenant");
        when(release.pipelineId()).thenReturn("consumer-validation");
        when(release.contractVersion()).thenReturn("1");
        when(release.releaseVersion()).thenReturn("1");
        when(release.contract()).thenReturn(new PipelineContractDescriptor(
            1, "consumer-validation", "1", "contract", null, null, null, false, null,
            java.util.List.of(), PipelineBundleCapabilities.defaults()));
        when(releases.get(any(), any(), any())).thenReturn(Uni.createFrom().item(Optional.of(release)));
        AwaitDurablePayloadResolver resolver = new AwaitDurablePayloadResolver();
        resolver.executionStateStore = executionStore;
        resolver.releaseRegistry = releases;

        assertFalse(resolver.supportsTypedPayloads(interaction()));
    }

    @Test
    void reportsNoTypedPayloadCapabilityWhenTheWorkerDoesNotOwnTheExecution() {
        ExecutionStateStore executionStore = mock(ExecutionStateStore.class);
        AwaitInteractionRecord interaction = interaction();
        when(executionStore.getExecution(interaction.tenantId(), interaction.executionId()))
            .thenReturn(Uni.createFrom().item(Optional.empty()));
        AwaitDurablePayloadResolver resolver = new AwaitDurablePayloadResolver();
        resolver.executionStateStore = executionStore;

        assertFalse(resolver.supportsTypedPayloads(interaction));
    }

    @Test
    void preloadTreatsAMissingPinnedReleaseAsACacheWarmupMiss() {
        ExecutionStateStore executionStore = mock(ExecutionStateStore.class);
        PipelineReleaseRegistry releases = mock(PipelineReleaseRegistry.class);
        @SuppressWarnings("unchecked")
        ExecutionRecord<Object, Object> execution = mock(ExecutionRecord.class);
        when(execution.pipelineId()).thenReturn("payments");
        when(execution.contractVersion()).thenReturn("3");
        when(execution.releaseVersion()).thenReturn("release-7");
        when(executionStore.getExecution("tenant", "execution")).thenReturn(Uni.createFrom().item(Optional.of(execution)));
        when(releases.get("tenant", "payments", "release-7")).thenReturn(Uni.createFrom().item(Optional.empty()));
        AwaitDurablePayloadResolver resolver = new AwaitDurablePayloadResolver();
        resolver.executionStateStore = executionStore;
        resolver.releaseRegistry = releases;

        assertDoesNotThrow(() -> resolver.preload("tenant", "execution").await().indefinitely());
    }

    @Test
    void cachesPinnedExecutionCoordinatesAcrossTypedPayloadCapabilityChecks() {
        ExecutionStateStore executionStore = mock(ExecutionStateStore.class);
        PipelineReleaseRegistry releases = mock(PipelineReleaseRegistry.class);
        @SuppressWarnings("unchecked")
        ExecutionRecord<Object, Object> execution = mock(ExecutionRecord.class);
        when(execution.pipelineId()).thenReturn("payments");
        when(execution.contractVersion()).thenReturn("3");
        when(execution.releaseVersion()).thenReturn("release-7");
        when(executionStore.getExecution("tenant", "execution")).thenReturn(Uni.createFrom().item(Optional.of(execution)));
        PipelineReleaseRecord release = mock(PipelineReleaseRecord.class);
        when(release.tenantId()).thenReturn("tenant");
        when(release.pipelineId()).thenReturn("payments");
        when(release.contractVersion()).thenReturn("3");
        when(release.releaseVersion()).thenReturn("release-7");
        when(release.contract()).thenReturn(new PipelineContractDescriptor(
            2, "payments", "3", "contract", null, null, null, false, null,
            java.util.List.of(), PipelineBundleCapabilities.defaults(), Map.of(), "catalog"));
        when(releases.get("tenant", "payments", "release-7")).thenReturn(Uni.createFrom().item(Optional.of(release)));
        AwaitDurablePayloadResolver resolver = new AwaitDurablePayloadResolver();
        resolver.executionStateStore = executionStore;
        resolver.releaseRegistry = releases;

        assertTrue(resolver.supportsTypedPayloads(interaction()));
        assertTrue(resolver.supportsTypedPayloads(interaction()));

        verify(executionStore, times(1)).getExecution("tenant", "execution");
        verify(releases, times(1)).get("tenant", "payments", "release-7");
    }

    private static AwaitDurablePayloadResolver resolverForPinnedRelease() {
        return resolverForPinnedRelease(2);
    }

    private static AwaitDurablePayloadResolver resolverForPinnedRelease(int schemaVersion) {
        return resolverForPinnedRelease(schemaVersion, true);
    }

    private static AwaitDurablePayloadResolver resolverForPinnedRelease(int schemaVersion, boolean retainedMetadata) {
        ExecutionStateStore executionStore = mock(ExecutionStateStore.class);
        PipelineReleaseRegistry releases = mock(PipelineReleaseRegistry.class);
        @SuppressWarnings("unchecked")
        ExecutionRecord<Object, Object> execution = mock(ExecutionRecord.class);
        when(execution.pipelineId()).thenReturn("payments");
        when(execution.contractVersion()).thenReturn("3");
        when(execution.releaseVersion()).thenReturn("release-7");
        when(executionStore.getExecution(any(), any())).thenReturn(Uni.createFrom().item(Optional.of(execution)));
        PipelineContractDescriptor contract = new PipelineContractDescriptor(
            schemaVersion, "payments", "3", "contract-hash", null, null, null, false, null,
            java.util.List.of(new PipelineBundleStepDescriptor(2, "decision", "internal", "ONE_TO_ONE",
                "Request", "Decision", null, null, retainedMetadata
                    ? Map.of("transportType", "kafka", "runtimeDescriptor", pinnedDescriptorMetadata()) : Map.of())),
            PipelineBundleCapabilities.defaults(),
            schemaVersion == 1 ? Map.of() : Map.of("Decision", binding(Decision.class, "decision-fingerprint"), "Request", binding(Request.class, "request-fingerprint")),
            "catalog-fingerprint");
        PipelineReleaseRecord release = mock(PipelineReleaseRecord.class);
        when(release.tenantId()).thenReturn("tenant");
        when(release.pipelineId()).thenReturn("payments");
        when(release.contractVersion()).thenReturn("3");
        when(release.releaseVersion()).thenReturn("release-7");
        when(release.contract()).thenReturn(contract);
        when(releases.get(any(), any(), any())).thenReturn(Uni.createFrom().item(Optional.of(release)));
        AwaitDurablePayloadResolver resolver = new AwaitDurablePayloadResolver();
        resolver.executionStateStore = executionStore;
        resolver.releaseRegistry = releases;
        resolver.descriptors = mock(AwaitCompletionDescriptorRegistry.class);
        when(resolver.descriptors.descriptorByStepIdNow("await")).thenReturn(descriptor());
        resolver.codec = new JsonDurablePayloadCodec();
        return resolver;
    }

    @Test
    void legacyPersistenceRemainsUsableButPublicRequestReadRequiresRetainedTypeAuthority() {
        var resolver = resolverForPinnedRelease(1, false);
        var interaction = interaction().withPayloadSnapshots(new Request("legacy"), null);
        var stored = resolver.encode(interaction, AwaitDurablePayloadResolver.Slot.REQUEST, interaction.requestPayload());
        assertEquals(new Request("legacy"), resolver.decode(interaction, AwaitDurablePayloadResolver.Slot.REQUEST, stored));
        assertThrows(IllegalStateException.class, () -> resolver.canonicalRequestPayload(interaction));
    }

    @Test
    void materializedRequestUsesRetainedBindingWithEitherUnchangedOrNewerLoadedInputType() {
        for (int schemaVersion : new int[] {1, 2}) {
            for (Class<?> loadedType : java.util.List.of(Request.class, NewRequest.class)) {
                var resolver = resolverForPinnedRelease(schemaVersion);
                var loaded = new AwaitCompletionDescriptor("await", loadedType.getName(), Decision.class.getName(),
                    "ONE_TO_ONE", Duration.ofSeconds(30), "correlation", "kafka", Map.of(), java.util.List.of());
                when(resolver.descriptors.descriptorByStepIdNow("await")).thenReturn(loaded);

                var canonical = resolver.canonicalRequestPayload(interaction()
                    .withPayloadSnapshots(new Request("retained-request"), null));

                assertEquals(schemaVersion == 1 ? Request.class.getName() : "Request", canonical.canonicalTypeId());
                assertEquals(new Request("retained-request"), resolver.decodeEnvelope(interaction(),
                    AwaitDurablePayloadResolver.Slot.REQUEST, canonical));
            }
        }
    }

    @Test
    void serializedAwaitSlotsRoundTripWithoutLocalDescriptorOrProjection() {
        AwaitDurablePayloadResolver resolver = resolverForPinnedRelease();
        String typed = resolver.encode(interaction(), AwaitDurablePayloadResolver.Slot.RESPONSE, new Decision("approved"));
        var config = mock(org.pipelineframework.orchestrator.PipelineOrchestratorConfig.class);
        var controlPlane = mock(org.pipelineframework.orchestrator.PipelineOrchestratorConfig.ControlPlaneConfig.class);
        when(config.controlPlane()).thenReturn(controlPlane);
        when(controlPlane.payloadMaterialization()).thenReturn(
            org.pipelineframework.orchestrator.PipelineOrchestratorConfig.ControlPlaneConfig.PayloadMaterialization.SERIALIZED);
        resolver.orchestratorConfig = config;
        resolver.descriptors = null;
        var envelope = assertInstanceOf(org.pipelineframework.orchestrator.TypedDurablePayload.class,
            resolver.decode(interaction(), AwaitDurablePayloadResolver.Slot.RESPONSE, typed));
        assertEquals(typed, resolver.encode(interaction(), AwaitDurablePayloadResolver.Slot.RESPONSE, envelope));
        assertThrows(IllegalArgumentException.class,
            () -> resolver.encode(interaction(), AwaitDurablePayloadResolver.Slot.REQUEST, envelope));
        assertThrows(IllegalStateException.class, () -> resolver.decodeLegacy(interaction(),
            AwaitDurablePayloadResolver.Slot.RESPONSE, "{} {}"));
        assertThrows(IllegalStateException.class, () -> resolver.decode(interaction(),
            AwaitDurablePayloadResolver.Slot.RESPONSE, typed.replace("decision-fingerprint", "wrong")));
    }

    @Test
    void nonSerializedAwaitSlotsUseCompiledUnionDiscriminatorsAndKeepLegacyReadCompatibility() {
        ExecutionStateStore executionStore = mock(ExecutionStateStore.class);
        PipelineReleaseRegistry releases = mock(PipelineReleaseRegistry.class);
        @SuppressWarnings("unchecked")
        ExecutionRecord<Object, Object> execution = mock(ExecutionRecord.class);
        when(execution.pipelineId()).thenReturn("payments");
        when(execution.contractVersion()).thenReturn("3");
        when(execution.releaseVersion()).thenReturn("release-union");
        when(executionStore.getExecution("tenant", "execution")).thenReturn(Uni.createFrom().item(Optional.of(execution)));

        Map<String, Map<String, Object>> canonicalTypes = Map.of(
            "Request", binding(Request.class, "request-fingerprint"),
            "ExecuteLocal", binding(ExecuteLocal.class, "execute-local-fingerprint"),
            "Outcome", Map.of(
                "runtimeClass", Outcome.class.getName(),
                "definitionFingerprint", "outcome-fingerprint",
                "definition", Map.of(
                    "kind", "union",
                    "id", "Outcome",
                    "variants", java.util.List.of(Map.of(
                        "discriminator", "executeLocal",
                        "payload", Map.of("kind", "named", "id", "ExecuteLocal"))))));
        PipelineContractDescriptor contract = new PipelineContractDescriptor(
            2, "payments", "3", "contract-hash", null, null, null, false, null,
            java.util.List.of(new PipelineBundleStepDescriptor(2, "decision", "internal", "ONE_TO_ONE",
                "Request", "Outcome", null, null, Map.of())),
            PipelineBundleCapabilities.defaults(), canonicalTypes, "catalog-fingerprint");
        PipelineReleaseRecord release = mock(PipelineReleaseRecord.class);
        when(release.tenantId()).thenReturn("tenant");
        when(release.pipelineId()).thenReturn("payments");
        when(release.contractVersion()).thenReturn("3");
        when(release.releaseVersion()).thenReturn("release-union");
        when(release.contract()).thenReturn(contract);
        when(releases.get("tenant", "payments", "release-union")).thenReturn(Uni.createFrom().item(Optional.of(release)));

        AwaitDurablePayloadResolver resolver = new AwaitDurablePayloadResolver();
        resolver.executionStateStore = executionStore;
        resolver.releaseRegistry = releases;
        resolver.descriptors = mock(AwaitCompletionDescriptorRegistry.class);
        when(resolver.descriptors.descriptorByStepIdNow("await")).thenReturn(new AwaitCompletionDescriptor(
            "await", Request.class.getName(), Outcome.class.getName(), "ONE_TO_ONE",
            Duration.ofSeconds(30), "correlation", "kafka", Map.of(), java.util.List.of()));
        resolver.codec = new JsonDurablePayloadCodec();

        AwaitInteractionRecord interaction = new AwaitInteractionRecord("tenant", "execution", "await", 2,
            Outcome.class.getName(), "interaction", "correlation", null, "idem", 0, AwaitInteractionStatus.WAITING,
            null, null, "unit", 0, null, null, null, "kafka", Map.of(), 100_000L, 1L, 1L, 1_000L,
            Outcome.class.getName());

        ExecuteLocal value = new ExecuteLocal("approved");
        String encoded = resolver.encode(interaction, AwaitDurablePayloadResolver.Slot.RESPONSE, value);
        var encodedEnvelope = org.pipelineframework.orchestrator.TypedDurablePayload.fromSerializedBytes(
            encoded.getBytes(java.nio.charset.StandardCharsets.UTF_8)).orElseThrow();
        assertTrue(new String(encodedEnvelope.payload(), java.nio.charset.StandardCharsets.UTF_8)
            .contains("\"discriminator\":\"executeLocal\""));
        var compiledBinding = new org.pipelineframework.orchestrator.CanonicalPayloadBinding(
            "Outcome", "outcome-fingerprint", "catalog-fingerprint", Outcome.class);
        var workerEnvelope = resolver.codec.encode(
            value, org.pipelineframework.orchestrator.CompiledDurablePayloadPlan.compile(compiledBinding, canonicalTypes));
        assertTrue(new String(workerEnvelope.payload(), java.nio.charset.StandardCharsets.UTF_8)
            .contains("\"discriminator\":\"executeLocal\""));
        assertEquals(value, resolver.decode(interaction, AwaitDurablePayloadResolver.Slot.RESPONSE, encoded));
        assertEquals(value, resolver.decodeEnvelope(interaction, AwaitDurablePayloadResolver.Slot.RESPONSE, workerEnvelope));

        var legacyEnvelope = resolver.codec.encode(value, compiledBinding);
        assertTrue(new String(legacyEnvelope.payload(), java.nio.charset.StandardCharsets.UTF_8)
            .contains("\"discriminator\":\"ExecuteLocal\""));
        assertEquals(value, resolver.decodeEnvelope(interaction, AwaitDurablePayloadResolver.Slot.RESPONSE, legacyEnvelope));

        var forgedEnvelope = new org.pipelineframework.orchestrator.TypedDurablePayload(
            workerEnvelope.canonicalTypeId(), workerEnvelope.typeExpressionFingerprint(), workerEnvelope.catalogFingerprint(),
            workerEnvelope.encoding(), workerEnvelope.encodingVersion(),
            new String(workerEnvelope.payload(), java.nio.charset.StandardCharsets.UTF_8)
                .replace("\"discriminator\":\"executeLocal\"", "\"discriminator\":\"forged\"")
                .getBytes(java.nio.charset.StandardCharsets.UTF_8));
        assertThrows(IllegalStateException.class,
            () -> resolver.decodeEnvelope(interaction, AwaitDurablePayloadResolver.Slot.RESPONSE, forgedEnvelope));
    }

    private static Map<String, Object> pinnedDescriptorMetadata() {
        return Map.of("schemaVersion", 1, "stepId", "await",
            "inputTypeId", Request.class.getName(), "outputTypeId", Decision.class.getName(),
            "transportInputTypeId", Request.class.getName(), "transportOutputTypeId", Decision.class.getName(),
            "canonicalInputTypeId", "Request", "canonicalOutputTypeId", "Decision",
            "completionPayloadTypeId", "Decision", "requestAwareCompletion", false);
    }

    private static Map<String, Object> binding(Class<?> type, String fingerprint) {
        return Map.of("runtimeClass", type.getName(), "definitionFingerprint", fingerprint,
            "definition", Map.of("kind", "record", "id", type.getSimpleName(), "fields",
                java.util.Arrays.stream(type.getRecordComponents()).map(component -> Map.of(
                    "name", component.getName(), "presence", "REQUIRED", "nullability", "NON_NULL",
                    "type", Map.of("kind", "scalar", "id", "string"))).toList()));
    }

    private static AwaitInteractionRecord interaction() {
        return new AwaitInteractionRecord("tenant", "execution", "await", 2, Decision.class.getName(), "interaction",
            "correlation", null, "idem", 0, AwaitInteractionStatus.WAITING, null, null, "unit", 0, null, null,
            null, "kafka", Map.of(), 100_000L, 1L, 1L, 1_000L, Decision.class.getName());
    }

    private static AwaitCompletionDescriptor descriptor() {
        return new AwaitCompletionDescriptor("await", Request.class.getName(), Decision.class.getName(),
            "ONE_TO_ONE", Duration.ofSeconds(30), "correlation", "kafka", Map.of(), java.util.List.of());
    }

    private record Request(String id) { }
    private record NewRequest(String id, String extra) { }
    private record Decision(String status) { }
    public sealed interface Outcome permits ExecuteLocal { }
    public record ExecuteLocal(String status) implements Outcome { }
}
