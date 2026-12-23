package org.pipelineframework.aws.durable;

import java.util.Map;
import java.nio.charset.StandardCharsets;

import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;
import io.quarkus.arc.DefaultBean;
import org.pipelineframework.config.pipeline.PipelineJson;
import org.pipelineframework.orchestrator.CanonicalPayloadBinding;
import org.pipelineframework.orchestrator.CanonicalPayloadRuntimeClassLoader;
import org.pipelineframework.orchestrator.CompiledDurablePayloadPlan;
import org.pipelineframework.orchestrator.JsonTransitionPayloadCodec;
import org.pipelineframework.orchestrator.SerializedTransitionPayload;
import org.pipelineframework.orchestrator.TransitionPayloadCodec;
import org.pipelineframework.orchestrator.release.PipelineContractDescriptor;
import org.pipelineframework.orchestrator.release.PipelineContractDescriptorLoader;

/** Generic input boundary: compiler metadata, never application-specific decoder source, selects the type. */
@DefaultBean
@ApplicationScoped
public class CompiledAwsDurableInputDecoder implements AwsDurableInputDecoder {
    @Inject PipelineContractDescriptorLoader contracts;
    @Inject TransitionPayloadCodec codec;
    @Inject org.pipelineframework.orchestrator.PipelineOrchestratorConfig config;
    /** Decodes a typed payload only when it matches the compiled pipeline entry contract. */
    @Override public Object decode(String inputJson) {
        if (config != null && config.controlPlane().payloadMaterialization()
            == org.pipelineframework.orchestrator.PipelineOrchestratorConfig.ControlPlaneConfig.PayloadMaterialization.SERIALIZED) {
            return org.pipelineframework.orchestrator.TypedDurablePayload.fromSerializedBytes(
                inputJson.getBytes(StandardCharsets.UTF_8)).orElseThrow(() ->
                    new IllegalArgumentException("Input is not a canonical TPF payload"));
        }
        var contract = contracts.load().orElseThrow(() -> new IllegalStateException("Compiled input Contract is unavailable"));
        String entryContract = entryContractId(contract);
        String entryType = entryType(contract, entryContract);
        try {
            var payload = PipelineJson.mapper().readValue(inputJson, SerializedTransitionPayload.class);
            if (!entryType.equals(payload.payloadTypeId())) {
                throw new IllegalArgumentException("Input type does not match the compiled entry type");
            }
            if (codec instanceof JsonTransitionPayloadCodec
                && JsonTransitionPayloadCodec.ENCODING.equals(payload.payloadEncoding())
                && hasCanonicalDefinition(contract, entryContract)) {
                return decodeCanonicalEntry(contract, entryContract, entryType, payload.payload());
            }
            return codec.decode(payload);
        } catch (tools.jackson.core.JacksonException malformed) { throw new IllegalArgumentException("Input is not a typed TPF payload", malformed); }
    }

    private static boolean hasCanonicalDefinition(PipelineContractDescriptor contract, String entryContract) {
        if (entryContract == null || entryContract.isBlank() || contract.canonicalTypes().isEmpty()) {
            return false;
        }
        Map<String, Object> binding = contract.canonicalTypes().get(entryContract);
        return binding != null && binding.get("definition") instanceof Map<?, ?>;
    }

    private static Object decodeCanonicalEntry(
        PipelineContractDescriptor contract,
        String entryContract,
        String entryType,
        String rawPayload
    ) {
        try {
            Class<?> runtimeClass = CanonicalPayloadRuntimeClassLoader.load(
                entryType, org.pipelineframework.config.pipeline.PipelineResources.resolveClassLoader());
            Map<String, Object> bindingDef = contract.canonicalTypes().getOrDefault(entryContract, Map.of());
            String defFp = bindingDef.get("definitionFingerprint") instanceof String fp && !fp.isBlank()
                ? fp : entryContract;
            String catalogFp = contract.canonicalCatalogFingerprint() != null
                && !contract.canonicalCatalogFingerprint().isBlank()
                ? contract.canonicalCatalogFingerprint() : contract.contractHash();
            var binding = new CanonicalPayloadBinding(entryContract, defFp, catalogFp, runtimeClass);
            var plan = CompiledDurablePayloadPlan.compile(binding, contract.canonicalTypes());
            return plan.reader().readValue(rawPayload);
        } catch (ClassNotFoundException e) {
            throw new IllegalArgumentException("Compiled entry class is unavailable: " + entryType, e);
        }
    }

    /** Resolves the root input's canonical contract identity, with a first-step fallback for flat contracts. */
    private static String entryContractId(PipelineContractDescriptor contract) {
        if (!contract.rootBoundary().isEmpty()
            && contract.rootBoundary().get("inputCanonicalTypeId") instanceof String rootInput
            && !rootInput.isBlank()) {
            return rootInput;
        }
        var composition = contract.composition();
        if (composition.present()) {
            return composition.definition(composition.rootDefinitionId()).inputContractId();
        }
        if (contract.steps().isEmpty()) {
            throw new IllegalStateException("Compiled input entry is unavailable");
        }
        return contract.steps().getFirst().inputTypeId();
    }

    /** Resolves the root input's Java type, with a first-step fallback for flat contracts. */
    private static String entryType(PipelineContractDescriptor contract, String entryContract) {
        var binding = contract.canonicalTypes().getOrDefault(entryContract, Map.of());
        return binding.get("runtimeClass") instanceof String runtimeClass && !runtimeClass.isBlank()
            ? runtimeClass : entryContract;
    }
}
