package org.pipelineframework.aws.durable;

import java.io.ByteArrayInputStream;
import java.nio.charset.StandardCharsets;
import java.util.Optional;
import org.junit.jupiter.api.Test;
import org.pipelineframework.orchestrator.JsonTransitionPayloadCodec;
import org.pipelineframework.orchestrator.release.PipelineContractDescriptorLoader;
import static org.assertj.core.api.Assertions.*;
import static org.mockito.Mockito.*;

class CompiledAwsDurableInputDecoderTest {
    /** Exercises type, encoding and missing-contract handling for a flat pipeline. */
    @Test void compilerSelectsActualInputTypeAndCodecRejectsWrongEncoding() {
        var decoder = new CompiledAwsDurableInputDecoder();
        decoder.contracts = mock(PipelineContractDescriptorLoader.class);
        decoder.codec = new JsonTransitionPayloadCodec();
        var contract = new PipelineContractDescriptorLoader().load(new ByteArrayInputStream("""
            {"schemaVersion":1,"pipelineId":"arbitrary.app","contractVersion":"sha","contractHash":"sha","steps":[
            {"index":0,"authoredName":"one","runtimeClass":"arbitrary.One","clientClass":"arbitrary.OneClient","cardinality":"ONE_TO_ONE","inputTypeId":"java.lang.String","outputTypeId":"java.lang.String"}]}
            """.getBytes(StandardCharsets.UTF_8)));
        when(decoder.contracts.load()).thenReturn(Optional.of(contract));
        assertThat(decoder.decode("""
            {"payloadTypeId":"java.lang.String","payloadEncoding":"application/tpf-transition+json","payload":"\\\"hello\\\""}
            """)).isEqualTo("hello");
        assertThatThrownBy(() -> decoder.decode("""
            {"payloadTypeId":"java.lang.Integer","payloadEncoding":"application/tpf-transition+json","payload":"1"}
            """)).isInstanceOf(IllegalArgumentException.class).hasMessageContaining("compiled entry type");
        assertThatThrownBy(() -> decoder.decode("""
            {"payloadTypeId":"java.lang.String","payloadEncoding":"json","payload":"\\\"hello\\\""}
            """)).isInstanceOf(IllegalArgumentException.class).hasMessageContaining("encoding");
        when(decoder.contracts.load()).thenReturn(Optional.empty());
        assertThatThrownBy(() -> decoder.decode("{}")).isInstanceOf(IllegalStateException.class).hasMessageContaining("Contract");
    }

    /** Resolves the root input when a child invocation precedes the first root direct step. */
    @Test void decodesComposedRootInputBeforeDownstreamDirectStep() {
        var decoder = new CompiledAwsDurableInputDecoder();
        decoder.contracts = mock(PipelineContractDescriptorLoader.class);
        decoder.codec = new JsonTransitionPayloadCodec();
        var contract = new PipelineContractDescriptorLoader().load(new ByteArrayInputStream("""
            {"schemaVersion":3,"pipelineId":"arbitrary.app","contractVersion":"sha","contractHash":"sha",
             "canonicalTypes":{"Request":{"runtimeClass":"java.lang.String"}},
             "steps":[
               {"index":0,"authoredName":"finish","cardinality":"ONE_TO_ONE",
                "inputTypeId":"java.lang.Integer","outputTypeId":"java.lang.Integer"},
               {"index":1,"authoredName":"convert","cardinality":"ONE_TO_ONE",
                "inputTypeId":"java.lang.String","outputTypeId":"java.lang.Integer"}],
             "composition":{"rootDefinitionId":"$root","definitions":[
               {"definitionId":"child","definitionFingerprint":"child-sha",
                "inputContractId":"Request","outputContractId":"Number",
                "nodes":[{"index":0,"nodeId":"convert","kind":"direct","cardinality":"ONE_TO_ONE",
                          "inputContractId":"Request","outputContractId":"Number"}],
                "continuations":[{"nodeId":"convert","kind":"RETURN"}]},
               {"definitionId":"$root","definitionFingerprint":"root-sha",
                "inputContractId":"Request","outputContractId":"Number",
                "nodes":[{"index":0,"nodeId":"invoke","kind":"pipeline","cardinality":"ONE_TO_ONE",
                          "inputContractId":"Request","outputContractId":"Number","targetDefinitionId":"child"},
                         {"index":1,"nodeId":"finish","kind":"direct","cardinality":"ONE_TO_ONE",
                          "inputContractId":"Number","outputContractId":"Number"}],
                "continuations":[{"nodeId":"invoke","kind":"NEXT_LOCAL","nextNodeId":"finish"},
                                 {"nodeId":"finish","kind":"ROOT_TERMINAL"}]}]}}
            """.getBytes(StandardCharsets.UTF_8)));
        when(decoder.contracts.load()).thenReturn(Optional.of(contract));

        assertThat(decoder.decode("""
            {"payloadTypeId":"java.lang.String","payloadEncoding":"application/tpf-transition+json","payload":"\\\"hello\\\""}
            """)).isEqualTo("hello");
        assertThatThrownBy(() -> decoder.decode("""
            {"payloadTypeId":"java.lang.Integer","payloadEncoding":"application/tpf-transition+json","payload":"1"}
            """)).isInstanceOf(IllegalArgumentException.class).hasMessageContaining("compiled entry type");
    }

    @Test void decodesCanonicalV3EntryWithTplWrapperAndNestedUnionInTypedMode() {
        var decoder = new CompiledAwsDurableInputDecoder();
        decoder.contracts = mock(PipelineContractDescriptorLoader.class);
        decoder.codec = new JsonTransitionPayloadCodec();
        String contractJson = """
            {"schemaVersion":3,"pipelineId":"arbitrary.app","contractVersion":"sha","contractHash":"sha",
             "canonicalCatalogFingerprint":"catalog-sha",
             "rootBoundary":{"schemaVersion":1,"inputCanonicalTypeId":"Submission","outputCanonicalTypeId":"Submission"},
             "canonicalTypes":{
               "Email":{"runtimeClass":"%s","definitionFingerprint":"email-fp",
                 "definition":{"id":"Email","kind":"wrapper","wraps":{"kind":"scalar","id":"string"}}},
               "Approved":{"runtimeClass":"%s","definitionFingerprint":"approved-fp",
                 "definition":{"id":"Approved","kind":"record","fields":[
                   {"name":"note","presence":"REQUIRED","nullability":"NON_NULL","type":{"kind":"scalar","id":"string"}}]}},
               "Outcome":{"runtimeClass":"%s","definitionFingerprint":"outcome-fp",
                 "definition":{"id":"Outcome","kind":"union","variants":[
                   {"discriminator":"approved","payload":{"kind":"named","id":"Approved"}}]}},
               "Submission":{"runtimeClass":"%s","definitionFingerprint":"submission-fp",
                 "definition":{"id":"Submission","kind":"record","fields":[
                   {"name":"email","presence":"REQUIRED","nullability":"NON_NULL","type":{"kind":"named","id":"Email"}},
                   {"name":"outcome","presence":"REQUIRED","nullability":"NON_NULL","type":{"kind":"named","id":"Outcome"}}]}}
             },
             "steps":[{"index":0,"authoredName":"submit","cardinality":"ONE_TO_ONE",
               "inputTypeId":"Submission","outputTypeId":"Submission"}]}
            """.formatted(
                Email.class.getName(),
                Approved.class.getName(),
                Outcome.class.getName(),
                Submission.class.getName());
        var contract = new PipelineContractDescriptorLoader().load(
            new ByteArrayInputStream(contractJson.getBytes(StandardCharsets.UTF_8)));
        when(decoder.contracts.load()).thenReturn(Optional.of(contract));

        String inputJson = """
            {"payloadTypeId":"%s","payloadEncoding":"application/tpf-transition+json",
             "payload":"{\\"email\\":\\"ada@example.com\\",\\"outcome\\":{\\"discriminator\\":\\"approved\\",\\"value\\":{\\"note\\":\\"ok\\"}}}"}
            """.formatted(Submission.class.getName());

        Object decoded = decoder.decode(inputJson);
        assertThat(decoded).isEqualTo(new Submission(new Email("ada@example.com"), new Outcome.Approved(new Approved("ok"))));
    }

    public record Email(String value) { }
    public record Approved(String note) { }
    public sealed interface Outcome permits Outcome.Approved {
        String discriminator();
        record Approved(CompiledAwsDurableInputDecoderTest.Approved value) implements Outcome {
            @Override public String discriminator() { return "approved"; }
        }
    }
    public record Submission(Email email, Outcome outcome) { }
}
