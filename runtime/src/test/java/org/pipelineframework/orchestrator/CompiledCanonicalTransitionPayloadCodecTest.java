package org.pipelineframework.orchestrator;

import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import org.junit.jupiter.api.Test;
import org.pipelineframework.context.PipelineContext;
import org.pipelineframework.orchestrator.release.PipelineContractDescriptor;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

class CompiledCanonicalTransitionPayloadCodecTest {
    private final JsonTransitionPayloadCodec framing = new JsonTransitionPayloadCodec();

    @Test
    void explicitAliasesRemainDistinctEvenWhenTheirJavaRealizationIsIdentical() {
        var codec = codec("Primary", "Secondary");
        var encoded = codec.encode(new Value("test"));
        var envelope = (TypedDurablePayload) framing.decode(encoded);
        assertEquals("Secondary", envelope.canonicalTypeId());
        assertTrue(codec.containsCanonicalPayload(encoded));
        assertThrows(IllegalArgumentException.class, () -> codec.decode(encoded));
        assertEquals(new Value("test"), codec("Secondary", "Primary").decode(encoded));
        assertThrows(IllegalArgumentException.class, () -> codec(Value.class.getName(), "Primary"));
    }

    @Test
    void uniqueHistoricalJavaBoundaryMetadataRetainsCanonicalIdentity() {
        var contract = contract(Map.of("Primary", definition("primary")));
        var codec = new CompiledCanonicalTransitionPayloadCodec(framing, contract, Value.class.getName(), Value.class.getName());
        var encoded = codec.encode(new Value("test"));
        assertEquals("Primary", ((TypedDurablePayload) framing.decode(encoded)).canonicalTypeId());
        assertEquals(new Value("test"), codec.decode(encoded));
    }

    @Test
    void preservesSingleBusinessCollectionVersusMultiInputAndRequestPolicy() {
        var codec = codec("Primary", "Primary");
        var policy = new PipelineContext("release-a", "REPLAY", "BYPASS");
        var items = List.of(new Value("one"), new Value("two"));
        for (var shape : ExecutionInputShape.values()) {
            var path = org.pipelineframework.invocation.PipelineInvocationContext.root(3).atStep(0)
                .enterRecursive("$root", "Continue").atStep(1).path();
            var snapshot = new ExecutionInputSnapshot(shape, items, Optional.of(policy), Optional.of(path));
            var encoded = codec.encode(snapshot);
            var framed = (ExecutionInputSnapshot) framing.decode(encoded);
            if (shape == ExecutionInputShape.MULTI) {
                assertInstanceOf(List.class, framed.payload());
                assertEquals(2, ((List<?>) framed.payload()).size());
            } else {
                assertEquals("List<Primary>", ((TypedDurablePayload) framed.payload()).canonicalTypeId());
            }
            assertEquals(snapshot, codec.decode(encoded));
        }
        assertEquals(List.of(), codec.decode(codec.encode(List.of())));
        assertThrows(IllegalArgumentException.class, () -> codec.encode(List.of(new Value("one"), "foreign")));
    }

    @Test
    void rejectsMixedUnframedValuesAndMalformedCanonicalBytes() {
        var codec = codec("Primary", "Primary");
        var typed = (TypedDurablePayload) framing.decode(codec.encode(new Value("one")));
        assertThrows(IllegalArgumentException.class,
            () -> codec.decode(framing.encode(List.of(typed, new Value("unframed")))));
        assertThrows(IllegalArgumentException.class, () -> codec.decode(framing.encode(new Value("unframed"))));
        for (String bytes : List.of("not-json", "null", "{\"text\":\"one\"} {}", "[1]")) {
            var invalid = new TypedDurablePayload(typed.canonicalTypeId(), typed.typeExpressionFingerprint(),
                typed.catalogFingerprint(), typed.encoding(), typed.encodingVersion(), bytes.getBytes(StandardCharsets.UTF_8));
            assertThrows(IllegalArgumentException.class, () -> codec.decode(framing.encode(invalid)));
        }
    }

    @Test
    void validatesCatalogFingerprintEncodingAndVersionBeforeMaterializing() {
        var codec = codec("Primary", "Primary");
        var typed = (TypedDurablePayload) framing.decode(codec.encode(new Value("one")));
        for (var invalid : List.of(
            new TypedDurablePayload("Primary", "foreign", "catalog", typed.encoding(), 1, typed.payload()),
            new TypedDurablePayload("Primary", "primary", "foreign", typed.encoding(), 1, typed.payload()),
            new TypedDurablePayload("Primary", "primary", "catalog", "foreign", 1, typed.payload()),
            new TypedDurablePayload("Primary", "primary", "catalog", typed.encoding(), 2, typed.payload()))) {
            assertThrows(IllegalArgumentException.class, () -> codec.decode(framing.encode(invalid)));
        }
        assertThrows(IllegalArgumentException.class,
            () -> codec.decode(new SerializedTransitionPayload("x", "invalid", "{}")));
    }

    @Test
    void preselectionNeedsNoCanonicalBoundaryAndDoesNotHideMalformedEnvelope() {
        assertFalse(CompiledCanonicalTransitionPayloadCodec.containsCanonicalPayload(framing, framing.encode("legacy")));
        var malformed = Map.of("canonicalTypeId", "Primary", "encodingVersion", 0);
        assertTrue(CompiledCanonicalTransitionPayloadCodec.containsCanonicalPayload(framing, framing.encode(malformed)));
        assertThrows(IllegalArgumentException.class, () -> codec("Primary", "Primary").decode(framing.encode(malformed)));
    }

    @Test
    void classFreeCanonicalBoundaryValidatesSchemaWithoutLoadingRuntimeClass() {
        Map<String, Object> classFreeDef = Map.of(
            "definitionFingerprint", "fp-order",
            "definition", Map.of("kind", "record", "id", "OrderRecord", "fields", List.of(
                Map.of("name", "orderId", "presence", "REQUIRED", "nullability", "NON_NULL",
                    "type", Map.of("kind", "scalar", "id", "string")),
                Map.of("name", "amountCents", "presence", "REQUIRED", "nullability", "NON_NULL",
                    "type", Map.of("kind", "scalar", "id", "int32")))));
        var contract = contract(Map.of("OrderRecord", classFreeDef));
        var codec = new CompiledCanonicalTransitionPayloadCodec(framing, contract, "OrderRecord", "OrderRecord");

        var valid = new TypedDurablePayload(
            "OrderRecord", "fp-order", "catalog", JsonDurablePayloadCodec.ENCODING,
            JsonDurablePayloadCodec.ENCODING_VERSION,
            "{\"amountCents\":1500,\"orderId\":\"ord-1\"}".getBytes(StandardCharsets.UTF_8));
        var encoded = codec.encode(valid);
        var decoded = assertInstanceOf(TypedDurablePayload.class, codec.decode(encoded));
        assertEquals("OrderRecord", decoded.canonicalTypeId());
        assertEquals("{\"amountCents\":1500,\"orderId\":\"ord-1\"}",
            new String(decoded.payload(), StandardCharsets.UTF_8));

        // Class-free collection support
        var encodedList = codec.encode(List.of(valid));
        var decodedList = assertInstanceOf(TypedDurablePayload.class, codec.decode(encodedList));
        assertEquals("List<OrderRecord>", decodedList.canonicalTypeId());

        // Rejects raw POJOs, wrong type/fingerprint, and invalid canonical schema
        assertThrows(IllegalArgumentException.class, () -> codec.encode(new Value("not-canonical")));
        var badSchema = new TypedDurablePayload(
            "OrderRecord", "fp-order", "catalog", JsonDurablePayloadCodec.ENCODING,
            JsonDurablePayloadCodec.ENCODING_VERSION,
            "{\"orderId\":\"ord-1\",\"amountCents\":\"not-an-int\"}".getBytes(StandardCharsets.UTF_8));
        assertThrows(IllegalArgumentException.class, () -> codec.encode(badSchema));
        assertThrows(IllegalArgumentException.class, () -> codec.decode(framing.encode(badSchema)));
    }

    private CompiledCanonicalTransitionPayloadCodec codec(String input, String output) {
        return new CompiledCanonicalTransitionPayloadCodec(framing,
            contract(Map.of("Primary", definition("primary"), "Secondary", definition("secondary"))), input, output);
    }

    private static PipelineContractDescriptor contract(Map<String, Map<String, Object>> definitions) {
        var contract = mock(PipelineContractDescriptor.class);
        when(contract.canonicalTypes()).thenReturn(definitions);
        when(contract.canonicalCatalogFingerprint()).thenReturn("catalog");
        return contract;
    }

    private static Map<String, Object> definition(String fingerprint) {
        return Map.of("runtimeClass", Value.class.getName(), "definitionFingerprint", fingerprint,
            "definition", Map.of("kind", "record", "id", fingerprint.equals("primary") ? "Primary" : "Secondary", "fields",
                List.of(Map.of("name", "text", "presence", "REQUIRED", "nullability", "NON_NULL", "type", Map.of("kind", "scalar", "id", "string")))));
    }

    public record Value(String text) { }

    @Test
    void compiledDiscriminatorsBelongToTheDeclaredUnionIncludingNestedValues() {
        var definitions = Map.of(
            "Choice", unionDefinition("Choice", Choice.class, "executeLocal"),
            "Alternative", unionDefinition("Alternative", Alternative.class, "runAgain"),
            "ExecuteLocal", recordDefinition("ExecuteLocal", ExecuteLocal.class, "text", "string", "scalar"),
            "Result", recordDefinition("Result", Result.class, "choice", "Choice", "named"));
        var contract = contract(definitions);
        var choice = new ExecuteLocal("payload");
        for (String type : List.of("Choice", "Alternative")) {
            var codec = new CompiledCanonicalTransitionPayloadCodec(framing, contract, type, type);
            var encoded = codec.encode(choice);
            assertEquals(choice, codec.decode(encoded));
            var body = new String(((TypedDurablePayload) framing.decode(encoded)).payload(), StandardCharsets.UTF_8);
            assertTrue(body.contains(type.equals("Choice") ? "executeLocal" : "runAgain"), body);
            var typed = (TypedDurablePayload) framing.decode(encoded);
            var tampered = new TypedDurablePayload(typed.canonicalTypeId(), typed.typeExpressionFingerprint(),
                typed.catalogFingerprint(), typed.encoding(), typed.encodingVersion(),
                body.replace(type.equals("Choice") ? "executeLocal" : "runAgain", "forged").getBytes(StandardCharsets.UTF_8));
            assertThrows(IllegalArgumentException.class, () -> codec.decode(framing.encode(tampered)));
        }
        var nested = new CompiledCanonicalTransitionPayloadCodec(framing, contract, "Result", "Result");
        assertEquals(new Result(choice), nested.decode(nested.encode(new Result(choice))));
    }

    @Test
    void releaseScopedDurablePlansRetainCompiledDiscriminators() {
        var binding = new CanonicalPayloadBinding("Choice", "choice", "catalog", Choice.class);
        var definitions = Map.of(
            "Choice", unionDefinition("Choice", Choice.class, "executeLocal"),
            "ExecuteLocal", recordDefinition("ExecuteLocal", ExecuteLocal.class, "text", "string", "scalar"));
        var registry = new DurablePayloadPlanRegistry();
        var release = new DurablePayloadReleaseCoordinate("pipeline", "contract", "release");
        registry.activate(release, Map.of("choice", binding), definitions);
        var plan = registry.plan(release, "choice");
        var codec = new JsonDurablePayloadCodec();
        var value = new ExecuteLocal("durable");
        var payload = codec.encode(value, plan);
        assertTrue(new String(payload.payload(), StandardCharsets.UTF_8).contains("\"discriminator\":\"executeLocal\""));
        assertEquals(value, codec.decode(payload, plan));
        var historical = codec.encode(value, binding);
        assertTrue(new String(historical.payload(), StandardCharsets.UTF_8).contains("\"discriminator\":\"ExecuteLocal\""));
        assertEquals(value, codec.decode(historical, plan));
        var forged = new TypedDurablePayload(historical.canonicalTypeId(), historical.typeExpressionFingerprint(),
            historical.catalogFingerprint(), historical.encoding(), historical.encodingVersion(),
            new String(historical.payload(), StandardCharsets.UTF_8).replace("\"discriminator\":\"ExecuteLocal\"", "\"discriminator\":\"forged\"")
                .getBytes(StandardCharsets.UTF_8));
        assertThrows(IllegalArgumentException.class, () -> codec.decode(forged, plan));
    }

    @Test
    void aliasesSharingAJavaUnionUseOnlyTheSelectedCanonicalGraph() {
        var contract = contract(Map.of(
            "Choice", unionDefinition("Choice", Choice.class, "executeLocal"),
            "ChoiceAlias", unionDefinition("ChoiceAlias", Choice.class, "anotherName"),
            "ExecuteLocal", recordDefinition("ExecuteLocal", ExecuteLocal.class, "text", "string", "scalar"),
            "Result", recordDefinition("Result", Result.class, "choice", "Choice", "named")));
        var value = new ExecuteLocal("selected");
        for (String type : List.of("Choice", "ChoiceAlias")) {
            var codec = new CompiledCanonicalTransitionPayloadCodec(framing, contract, type, type);
            var encoded = codec.encode(value);
            assertEquals(value, codec.decode(encoded));
            var body = new String(((TypedDurablePayload) framing.decode(encoded)).payload(), StandardCharsets.UTF_8);
            assertTrue(body.contains(type.equals("Choice") ? "executeLocal" : "anotherName"));
            assertEquals(List.of(value), codec.decode(codec.encode(List.of(value))));
        }
        var nested = new CompiledCanonicalTransitionPayloadCodec(framing, contract, "Result", "Result");
        assertEquals(new Result(value), nested.decode(nested.encode(new Result(value))));
    }

    @Test
    void concreteCanonicalRecordsIgnoreInheritedJacksonTypeMetadata() {
        var contract = contract(Map.of(
            "Report", recordDefinition("Report", Report.class, "text", "string", "scalar"),
            "ConcreteResult", recordDefinition("ConcreteResult", ConcreteResult.class, "report", "Report", "named")));
        var codec = new CompiledCanonicalTransitionPayloadCodec(framing, contract, "Report", "Report");
        var value = new Report("finished");
        var encoded = codec.encode(value);
        assertEquals(value, codec.decode(encoded));
        assertEquals("{\"text\":\"finished\"}",
            new String(((TypedDurablePayload) framing.decode(encoded)).payload(), StandardCharsets.UTF_8));
        var nested = new CompiledCanonicalTransitionPayloadCodec(framing, contract, "ConcreteResult", "ConcreteResult");
        assertEquals(new ConcreteResult(value), nested.decode(nested.encode(new ConcreteResult(value))));
    }

    @Test
    void roundTripsTplWrappersAcrossRootFieldsCollectionsMapsAndOptionalCarriers() {
        var contract = contract(Map.of(
            "Email", Map.of(
                "runtimeClass", EmailWrapper.class.getName(),
                "definitionFingerprint", "Email",
                "definition", Map.of(
                    "kind", "wrapper", "id", "Email",
                    "wraps", Map.of("kind", "scalar", "id", "string"),
                    "format", "email")),
            "Count", Map.of(
                "runtimeClass", CountWrapper.class.getName(),
                "definitionFingerprint", "Count",
                "definition", Map.of(
                    "kind", "wrapper", "id", "Count",
                    "wraps", Map.of("kind", "scalar", "id", "int32"),
                    "minimum", 1)),
            "WrapperRequest", Map.of(
                "runtimeClass", WrapperRequest.class.getName(),
                "definitionFingerprint", "WrapperRequest",
                "definition", Map.of(
                    "kind", "record", "id", "WrapperRequest",
                    "fields", List.of(
                        Map.of("name", "primary", "presence", "REQUIRED", "nullability", "NON_NULL",
                            "type", Map.of("kind", "named", "id", "Email")),
                        Map.of("name", "count", "presence", "REQUIRED", "nullability", "NON_NULL",
                            "type", Map.of("kind", "named", "id", "Count")),
                        Map.of("name", "secondary", "presence", "OPTIONAL", "nullability", "NULLABLE",
                            "type", Map.of("kind", "named", "id", "Email")),
                        Map.of("name", "cc", "presence", "REQUIRED", "nullability", "NON_NULL", "repeated", true,
                            "type", Map.of("kind", "named", "id", "Email")),
                        Map.of("name", "labels", "presence", "REQUIRED", "nullability", "NON_NULL",
                            "type", Map.of("kind", "map",
                                "key", Map.of("kind", "scalar", "id", "string"),
                                "value", Map.of("kind", "named", "id", "Email"))))))));

        // Root wrapper round-trip
        var rootWrapperCodec = new CompiledCanonicalTransitionPayloadCodec(framing, contract, "Email", "Email");
        var rootInput = framing.encode(new TypedDurablePayload("Email", "Email", "catalog",
            JsonDurablePayloadCodec.ENCODING, JsonDurablePayloadCodec.ENCODING_VERSION,
            "\"root@example.com\"".getBytes(StandardCharsets.UTF_8)));
        assertEquals(new EmailWrapper("root@example.com"), rootWrapperCodec.decode(rootInput));
        var encodedRoot = rootWrapperCodec.encode(new EmailWrapper("root@example.com"));
        assertEquals("\"root@example.com\"",
            new String(((TypedDurablePayload) framing.decode(encodedRoot)).payload(), StandardCharsets.UTF_8));

        // Record containing wrappers in required, nullable/optional, repeated, and map positions
        var reqCodec = new CompiledCanonicalTransitionPayloadCodec(framing, contract, "WrapperRequest", "WrapperRequest");
        String plainJson = """
            {"primary":"ada@example.com","count":3,"secondary":"backup@example.com",\
            "cc":["one@example.com","two@example.com"],"labels":{"owner":"owner@example.com"}}""";
        var plainPayload = framing.encode(new TypedDurablePayload("WrapperRequest", "WrapperRequest", "catalog",
            JsonDurablePayloadCodec.ENCODING, JsonDurablePayloadCodec.ENCODING_VERSION,
            plainJson.getBytes(StandardCharsets.UTF_8)));
        var expected = new WrapperRequest(
            new EmailWrapper("ada@example.com"),
            new CountWrapper(3),
            org.pipelineframework.type.CanonicalFieldValue.of(new EmailWrapper("backup@example.com")),
            List.of(new EmailWrapper("one@example.com"), new EmailWrapper("two@example.com")),
            Map.of("owner", new EmailWrapper("owner@example.com")));
        assertEquals(expected, reqCodec.decode(plainPayload));
        var reEncoded = reqCodec.encode(expected);
        assertEquals(expected, reqCodec.decode(reEncoded));
        String emitted = new String(((TypedDurablePayload) framing.decode(reEncoded)).payload(), StandardCharsets.UTF_8);
        assertTrue(emitted.contains("\"primary\":\"ada@example.com\""));
        assertTrue(emitted.contains("\"count\":3"));
        assertFalse(emitted.contains("\"value\""));

        // Absent & null optional wrapper fields
        var absentPayload = framing.encode(new TypedDurablePayload("WrapperRequest", "WrapperRequest", "catalog",
            JsonDurablePayloadCodec.ENCODING, JsonDurablePayloadCodec.ENCODING_VERSION,
            "{\"primary\":\"ada@example.com\",\"count\":1,\"cc\":[],\"labels\":{}}".getBytes(StandardCharsets.UTF_8)));
        var decodedAbsent = (WrapperRequest) reqCodec.decode(absentPayload);
        assertTrue(decodedAbsent.secondary().isAbsent());
        var nullPayload = framing.encode(new TypedDurablePayload("WrapperRequest", "WrapperRequest", "catalog",
            JsonDurablePayloadCodec.ENCODING, JsonDurablePayloadCodec.ENCODING_VERSION,
            "{\"primary\":\"ada@example.com\",\"count\":1,\"secondary\":null,\"cc\":[],\"labels\":{}}".getBytes(StandardCharsets.UTF_8)));
        var decodedNull = (WrapperRequest) reqCodec.decode(nullPayload);
        assertTrue(decodedNull.secondary().isNull());
    }

    @Test
    void roundTripsTplNestedVariantUnionsAcrossRecordWrapperScalarMapNestedAndValueFieldPayloads() {
        var contract = contract(Map.of(
            "Email", Map.of(
                "runtimeClass", EmailWrapper.class.getName(),
                "definitionFingerprint", "Email",
                "definition", Map.of(
                    "kind", "wrapper", "id", "Email",
                    "wraps", Map.of("kind", "scalar", "id", "string"),
                    "format", "email")),
            "ValueNamedRecord", recordDefinition("ValueNamedRecord", ValueNamedRecord.class, "value", "string", "scalar"),
            "InnerLeaf", recordDefinition("InnerLeaf", InnerLeaf.class, "id", "string", "scalar"),
            "InnerUnion", Map.of(
                "runtimeClass", InnerUnion.class.getName(),
                "definitionFingerprint", "InnerUnion",
                "definition", Map.of(
                    "kind", "union", "id", "InnerUnion",
                    "variants", List.of(
                        Map.of("discriminator", "leaf", "payload", Map.of("kind", "named", "id", "InnerLeaf"))))),
            "TplOutcome", Map.of(
                "runtimeClass", TplOutcome.class.getName(),
                "definitionFingerprint", "TplOutcome",
                "definition", Map.of(
                    "kind", "union", "id", "TplOutcome",
                    "variants", List.of(
                        Map.of("discriminator", "byEmail", "payload", Map.of("kind", "named", "id", "Email")),
                        Map.of("discriminator", "rawText", "payload", Map.of("kind", "scalar", "id", "string")),
                        Map.of("discriminator", "tags", "payload", Map.of("kind", "map",
                            "key", Map.of("kind", "scalar", "id", "string"),
                            "value", Map.of("kind", "scalar", "id", "string"))),
                        Map.of("discriminator", "nested", "payload", Map.of("kind", "named", "id", "InnerUnion")),
                        Map.of("discriminator", "valueBox", "payload", Map.of("kind", "named", "id", "ValueNamedRecord")))))));

        var codec = new CompiledCanonicalTransitionPayloadCodec(framing, contract, "TplOutcome", "TplOutcome");

        // 1. Wrapper variant (both 3-field and 2-field plain JSON)
        var byEmail = new TplOutcome.ByEmail(new EmailWrapper("ada@example.com"));
        var encodedEmail = codec.encode(byEmail);
        assertEquals("{\"discriminator\":\"byEmail\",\"case\":\"ByEmail\",\"value\":\"ada@example.com\"}",
            new String(((TypedDurablePayload) framing.decode(encodedEmail)).payload(), StandardCharsets.UTF_8));
        assertEquals(byEmail, codec.decode(encodedEmail));
        assertEquals(byEmail, codec.decode(framing.encode(new TypedDurablePayload("TplOutcome", "TplOutcome", "catalog",
            JsonDurablePayloadCodec.ENCODING, JsonDurablePayloadCodec.ENCODING_VERSION,
            "{\"discriminator\":\"byEmail\",\"value\":\"ada@example.com\"}".getBytes(StandardCharsets.UTF_8)))));

        // 2. Scalar variant
        var rawText = new TplOutcome.RawText("hello");
        assertEquals(rawText, codec.decode(codec.encode(rawText)));
        assertEquals(rawText, codec.decode(framing.encode(new TypedDurablePayload("TplOutcome", "TplOutcome", "catalog",
            JsonDurablePayloadCodec.ENCODING, JsonDurablePayloadCodec.ENCODING_VERSION,
            "{\"discriminator\":\"rawText\",\"value\":\"hello\"}".getBytes(StandardCharsets.UTF_8)))));

        // 3. Map variant
        var tags = new TplOutcome.Tags(Map.of("env", "staging"));
        assertEquals(tags, codec.decode(codec.encode(tags)));

        // 4. Nested TPL union variant (both 3-field and 2-field)
        var nested = new TplOutcome.Nested(new InnerUnion.Leaf(new InnerLeaf("leaf-1")));
        assertEquals(nested, codec.decode(codec.encode(nested)));
        assertEquals(nested, codec.decode(framing.encode(new TypedDurablePayload("TplOutcome", "TplOutcome", "catalog",
            JsonDurablePayloadCodec.ENCODING, JsonDurablePayloadCodec.ENCODING_VERSION,
            "{\"discriminator\":\"nested\",\"value\":{\"discriminator\":\"leaf\",\"value\":{\"id\":\"leaf-1\"}}}"
                .getBytes(StandardCharsets.UTF_8)))));

        // 5. Payload record whose own single field is named "value"
        var valueBox = new TplOutcome.ValueBox(new ValueNamedRecord("plain-inner"));
        var encodedValueBox = codec.encode(valueBox);
        assertEquals("{\"discriminator\":\"valueBox\",\"case\":\"ValueBox\",\"value\":{\"value\":\"plain-inner\"}}",
            new String(((TypedDurablePayload) framing.decode(encodedValueBox)).payload(), StandardCharsets.UTF_8));
        assertEquals(valueBox, codec.decode(encodedValueBox));
        assertEquals(valueBox, codec.decode(framing.encode(new TypedDurablePayload("TplOutcome", "TplOutcome", "catalog",
            JsonDurablePayloadCodec.ENCODING, JsonDurablePayloadCodec.ENCODING_VERSION,
            "{\"discriminator\":\"valueBox\",\"value\":{\"value\":\"plain-inner\"}}".getBytes(StandardCharsets.UTF_8)))));
    }

    @Test
    void directMarkerUnionRecordWithSingleValueFieldIsNotUnwrapped() {
        var contract = contract(Map.of(
            "DirectValueRecord", recordDefinition("DirectValueRecord", DirectValueRecord.class, "value", "string", "scalar"),
            "DirectValueUnion", Map.of(
                "runtimeClass", DirectValueUnion.class.getName(),
                "definitionFingerprint", "DirectValueUnion",
                "definition", Map.of(
                    "kind", "union", "id", "DirectValueUnion",
                    "variants", List.of(
                        Map.of("discriminator", "directValueRecord",
                            "payload", Map.of("kind", "named", "id", "DirectValueRecord")))))));
        var codec = new CompiledCanonicalTransitionPayloadCodec(framing, contract, "DirectValueUnion", "DirectValueUnion");
        var value = new DirectValueRecord("keep-object");
        var encoded = codec.encode(value);
        assertEquals("{\"discriminator\":\"directValueRecord\",\"case\":\"DirectValueRecord\",\"value\":{\"value\":\"keep-object\"}}",
            new String(((TypedDurablePayload) framing.decode(encoded)).payload(), StandardCharsets.UTF_8));
        assertEquals(value, codec.decode(encoded));
        // Bare scalar must NOT be accepted for a direct record union case.
        var badScalar = framing.encode(new TypedDurablePayload("DirectValueUnion", "DirectValueUnion", "catalog",
            JsonDurablePayloadCodec.ENCODING, JsonDurablePayloadCodec.ENCODING_VERSION,
            "{\"discriminator\":\"directValueRecord\",\"case\":\"DirectValueRecord\",\"value\":\"keep-object\"}"
                .getBytes(StandardCharsets.UTF_8)));
        assertThrows(IllegalArgumentException.class, () -> codec.decode(badScalar));
    }

    public sealed interface DirectValueUnion permits DirectValueRecord {}
    public record DirectValueRecord(String value) implements DirectValueUnion {}

    public record EmailWrapper(String value) {
        public EmailWrapper {
            if (value == null || !value.contains("@")) {
                throw new IllegalArgumentException("invalid email");
            }
        }
    }

    public record CountWrapper(Integer value) {
        public CountWrapper {
            if (value == null || value < 1) {
                throw new IllegalArgumentException("count must be >= 1");
            }
        }
    }

    public record WrapperRequest(
        EmailWrapper primary,
        CountWrapper count,
        org.pipelineframework.type.CanonicalFieldValue<EmailWrapper> secondary,
        List<EmailWrapper> cc,
        Map<String, EmailWrapper> labels) { }

    public record ValueNamedRecord(String value) { }
    public record InnerLeaf(String id) { }

    public sealed interface InnerUnion permits InnerUnion.Leaf {
        String discriminator();
        record Leaf(InnerLeaf value) implements InnerUnion {
            @Override public String discriminator() { return "leaf"; }
        }
    }

    public sealed interface TplOutcome
        permits TplOutcome.ByEmail, TplOutcome.RawText, TplOutcome.Tags, TplOutcome.Nested, TplOutcome.ValueBox {
        String discriminator();
        record ByEmail(EmailWrapper value) implements TplOutcome {
            @Override public String discriminator() { return "byEmail"; }
        }
        record RawText(String value) implements TplOutcome {
            @Override public String discriminator() { return "rawText"; }
        }
        record Tags(Map<String, String> value) implements TplOutcome {
            @Override public String discriminator() { return "tags"; }
        }
        record Nested(InnerUnion value) implements TplOutcome {
            @Override public String discriminator() { return "nested"; }
        }
        record ValueBox(ValueNamedRecord value) implements TplOutcome {
            @Override public String discriminator() { return "valueBox"; }
        }
    }

    private static Map<String, Object> unionDefinition(String id, Class<?> type, String discriminator) {
        return Map.of("runtimeClass", type.getName(), "definitionFingerprint", id,
            "definition", Map.of("kind", "union", "id", id, "variants", List.of(
                Map.of("discriminator", discriminator, "payload", Map.of("kind", "named", "id", "ExecuteLocal")))));
    }

    private static Map<String, Object> recordDefinition(String id, Class<?> type, String field, String fieldType, String kind) {
        return Map.of("runtimeClass", type.getName(), "definitionFingerprint", id,
            "definition", Map.of("kind", "record", "id", id, "fields", List.of(
                Map.of("name", field, "presence", "REQUIRED", "nullability", "NON_NULL",
                    "type", Map.of("kind", kind, "id", fieldType)))));
    }

    public sealed interface Choice permits ExecuteLocal {}
    public sealed interface Alternative permits ExecuteLocal {}
    public record ExecuteLocal(String text) implements Choice, Alternative {}
    public record Result(Choice choice) {}

    @com.fasterxml.jackson.annotation.JsonTypeInfo(use = com.fasterxml.jackson.annotation.JsonTypeInfo.Id.NAME, property = "completionKind")
    @com.fasterxml.jackson.annotation.JsonSubTypes(@com.fasterxml.jackson.annotation.JsonSubTypes.Type(value = Report.class, name = "report"))
    public sealed interface Completion permits Report {}
    public record Report(String text) implements Completion {}
    public record ConcreteResult(Report report) {}
}
