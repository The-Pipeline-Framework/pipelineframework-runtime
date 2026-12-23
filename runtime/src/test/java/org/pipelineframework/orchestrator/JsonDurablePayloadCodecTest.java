package org.pipelineframework.orchestrator;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.assertThrows;

import org.junit.jupiter.api.Test;

class JsonDurablePayloadCodecTest {

    private final JsonDurablePayloadCodec codec = new JsonDurablePayloadCodec();
    private final CanonicalPayloadBinding binding = new CanonicalPayloadBinding(
        Decision.class.getSimpleName(), "expression-fingerprint", "catalog-fingerprint", Decision.class);

    @Test
    void roundTripsTheBoundCanonicalType() {
        TypedDurablePayload encoded = codec.encode(new Decision("approved"), binding);

        assertEquals(new Decision("approved"), codec.decode(encoded, binding));
    }

    @Test
    void rejectsATypeOrFingerprintMismatchBeforeDecoding() {
        TypedDurablePayload encoded = codec.encode(new Decision("approved"), binding);
        CanonicalPayloadBinding incompatible = new CanonicalPayloadBinding(
            Decision.class.getSimpleName(), "other-expression", "catalog-fingerprint", Decision.class);

        assertThrows(IllegalArgumentException.class, () -> codec.decode(encoded, incompatible));
    }

    @Test
    void roundTripsASealedCanonicalUnionCaseWithoutJavaClassMetadata() {
        CanonicalPayloadBinding unionBinding = new CanonicalPayloadBinding(
            DecisionStatus.class.getSimpleName(), "union-expression", "catalog-fingerprint", DecisionStatus.class);

        TypedDurablePayload encoded = codec.encode(new DecisionStatus.Approved(new Decision("approved")), unionBinding);
        Object decoded = codec.decode(encoded, unionBinding);

        assertEquals(new DecisionStatus.Approved(new Decision("approved")), decoded);
        assertFalse(new String(encoded.payload(), java.nio.charset.StandardCharsets.UTF_8)
            .contains("_tpf_java_class"));
    }

    @Test
    void protectsTheEncodedBytesFromCallerMutation() {
        byte[] bytes = new byte[] {1, 2, 3};
        TypedDurablePayload payload = new TypedDurablePayload(
            "Decision", "expression", "catalog", "application/test", 1, bytes);

        bytes[0] = 9;
        byte[] exposed = payload.payload();
        exposed[1] = 9;

        assertEquals(1, payload.payload()[0]);
        assertEquals(2, payload.payload()[1]);
    }

    @Test
    void rejectsNonIntegralOrOutOfRangeEncodingVersionsInDurableMaps() {
        for (Number invalidVersion : java.util.List.of(0, -1, 1.5d, Long.MAX_VALUE, Double.NaN)) {
            assertTrue(TypedDurablePayload.fromDurableValue(java.util.Map.of(
                "canonicalTypeId", "Decision",
                "typeExpressionFingerprint", "expression",
                "catalogFingerprint", "catalog",
                "encoding", "application/test",
                "encodingVersion", invalidVersion,
                "payload", "e30=")).isEmpty());
        }
    }

    @Test
    void roundTripsMaterializedResultsContainingMarkerUnions() {
        var type = tools.jackson.databind.type.TypeFactory.createDefaultInstance()
            .constructCollectionType(java.util.List.class, ApplicationResult.class);
        var resultBinding = binding(type);
        var results = java.util.List.of(new ApplicationResult("application-7", new ApplicationCompletion.Completed("ok")));

        TypedDurablePayload encoded = codec.encode(results, resultBinding);

        assertEquals(results, codec.decode(encoded, resultBinding));
        assertTrue(json(encoded).contains("\"discriminator\":\"Completed\",\"case\":\"Completed\",\"value\""));
        assertFalse(json(encoded).contains(ApplicationCompletion.class.getName()));
    }

    @Test
    void roundTripsUnionsThroughNestedGenericCollectionsMapsArraysAndRecords() {
        var value = new NestedResults(java.util.Map.of("first", java.util.List.of(
            new Box<ApplicationCompletion>(new ApplicationCompletion.Completed("ok")),
            new Box<ApplicationCompletion>(new ApplicationCompletion.Failed("no")))),
            new ApplicationCompletion[] {new ApplicationCompletion.Completed("array"), null},
            new DecisionStatus.Approved(new Decision("generated")));
        var resultBinding = new CanonicalPayloadBinding("NestedResults", "expression", "catalog", NestedResults.class);

        NestedResults decoded = (NestedResults) codec.decode(codec.encode(value, resultBinding), resultBinding);

        assertEquals(value.values(), decoded.values());
        org.junit.jupiter.api.Assertions.assertArrayEquals(value.array(), decoded.array());
        assertEquals(value.status(), decoded.status());
    }

    @Test
    void preservesOrdinaryJsonAndNullOrMissingOptionalFields() {
        var resultBinding = new CanonicalPayloadBinding("ApplicationResult", "expression", "catalog", ApplicationResult.class);
        assertEquals(new ApplicationResult("empty", null), codec.decode(
            payload("{\"id\":\"empty\",\"completion\":null}", resultBinding), resultBinding));
        assertEquals(new ApplicationResult("missing", null), codec.decode(
            payload("{\"id\":\"missing\"}", resultBinding), resultBinding));
        assertEquals("{\"result\":\"approved\"}", json(codec.encode(new Decision("approved"), binding)));
        var scalarBinding = new CanonicalPayloadBinding("String", "expression", "catalog", String.class);
        assertEquals("plain", codec.decode(codec.encode("plain", scalarBinding), scalarBinding));
        var concreteBinding = new CanonicalPayloadBinding("Completed", "expression", "catalog", ApplicationCompletion.Completed.class);
        assertEquals("{\"result\":\"plain\"}", json(codec.encode(new ApplicationCompletion.Completed("plain"), concreteBinding)));
    }

    @Test
    void decodesPreviouslyWrittenRootUnionEnvelopeAndKeepsItsWireShape() {
        var unionBinding = new CanonicalPayloadBinding("DecisionStatus", "expression", "catalog", DecisionStatus.class);
        String oldPayload = "{\"discriminator\":\"approved\",\"case\":\"Approved\",\"value\":{\"value\":{\"result\":\"approved\"}}}";
        var value = new DecisionStatus.Approved(new Decision("approved"));

        assertEquals(value, codec.decode(payload(oldPayload, unionBinding), unionBinding));
        assertEquals(oldPayload, json(codec.encode(value, unionBinding)));
    }

    @Test
    void roundTripsRootMarkerUnionsAndRejectsUnsupportedParameterizedUnionBases() {
        var markerBinding = new CanonicalPayloadBinding("ApplicationCompletion", "expression", "catalog", ApplicationCompletion.class);
        var value = new ApplicationCompletion.Completed("done");
        assertEquals(value, codec.decode(codec.encode(value, markerBinding), markerBinding));
        var genericType = tools.jackson.databind.type.TypeFactory.createDefaultInstance()
            .constructParametricType(GenericStatus.class, ApplicationCompletion.class);
        var genericBinding = binding(genericType);
        GenericStatus<ApplicationCompletion> generic = new GenericStatus.Present<>(value);
        assertThrows(IllegalArgumentException.class, () -> codec.encode(generic, genericBinding));
        var erasedBinding = new CanonicalPayloadBinding("GenericStatus", "expression", "catalog", GenericStatus.class);
        assertThrows(IllegalArgumentException.class, () -> codec.encode(generic, erasedBinding));
        var genericCaseBinding = new CanonicalPayloadBinding("GenericCaseUnion", "expression", "catalog", GenericCaseUnion.class);
        assertThrows(IllegalArgumentException.class, () -> codec.encode(new GenericCase<>(value), genericCaseBinding));
    }

    @Test
    void retainsCanonicalPresenceAndPublishedMapperModules() {
        var presenceBinding = new CanonicalPayloadBinding("Presence", "expression", "catalog", Presence.class);
        var value = new Presence(org.pipelineframework.type.CanonicalFieldValue.of("present"),
            org.pipelineframework.type.CanonicalFieldValue.nullValue(),
            org.pipelineframework.type.CanonicalFieldValue.absent(), java.util.Optional.of("optional"),
            java.time.LocalDate.of(2026, 10, 29));

        assertEquals(value, codec.decode(codec.encode(value, presenceBinding), presenceBinding));
        Presence omitted = (Presence) codec.decode(payload(
            "{\"present\":\"present\",\"nullable\":null,\"date\":\"2026-10-29\"}", presenceBinding), presenceBinding);
        assertEquals(org.pipelineframework.type.CanonicalFieldValue.absent(), omitted.absent());
        assertEquals(org.pipelineframework.type.CanonicalFieldValue.nullValue(), omitted.nullable());
        assertEquals(java.util.Optional.empty(), omitted.optional());
        assertEquals(java.time.LocalDate.of(2026, 10, 29), omitted.date());
    }

    @Test
    void rejectsMalformedUnknownOrTamperedNestedUnionsWithoutInferringOldUntaggedValues() {
        var resultBinding = new CanonicalPayloadBinding("ApplicationResult", "expression", "catalog", ApplicationResult.class);
        for (String invalid : java.util.List.of(
            "{}", "[]", "42", "{\"result\":\"old-untagged\"}",
            "{\"case\":\"Completed\",\"value\":{\"result\":\"ok\"}}",
            "{\"case\":\"Completed\",\"discriminator\":null,\"value\":{}}",
            "{\"case\":\"Unknown\",\"discriminator\":\"Unknown\",\"value\":{}}",
            "{\"case\":\"java.lang.String\",\"discriminator\":\"String\",\"value\":{}}",
            "{\"case\":\"Completed\",\"discriminator\":\"Failed\",\"value\":{\"result\":\"ok\"}}",
            "{\"case\":\"Completed\",\"discriminator\":\"Completed\",\"value\":null}",
            "{\"case\":\"Completed\",\"case\":\"Failed\",\"discriminator\":\"Failed\",\"value\":{}}",
            "{\"case\":\"Completed\",\"discriminator\":\"Completed\",\"value\":{},\"extra\":true}")) {
            assertThrows(IllegalArgumentException.class, () -> codec.decode(
                payload("{\"id\":\"bad\",\"completion\":" + invalid + "}", resultBinding), resultBinding), invalid);
        }
    }

    @Test
    void rejectsGeneratedUnionDiscriminatorTamperingAndTrailingData() {
        var unionBinding = new CanonicalPayloadBinding("DecisionStatus", "expression", "catalog", DecisionStatus.class);
        assertThrows(IllegalArgumentException.class, () -> codec.decode(payload(
            "{\"discriminator\":\"rejected\",\"case\":\"Approved\",\"value\":{\"value\":{\"result\":\"approved\"}}}", unionBinding), unionBinding));
        assertThrows(IllegalArgumentException.class, () -> codec.decode(payload(
            "{\"result\":\"approved\"} {}", binding), binding));
    }

    @Test
    void rejectsUndeclaredSubclassesOfNonSealedCases() {
        var unionBinding = new CanonicalPayloadBinding("OpenUnion", "expression", "catalog", OpenUnion.class);
        assertThrows(IllegalArgumentException.class, () -> codec.encode(new Undeclared(), unionBinding));
    }

    @Test
    void decodesPlainCanonicalWrapperAndNestedUnionVariantsWhilePreservingLegacyCompatibility() {
        java.util.Map<String, java.util.Map<String, Object>> definitions = java.util.Map.of(
            "Email", java.util.Map.of(
                "runtimeClass", Email.class.getName(),
                "definitionFingerprint", "email-fp",
                "definition", java.util.Map.of(
                    "id", "Email",
                    "kind", "wrapper",
                    "wraps", java.util.Map.of("kind", "scalar", "id", "string"),
                    "format", "email")),
            "Decision", java.util.Map.of(
                "runtimeClass", Decision.class.getName(),
                "definitionFingerprint", "decision-fp",
                "definition", java.util.Map.of(
                    "id", "Decision",
                    "kind", "record",
                    "fields", java.util.List.of(java.util.Map.of(
                        "name", "result", "presence", "REQUIRED", "nullability", "NON_NULL",
                        "type", java.util.Map.of("kind", "scalar", "id", "string"))))),
            "DecisionStatus", java.util.Map.of(
                "runtimeClass", DecisionStatus.class.getName(),
                "definitionFingerprint", "status-fp",
                "definition", java.util.Map.of(
                    "id", "DecisionStatus",
                    "kind", "union",
                    "variants", java.util.List.of(
                        java.util.Map.of("discriminator", "approved", "payload", java.util.Map.of("kind", "named", "id", "Decision")),
                        java.util.Map.of("discriminator", "rejected", "payload", java.util.Map.of("kind", "named", "id", "Decision"))))),
            "ContactRequest", java.util.Map.of(
                "runtimeClass", ContactRequest.class.getName(),
                "definitionFingerprint", "contact-fp",
                "definition", java.util.Map.of(
                    "id", "ContactRequest",
                    "kind", "record",
                    "fields", java.util.List.of(
                        java.util.Map.of("name", "email", "presence", "REQUIRED", "nullability", "NON_NULL",
                            "type", java.util.Map.of("kind", "named", "id", "Email")),
                        java.util.Map.of("name", "status", "presence", "REQUIRED", "nullability", "NON_NULL",
                            "type", java.util.Map.of("kind", "named", "id", "DecisionStatus"))))));

        var emailBinding = new CanonicalPayloadBinding("Email", "email-fp", "catalog", Email.class);
        var emailPlan = CompiledDurablePayloadPlan.compile(emailBinding, definitions);
        assertEquals(new Email("ada@example.com"), codec.decode(payload("\"ada@example.com\"", emailBinding), emailPlan));
        assertEquals("\"ada@example.com\"", json(codec.encode(new Email("ada@example.com"), emailPlan)));
        // Legacy wrapped scalar payload still decodes for backward compatibility.
        assertEquals(new Email("ada@example.com"),
            codec.decode(payload("{\"value\":\"ada@example.com\"}", emailBinding), emailPlan));
        // Invalid constraints and malformed objects fail closed.
        assertThrows(IllegalArgumentException.class, () -> codec.decode(payload("\"not-an-email\"", emailBinding), emailPlan));
        assertThrows(IllegalArgumentException.class,
            () -> codec.decode(payload("{\"value\":\"ada@example.com\",\"extra\":true}", emailBinding), emailPlan));
        assertThrows(IllegalArgumentException.class,
            () -> codec.decode(payload("{\"other\":\"ada@example.com\"}", emailBinding), emailPlan));

        var statusBinding = new CanonicalPayloadBinding("DecisionStatus", "status-fp", "catalog", DecisionStatus.class);
        var statusPlan = CompiledDurablePayloadPlan.compile(statusBinding, definitions);
        var approved = new DecisionStatus.Approved(new Decision("ok"));
        // Compiled TPL union encodes with unwrapped variant payload.
        assertEquals("{\"discriminator\":\"approved\",\"case\":\"Approved\",\"value\":{\"result\":\"ok\"}}",
            json(codec.encode(approved, statusPlan)));
        // Accepts 3-field plain payload, 2-field plain payload, and legacy double-wrapped 3-field payload.
        assertEquals(approved, codec.decode(payload(
            "{\"discriminator\":\"approved\",\"case\":\"Approved\",\"value\":{\"result\":\"ok\"}}", statusBinding), statusPlan));
        assertEquals(approved, codec.decode(payload(
            "{\"discriminator\":\"approved\",\"value\":{\"result\":\"ok\"}}", statusBinding), statusPlan));
        assertEquals(approved, codec.decode(payload(
            "{\"discriminator\":\"approved\",\"case\":\"Approved\",\"value\":{\"value\":{\"result\":\"ok\"}}}", statusBinding), statusPlan));
        // Also decodes plain payload without definitions (legacy binding path).
        assertEquals(approved, codec.decode(payload(
            "{\"discriminator\":\"approved\",\"case\":\"Approved\",\"value\":{\"result\":\"ok\"}}", statusBinding), statusBinding));
        assertEquals(approved, codec.decode(payload(
            "{\"discriminator\":\"approved\",\"value\":{\"result\":\"ok\"}}", statusBinding), statusBinding));
        // Rejects unknown/tampered/extra-key 2-field and 3-field union envelopes.
        for (String invalid : java.util.List.of(
            "{\"discriminator\":\"unknown\",\"value\":{\"result\":\"ok\"}}",
            "{\"discriminator\":\"rejected\",\"case\":\"Approved\",\"value\":{\"result\":\"ok\"}}",
            "{\"discriminator\":\"approved\",\"value\":null}",
            "{\"discriminator\":\"approved\",\"value\":{\"result\":\"ok\"},\"extra\":1}")) {
            assertThrows(IllegalArgumentException.class, () -> codec.decode(payload(invalid, statusBinding), statusPlan), invalid);
        }

        // Combined nested record with wrapper + union.
        var reqBinding = new CanonicalPayloadBinding("ContactRequest", "contact-fp", "catalog", ContactRequest.class);
        var reqPlan = CompiledDurablePayloadPlan.compile(reqBinding, definitions);
        var req = new ContactRequest(new Email("ada@example.com"), approved);
        assertEquals(req, codec.decode(payload(
            "{\"email\":\"ada@example.com\",\"status\":{\"discriminator\":\"approved\",\"value\":{\"result\":\"ok\"}}}",
            reqBinding), reqPlan));
        assertEquals(req, codec.decode(codec.encode(req, reqPlan), reqPlan));
    }

    record Email(String value) {
        Email {
            if (value == null || !value.contains("@")) {
                throw new IllegalArgumentException("Email must be a valid email address");
            }
        }
    }

    record ContactRequest(Email email, DecisionStatus status) {
    }

    private static CanonicalPayloadBinding binding(tools.jackson.databind.JavaType type) {
        return new CanonicalPayloadBinding("Result", "expression", "catalog", type.getRawClass(), type);
    }

    private static TypedDurablePayload payload(String json, CanonicalPayloadBinding binding) {
        return new TypedDurablePayload(binding.canonicalTypeId(), binding.typeExpressionFingerprint(),
            binding.catalogFingerprint(), JsonDurablePayloadCodec.ENCODING, JsonDurablePayloadCodec.ENCODING_VERSION,
            json.getBytes(java.nio.charset.StandardCharsets.UTF_8));
    }

    private static String json(TypedDurablePayload payload) {
        return new String(payload.payload(), java.nio.charset.StandardCharsets.UTF_8);
    }

    record ApplicationResult(String id, ApplicationCompletion completion) {
    }

    sealed interface ApplicationCompletion {
        record Completed(String result) implements ApplicationCompletion { }
        record Failed(String reason) implements ApplicationCompletion { }
    }

    record Presence(org.pipelineframework.type.CanonicalFieldValue<String> present,
                    org.pipelineframework.type.CanonicalFieldValue<String> nullable,
                    org.pipelineframework.type.CanonicalFieldValue<String> absent,
                    java.util.Optional<String> optional, java.time.LocalDate date) { }

    record Box<T>(T value) { }
    enum OrdinaryMode {
        FIRST { @Override String label() { return "first"; } },
        SECOND { @Override String label() { return "second"; } };
        abstract String label();
    }

    @Test
    void retainsOrdinaryEnumsWithConstantSpecificBodiesAtRootAndNestedPositions() {
        var enumBinding = new CanonicalPayloadBinding("Mode", "expression", "catalog", OrdinaryMode.class);
        assertEquals(OrdinaryMode.FIRST, codec.decode(codec.encode(OrdinaryMode.FIRST, enumBinding), enumBinding));
        var holderType = tools.jackson.databind.type.TypeFactory.createDefaultInstance()
            .constructParametricType(Box.class, OrdinaryMode.class);
        var holderBinding = binding(holderType);
        var value = new Box<>(OrdinaryMode.SECOND);
        assertEquals(value, codec.decode(codec.encode(value, holderBinding), holderBinding));
        assertEquals("{\"value\":\"SECOND\"}", json(codec.encode(value, holderBinding)));
    }
    record NestedResults(java.util.Map<String, java.util.List<Box<ApplicationCompletion>>> values,
                         ApplicationCompletion[] array, DecisionStatus status) { }
    sealed interface GenericStatus<T> {
        record Present<T>(T value) implements GenericStatus<T> { }
    }
    sealed interface GenericCaseUnion permits GenericCase { }
    record GenericCase<T>(T value) implements GenericCaseUnion { }
    sealed interface OpenUnion permits OpenCase { }
    static non-sealed class OpenCase implements OpenUnion { public String getValue() { return "open"; } }
    static final class Undeclared extends OpenCase { }

    record Decision(String result) {
    }

    sealed interface DecisionStatus permits DecisionStatus.Approved, DecisionStatus.Rejected {
        String discriminator();

        record Approved(Decision value) implements DecisionStatus {
            @Override public String discriminator() { return "approved"; }
        }

        record Rejected(Decision value) implements DecisionStatus {
            @Override public String discriminator() { return "rejected"; }
        }
    }
}
