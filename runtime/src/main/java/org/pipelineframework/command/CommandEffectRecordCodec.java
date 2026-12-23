package org.pipelineframework.command;

import java.io.IOException;
import java.math.BigDecimal;
import java.util.Arrays;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import org.pipelineframework.connector.CommandRecoveryBinding;

import tools.jackson.core.JsonParser;
import tools.jackson.core.JsonToken;
import tools.jackson.core.StreamReadFeature;
import tools.jackson.core.filter.FilteringParserDelegate;
import tools.jackson.core.filter.JsonPointerBasedFilter;
import tools.jackson.core.filter.TokenFilter;
import tools.jackson.databind.DeserializationFeature;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.node.ArrayNode;
import tools.jackson.databind.node.DecimalNode;
import tools.jackson.databind.node.JsonNodeFactory;
import tools.jackson.databind.node.ObjectNode;
import com.google.protobuf.Message;
import com.google.protobuf.MessageOrBuilder;
import com.google.protobuf.util.JsonFormat;
import org.pipelineframework.config.pipeline.PipelineJson;

/** Versioned, type-preserving durable representation of a Command effect record. */
public final class CommandEffectRecordCodec {
    public static final int SCHEMA_VERSION = 3;
    private static final int OCCURRENCE_SCHEMA_VERSION = 2;
    private static final int LEGACY_SCHEMA_VERSION = 1;

    private static final String JSON_ENCODING = CommandEffectTypedValue.JSON_ENCODING;
    private static final String PROTOBUF_JSON_ENCODING = CommandEffectTypedValue.PROTOBUF_JSON_ENCODING;
    private static final JsonFormat.Printer PROTOBUF_PRINTER =
        JsonFormat.printer().omittingInsignificantWhitespace();

    private final ObjectMapper json;
    private final ClassLoader classLoader;
    private final boolean opaque;

    public CommandEffectRecordCodec() {
        this(PipelineJson.mapper(), defaultClassLoader(), false);
    }

    /** Creates an app-free codec that preserves exact typed JSON values without loading application classes. */
    public static CommandEffectRecordCodec opaque() {
        return new CommandEffectRecordCodec(PipelineJson.mapper(), CommandEffectRecordCodec.class.getClassLoader(), true);
    }

    /** Creates an app-free codec with an explicit ObjectMapper. */
    public static CommandEffectRecordCodec opaque(ObjectMapper json) {
        return new CommandEffectRecordCodec(json, CommandEffectRecordCodec.class.getClassLoader(), true);
    }

    private static ClassLoader defaultClassLoader() {
        ClassLoader own = CommandEffectRecordCodec.class.getClassLoader();
        ClassLoader tccl = Thread.currentThread().getContextClassLoader();
        if (tccl == null || tccl == own) {
            return own;
        }
        try {
            return tccl.loadClass(CommandEffectRecordCodec.class.getName()) == CommandEffectRecordCodec.class
                ? tccl
                : own;
        } catch (ClassNotFoundException ignored) {
            return own;
        }
    }

    public CommandEffectRecordCodec(ObjectMapper json, ClassLoader classLoader) {
        this(json, classLoader, false);
    }

    private CommandEffectRecordCodec(ObjectMapper json, ClassLoader classLoader, boolean opaque) {
        this.json = Objects.requireNonNull(json, "json mapper must not be null");
        this.classLoader = classLoader == null ? CommandEffectRecordCodec.class.getClassLoader() : classLoader;
        this.opaque = opaque;
    }

    public String encode(CommandEffectRecord record, String inputDeclaredType, String outputDeclaredType) {
        Objects.requireNonNull(record, "command effect record must not be null");
        requireText(inputDeclaredType, "input declared type");
        requireText(outputDeclaredType, "output declared type");
        validateRecovery(record, inputDeclaredType, outputDeclaredType);
        PersistedSnapshotV3 snapshot = new PersistedSnapshotV3(
            SCHEMA_VERSION,
            record.tenantId(),
            record.executionId(),
            record.stepId(),
            record.command(),
            record.commandId(),
            record.status(),
            encodeValue(record.input(), inputDeclaredType),
            encodeValue(record.output(), outputDeclaredType),
            Optional.ofNullable(record.errorClass()),
            Optional.ofNullable(record.errorMessage()),
            record.outcome(),
            record.attempts().stream()
                .map(attempt -> encodeAttempt(attempt, outputDeclaredType))
                .toList(),
            record.createdAtEpochMs(),
            record.updatedAtEpochMs(),
            inputDeclaredType,
            outputDeclaredType);
        try {
            return json.writeValueAsString(snapshot);
        } catch (tools.jackson.core.JacksonException failure) {
            throw new CommandEffectStoreException(
                "Failed encoding Command effect " + record.commandId(), failure);
        }
    }

    public DecodedSnapshot decode(String encoded) {
        requireText(encoded, "encoded command effect record");
        JsonNode root;
        try {
            root = json.reader().with(StreamReadFeature.STRICT_DUPLICATE_DETECTION).readTree(encoded);
        } catch (RuntimeException failure) {
            throw new CommandEffectStoreException("Failed decoding durable Command effect record", failure);
        }
        int schemaVersion = root.path("schemaVersion").asInt(-1);
        if (!supportsSchemaVersion(schemaVersion)) {
            throw new CommandEffectStoreException(
                "Unsupported durable Command effect schema version " + schemaVersion);
        }
        if (schemaVersion < SCHEMA_VERSION
            && java.util.stream.StreamSupport.stream(root.path("attempts").spliterator(), false)
                .anyMatch(attempt -> !attempt.path("recoveryBinding").isMissingNode() && !attempt.path("recoveryBinding").isNull()
                    || !attempt.path("reconciliationReceipt").isMissingNode() && !attempt.path("reconciliationReceipt").isNull())) {
            throw new CommandEffectStoreException("Older Command schema cannot acquire recovery metadata");
        }
        try {
            return schemaVersion == LEGACY_SCHEMA_VERSION
                ? decodeLegacy(json.treeToValue(root, PersistedSnapshotV1.class), encoded)
                : decodeCurrent(json.treeToValue(root, PersistedSnapshotV3.class), encoded);
        } catch (CommandEffectStoreException failure) {
            throw failure;
        } catch (RuntimeException failure) {
            throw new CommandEffectStoreException("Invalid durable Command effect record", failure);
        }
    }

    public static boolean supportsSchemaVersion(int schemaVersion) {
        return schemaVersion == LEGACY_SCHEMA_VERSION || schemaVersion == OCCURRENCE_SCHEMA_VERSION
            || schemaVersion == SCHEMA_VERSION;
    }

    private DecodedSnapshot decodeCurrent(PersistedSnapshotV3 snapshot, String encoded) {
        requireText(snapshot.inputDeclaredType(), "input declared type");
        requireText(snapshot.outputDeclaredType(), "output declared type");
        try {
            CommandEffectRecord record = new CommandEffectRecord(
                snapshot.tenantId(),
                snapshot.executionId(),
                snapshot.stepId(),
                snapshot.command(),
                snapshot.commandId(),
                Objects.requireNonNull(snapshot.status(), "command effect status must not be null"),
                decodeValue(requireOptional(snapshot.input(), "input value"), snapshot.inputDeclaredType(), encoded, "/input/value")
                    .orElse(null),
                decodeValue(requireOptional(snapshot.output(), "output value"), snapshot.outputDeclaredType(), encoded, "/output/value")
                    .orElse(null),
                requireOptional(snapshot.errorClass(), "error class").orElse(null),
                requireOptional(snapshot.errorMessage(), "error message").orElse(null),
                requireOptional(snapshot.outcome(), "outcome snapshot"),
                java.util.stream.IntStream.range(0, snapshot.attempts().size())
                    .mapToObj(index -> decodeAttempt(snapshot.attempts().get(index), snapshot.outputDeclaredType(), encoded, index))
                    .toList(),
                snapshot.createdAtEpochMs(),
                snapshot.updatedAtEpochMs());
            validateRecovery(record, snapshot.inputDeclaredType(), snapshot.outputDeclaredType());
            return new DecodedSnapshot(record, snapshot.inputDeclaredType(), snapshot.outputDeclaredType());
        } catch (CommandEffectStoreException failure) {
            throw failure;
        } catch (RuntimeException failure) {
            throw new CommandEffectStoreException("Invalid durable Command effect record", failure);
        }
    }

    private DecodedSnapshot decodeLegacy(PersistedSnapshotV1 snapshot, String encoded) {
        requireText(snapshot.inputDeclaredType(), "input declared type");
        requireText(snapshot.outputDeclaredType(), "output declared type");
        Object currentOutput = decodeValue(
            requireOptional(snapshot.output(), "output value"), snapshot.outputDeclaredType(), encoded, "/output/value").orElse(null);
        List<CommandEffectAttemptRecord> attempts = new java.util.ArrayList<>();
        for (PersistedAttemptSnapshotV1 attempt : snapshot.attempts()) {
            boolean current = attempt.attemptNumber() == snapshot.attempts().size();
            attempts.add(new CommandEffectAttemptRecord(
                attempt.attemptId(),
                snapshot.commandId(),
                attempt.attemptNumber(),
                attempt.executionId(),
                attempt.attemptNumber() == 1 ? CommandAttemptPurpose.INITIAL : CommandAttemptPurpose.RETRY,
                attempt.status(),
                current && attempt.status() == CommandEffectStatus.SUCCEEDED
                    ? Optional.ofNullable(currentOutput)
                    : Optional.empty(),
                requireOptional(attempt.errorClass(), "attempt error class").orElse(null),
                requireOptional(attempt.errorMessage(), "attempt error message").orElse(null),
                requireOptional(attempt.outcome(), "attempt outcome snapshot"),
                Optional.empty(),
                attempt.createdAtEpochMs(),
                attempt.updatedAtEpochMs()));
        }
        CommandEffectRecord record = new CommandEffectRecord(
            snapshot.tenantId(), snapshot.executionId(), snapshot.stepId(), snapshot.command(),
            snapshot.commandId(), Objects.requireNonNull(snapshot.status(), "command effect status must not be null"),
            decodeValue(requireOptional(snapshot.input(), "input value"), snapshot.inputDeclaredType(), encoded, "/input/value").orElse(null),
            currentOutput,
            requireOptional(snapshot.errorClass(), "error class").orElse(null),
            requireOptional(snapshot.errorMessage(), "error message").orElse(null),
            requireOptional(snapshot.outcome(), "outcome snapshot"),
            attempts,
            snapshot.createdAtEpochMs(),
            snapshot.updatedAtEpochMs());
        return new DecodedSnapshot(record, snapshot.inputDeclaredType(), snapshot.outputDeclaredType());
    }

    private PersistedAttemptSnapshotV3 encodeAttempt(
        CommandEffectAttemptRecord attempt,
        String outputDeclaredType
    ) {
        return new PersistedAttemptSnapshotV3(
            attempt.attemptId(),
            attempt.occurrenceId(),
            attempt.attemptNumber(),
            attempt.executionId(),
            attempt.purpose(),
            attempt.status(),
            encodeValue(attempt.output().orElse(null), outputDeclaredType),
            Optional.ofNullable(attempt.errorClass()),
            Optional.ofNullable(attempt.errorMessage()),
            attempt.outcome(),
            attempt.reason(),
            attempt.createdAtEpochMs(),
            attempt.updatedAtEpochMs(),
            attempt.recoveryBinding(),
            attempt.reconciliationReceipt());
    }

    private CommandEffectAttemptRecord decodeAttempt(
        PersistedAttemptSnapshotV3 attempt,
        String outputDeclaredType,
        String encoded,
        int index
    ) {
        return new CommandEffectAttemptRecord(
            attempt.attemptId(),
            attempt.occurrenceId(),
            attempt.attemptNumber(),
            attempt.executionId(),
            attempt.purpose(),
            attempt.status(),
            decodeValue(requireOptional(attempt.output(), "attempt output"), outputDeclaredType, encoded, "/attempts/" + index + "/output/value"),
            requireOptional(attempt.errorClass(), "attempt error class").orElse(null),
            requireOptional(attempt.errorMessage(), "attempt error message").orElse(null),
            requireOptional(attempt.outcome(), "attempt outcome snapshot"),
            requireOptional(attempt.reason(), "attempt reason"),
            attempt.createdAtEpochMs(),
            attempt.updatedAtEpochMs(),
            attempt.recoveryBinding() == null ? Optional.empty() : attempt.recoveryBinding(),
            attempt.reconciliationReceipt() == null ? Optional.empty() : attempt.reconciliationReceipt());
    }

    /** Stable digest of the exact typed durable value, with recursively sorted object members. */
    String digest(Object value, String declaredType) {
        if (opaque) {
            requireText(declaredType, "declared type");
        } else {
            resolve(declaredType); // Recovery never accepts an unresolved declared type.
        }
        try {
            var envelope = json.createObjectNode();
            envelope.put("declaredType", declaredType);
            envelope.set("typedValue", json.valueToTree(encodeValue(value, declaredType)));
            byte[] encoded = json.writeValueAsString(canonical(envelope)).getBytes(StandardCharsets.UTF_8);
            return java.util.HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(encoded));
        } catch (CommandEffectStoreException failure) {
            throw failure;
        } catch (Exception failure) {
            throw new CommandEffectStoreException("Failed computing typed Command value digest", failure);
        }
    }

    /** Encodes a worker-local typed value into a class-independent wire carrier. */
    public Optional<CommandEffectTypedValue> encodeWireValue(Object value, Optional<String> declaredType) {
        if (value == null) {
            return Optional.empty();
        }
        if (value instanceof OpaqueTypedValue opaqueValue) {
            try {
                return Optional.of(new CommandEffectTypedValue(
                    opaqueValue.runtimeType(),
                    opaqueValue.encoding(),
                    json.writeValueAsString(opaqueValue.value())));
            } catch (Exception failure) {
                throw new CommandEffectStoreException("Failed encoding opaque Command value", failure);
            }
        }
        String runtimeType = value.getClass().getName();
        if (declaredType != null && declaredType.isPresent()) {
            String expectedType = declaredType.orElseThrow();
            requireText(expectedType, "declared type");
            verifyDeclaredType(expectedType, value.getClass());
        }
        try {
            if (value instanceof MessageOrBuilder protobuf) {
                return Optional.of(new CommandEffectTypedValue(
                    runtimeType,
                    PROTOBUF_JSON_ENCODING,
                    PROTOBUF_PRINTER.print(protobuf)));
            }
            return Optional.of(new CommandEffectTypedValue(
                runtimeType,
                JSON_ENCODING,
                json.writeValueAsString(value)));
        } catch (Exception failure) {
            throw new CommandEffectStoreException("Failed encoding durable value of type " + runtimeType, failure);
        }
    }

    /** Decodes a wire carrier into an exact class-independent JSON tree without loading customer types. */
    public OpaqueTypedValue decodeWireValue(CommandEffectTypedValue wireValue) {
        Objects.requireNonNull(wireValue, "wire value must not be null");
        if (wireValue.runtimeType() == null || wireValue.runtimeType().isBlank()) {
            throw new IllegalArgumentException("runtime type must not be blank");
        }
        if (wireValue.encoding() == null || wireValue.encoding().isBlank()) {
            throw new IllegalArgumentException("value encoding must not be blank");
        }
        if (wireValue.jsonValue() == null || wireValue.jsonValue().isBlank()) {
            throw new IllegalArgumentException("wire value json must not be blank");
        }
        if (!JSON_ENCODING.equals(wireValue.encoding()) && !PROTOBUF_JSON_ENCODING.equals(wireValue.encoding())) {
            throw new IllegalArgumentException("Unsupported durable Command value encoding " + wireValue.encoding());
        }
        try {
            json.reader().with(StreamReadFeature.STRICT_DUPLICATE_DETECTION).readTree(wireValue.jsonValue());
            JsonNode exact = decodeExactJsonRoot(wireValue.jsonValue());
            return new OpaqueTypedValue(wireValue.runtimeType(), wireValue.encoding(), exact);
        } catch (RuntimeException failure) {
            throw new IllegalArgumentException("Malformed Command wire value JSON", failure);
        }
    }

    private JsonNode canonical(JsonNode value) {
        if (value.isObject()) {
            var result = json.createObjectNode();
            java.util.TreeSet<String> names = new java.util.TreeSet<>(value.propertyNames());
            names.forEach(name -> result.set(name, canonical(value.get(name))));
            return result;
        }
        if (value.isArray()) {
            var result = json.createArrayNode();
            value.forEach(item -> result.add(canonical(item)));
            return result;
        }
        return value;
    }

    void validateRecovery(CommandEffectRecord record, String inputType, String outputType) {
        for (CommandEffectAttemptRecord attempt : record.attempts()) {
            if (attempt.recoveryBinding().isEmpty()) {
                continue;
            }
            CommandRecoveryBinding binding = attempt.recoveryBinding().orElseThrow();
            String namedCommand = "native-binding:" + binding.binding().value() + "/" + binding.operationIdentity().operationId();
            String providerCommand = "native:" + binding.operationIdentity().providerId().value() + "/" + binding.operationIdentity().operationId();
            if (!binding.inputType().equals(inputType) || !binding.outputType().equals(outputType)
                || (!record.command().equals(namedCommand) && !record.command().equals(providerCommand))
                || !matchesDigest(binding.inputDigest(), record.input(), inputType)) {
                throw new CommandEffectValidationException("Durable Command recovery binding does not match original typed input");
            }
            if (attempt.reconciliationReceipt().isPresent()
                && !matchesDigest(attempt.reconciliationReceipt().orElseThrow().outputDigest(),
                    attempt.output().orElseThrow(), outputType)) {
                throw new CommandEffectValidationException("Durable Command receipt does not match typed output");
            }
            if (attempt.outcome().isPresent()) {
                CommandOutcomeSnapshot outcome = attempt.outcome().orElseThrow();
                if (!outcome.operationIdentity().equals(binding.operationIdentity())
                    || outcome.providerMajorVersion() != binding.providerMajorVersion()
                    || !outcome.configuration().equals(binding.operationConfiguration())) {
                    throw new CommandEffectValidationException("Durable Command outcome does not match original provider/configuration");
                }
            }
        }
        if (record.currentAttempt().recoveryBinding().isPresent() && record.status() == CommandEffectStatus.SUCCEEDED
            && (!record.outcome().equals(record.currentAttempt().outcome())
                || !digest(record.output(), outputType).equals(digest(record.currentAttempt().output().orElseThrow(), outputType)))) {
            throw new CommandEffectValidationException("Durable Command success conflicts with current attempt output/outcome");
        }
    }

    private Optional<TypedValueSnapshot> encodeValue(Object value, String declaredType) {
        if (value == null) {
            return Optional.empty();
        }
        if (value instanceof OpaqueTypedValue opaqueValue) {
            requireText(opaqueValue.runtimeType(), "runtime type");
            requireText(opaqueValue.encoding(), "value encoding");
            if (opaqueValue.value() == null) {
                throw new CommandEffectStoreException("Opaque durable typed value is missing its JSON value");
            }
            if (!JSON_ENCODING.equals(opaqueValue.encoding()) && !PROTOBUF_JSON_ENCODING.equals(opaqueValue.encoding())) {
                throw new CommandEffectStoreException("Unsupported durable Command value encoding " + opaqueValue.encoding());
            }
            return Optional.of(new TypedValueSnapshot(
                opaqueValue.runtimeType(), opaqueValue.encoding(), opaqueValue.value()));
        }
        String runtimeType = value.getClass().getName();
        verifyDeclaredType(declaredType, value.getClass());
        try {
            if (value instanceof MessageOrBuilder protobuf) {
                return Optional.of(new TypedValueSnapshot(
                    runtimeType,
                    PROTOBUF_JSON_ENCODING,
                    json.readTree(PROTOBUF_PRINTER.print(protobuf))));
            }
            return Optional.of(new TypedValueSnapshot(runtimeType, JSON_ENCODING, json.valueToTree(value)));
        } catch (Exception failure) {
            throw new CommandEffectStoreException("Failed encoding durable value of type " + runtimeType, failure);
        }
    }

    private Optional<Object> decodeValue(Optional<TypedValueSnapshot> snapshotValue, String declaredType, String encoded, String pointer) {
        if (snapshotValue.isEmpty()) {
            return Optional.empty();
        }
        TypedValueSnapshot snapshot = snapshotValue.orElseThrow();
        requireText(snapshot.runtimeType(), "runtime type");
        requireText(snapshot.encoding(), "value encoding");
        if (snapshot.value() == null) {
            throw new CommandEffectStoreException("Durable typed value is missing its JSON value");
        }
        if (!JSON_ENCODING.equals(snapshot.encoding()) && !PROTOBUF_JSON_ENCODING.equals(snapshot.encoding())) {
            throw new CommandEffectStoreException(
                "Unsupported durable Command value encoding " + snapshot.encoding());
        }
        if (opaque) {
            try {
                JsonNode exact = decodeExactJsonNode(encoded, pointer, JsonNode.class);
                return Optional.of(new OpaqueTypedValue(snapshot.runtimeType(), snapshot.encoding(), exact));
            } catch (CommandEffectStoreException failure) {
                throw failure;
            } catch (Exception failure) {
                throw new CommandEffectStoreException(
                    "Failed decoding opaque durable value as " + snapshot.runtimeType(), failure);
            }
        }
        Class<?> runtimeType = resolve(snapshot.runtimeType());
        verifyDeclaredType(declaredType, runtimeType);
        try {
            return Optional.of(switch (snapshot.encoding()) {
                // Read typed JSON directly: an intermediate JsonNode would round decimal timestamps through Double.
                // For container JsonNode types, preserve exact numeric token representations so both
                // 29-digit decimals and IEEE-754 double forms (-0.0, 1.0E7, 1.0E-4) reproduce identical digests.
                case JSON_ENCODING -> decodeJsonValue(runtimeType, encoded, pointer);
                case PROTOBUF_JSON_ENCODING -> decodeProtobuf(snapshot.value(), runtimeType);
                default -> throw new CommandEffectStoreException(
                    "Unsupported durable Command value encoding " + snapshot.encoding());
            });
        } catch (CommandEffectStoreException failure) {
            throw failure;
        } catch (Exception failure) {
            throw new CommandEffectStoreException(
                "Failed decoding durable value as " + runtimeType.getName(), failure);
        }
    }

    private JsonNode decodeExactJsonRoot(String rawJson) {
        try (JsonParser parser = json.createParser(rawJson)) {
            JsonToken token = parser.nextToken();
            if (token == null) {
                throw new IllegalArgumentException("Missing JSON value");
            }
            JsonNode decoded = readExactNode(parser, token);
            if (parser.nextToken() != null) {
                throw new IllegalArgumentException("Unexpected trailing JSON tokens");
            }
            return decoded;
        }
    }

    private Object decodeJsonValue(Class<?> runtimeType, String encoded, String pointer) throws IOException {
        if (runtimeType == JsonNode.class || runtimeType == ObjectNode.class || runtimeType == ArrayNode.class) {
            return decodeExactJsonNode(encoded, pointer, runtimeType);
        }
        if (runtimeType == DecimalNode.class) {
            return json.readerFor(runtimeType)
                .with(DeserializationFeature.USE_BIG_DECIMAL_FOR_FLOATS)
                .at(pointer)
                .readValue(encoded);
        }
        return json.readerFor(runtimeType).at(pointer).readValue(encoded);
    }

    private JsonNode decodeExactJsonNode(String encoded, String pointer, Class<?> runtimeType) {
        try (JsonParser raw = json.createParser(encoded);
             JsonParser filtered = new FilteringParserDelegate(
                 raw, new JsonPointerBasedFilter(pointer), TokenFilter.Inclusion.ONLY_INCLUDE_ALL, false)) {
            JsonToken token = filtered.nextToken();
            if (token == null) {
                throw new IllegalArgumentException("Missing JSON value at pointer " + pointer);
            }
            JsonNode decoded = readExactNode(filtered, token);
            if (!runtimeType.isInstance(decoded)) {
                throw new IllegalArgumentException(
                    "Expected " + runtimeType.getName() + " at " + pointer + " but decoded " + decoded.getClass().getName());
            }
            return decoded;
        }
    }

    private JsonNode readExactNode(JsonParser parser, JsonToken token) {
        JsonNodeFactory factory = json.getNodeFactory();
        return switch (token) {
            case START_OBJECT -> {
                ObjectNode obj = factory.objectNode();
                while (parser.nextToken() != JsonToken.END_OBJECT) {
                    String fieldName = parser.currentName();
                    JsonToken valueToken = parser.nextToken();
                    obj.set(fieldName, readExactNode(parser, valueToken));
                }
                yield obj;
            }
            case START_ARRAY -> {
                ArrayNode arr = factory.arrayNode();
                while (parser.nextToken() != JsonToken.END_ARRAY) {
                    arr.add(readExactNode(parser, parser.currentToken()));
                }
                yield arr;
            }
            case VALUE_STRING -> factory.stringNode(parser.getString());
            case VALUE_NUMBER_INT -> switch (parser.getNumberType()) {
                case INT -> factory.numberNode(parser.getIntValue());
                case LONG -> factory.numberNode(parser.getLongValue());
                default -> factory.numberNode(parser.getBigIntegerValue());
            };
            case VALUE_NUMBER_FLOAT -> decodeExactFloatingNode(factory, parser.getString());
            case VALUE_TRUE -> factory.booleanNode(true);
            case VALUE_FALSE -> factory.booleanNode(false);
            case VALUE_NULL -> factory.nullNode();
            default -> throw new IllegalArgumentException("Unexpected JSON token " + token);
        };
    }

    private static JsonNode decodeExactFloatingNode(JsonNodeFactory factory, String rawText) {
        BigDecimal exact = new BigDecimal(rawText);
        if (isNegativeZeroText(rawText, exact) || isCanonicalDoubleExponentText(rawText)) {
            return factory.numberNode(Double.parseDouble(rawText));
        }
        return factory.numberNode(exact);
    }

    private static boolean isNegativeZeroText(String rawText, BigDecimal exact) {
        return exact.signum() == 0 && "-0.0".equals(rawText);
    }

    private static boolean isCanonicalDoubleExponentText(String rawText) {
        if (rawText.indexOf('e') < 0 && rawText.indexOf('E') < 0) {
            return false;
        }
        double parsed = Double.parseDouble(rawText);
        return Double.isFinite(parsed) && Double.toString(parsed).equals(rawText);
    }

    private Object decodeProtobuf(JsonNode value, Class<?> runtimeType) throws Exception {
        if (!Message.class.isAssignableFrom(runtimeType)) {
            throw new CommandEffectStoreException(
                "Durable protobuf value declares non-protobuf type " + runtimeType.getName());
        }
        Message.Builder builder = (Message.Builder) runtimeType.getMethod("newBuilder").invoke(null);
        JsonFormat.parser().merge(json.writeValueAsString(value), builder);
        return builder.build();
    }

    void verifyDeclaredType(String declaredType, Class<?> runtimeType) {
        Optional<Class<?>> resolved = tryResolve(declaredType);
        if (resolved.isPresent() && !resolved.orElseThrow().isAssignableFrom(runtimeType)) {
            throw new CommandEffectValidationException(
                "Durable value type " + runtimeType.getName()
                    + " is incompatible with declared Command type " + declaredType);
        }
    }

    private Optional<Class<?>> tryResolve(String className) {
        if (className == null || className.isBlank()) {
            return Optional.empty();
        }
        try {
            return Optional.of(resolveClass(className));
        } catch (ClassNotFoundException ignored) {
            return Optional.empty();
        }
    }

    private Class<?> resolve(String className) {
        try {
            return resolveClass(className);
        } catch (ClassNotFoundException failure) {
            throw new CommandEffectStoreException(
                "Durable Command value type is not available: " + className, failure);
        }
    }

    private boolean matchesDigest(String expectedDigest, Object value, String declaredType) {
        if (expectedDigest.equals(digest(value, declaredType))) {
            return true;
        }
        String legacyDeclared = toLegacyJacksonTypeName(declaredType);
        String currentRuntime = value == null ? null
            : (value instanceof OpaqueTypedValue opaqueValue ? opaqueValue.runtimeType() : value.getClass().getName());
        String legacyRuntime = currentRuntime == null ? null : toLegacyJacksonTypeName(currentRuntime);
        if (legacyDeclared.equals(declaredType) && (legacyRuntime == null || legacyRuntime.equals(currentRuntime))) {
            return false;
        }
        return expectedDigest.equals(digestWithTypeNames(value, legacyDeclared, legacyRuntime));
    }

    private String digestWithTypeNames(Object value, String declaredType, String runtimeTypeOverride) {
        try {
            var envelope = json.createObjectNode();
            envelope.put("declaredType", declaredType);
            Optional<TypedValueSnapshot> encodedValue = encodeValue(value, declaredType);
            if (encodedValue.isPresent() && runtimeTypeOverride != null) {
                TypedValueSnapshot raw = encodedValue.orElseThrow();
                encodedValue = Optional.of(new TypedValueSnapshot(runtimeTypeOverride, raw.encoding(), raw.value()));
            }
            envelope.set("typedValue", json.valueToTree(encodedValue));
            byte[] encoded = json.writeValueAsString(canonical(envelope)).getBytes(StandardCharsets.UTF_8);
            return java.util.HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(encoded));
        } catch (CommandEffectStoreException failure) {
            throw failure;
        } catch (Exception failure) {
            throw new CommandEffectStoreException("Failed computing legacy-compatible typed Command value digest", failure);
        }
    }

    private static String normalizeJacksonTypeName(String className) {
        if ("com.fasterxml.jackson.databind.JsonNode".equals(className)) {
            return JsonNode.class.getName();
        }
        if (className != null && className.startsWith("com.fasterxml.jackson.databind.node.")) {
            return "tools.jackson.databind.node." + className.substring("com.fasterxml.jackson.databind.node.".length());
        }
        return className;
    }

    private static String toLegacyJacksonTypeName(String className) {
        if (JsonNode.class.getName().equals(className)) {
            return "com.fasterxml.jackson.databind.JsonNode";
        }
        if (className != null && className.startsWith("tools.jackson.databind.node.")) {
            return "com.fasterxml.jackson.databind.node." + className.substring("tools.jackson.databind.node.".length());
        }
        return className;
    }

    private Class<?> resolveClass(String className) throws ClassNotFoundException {
        String normalized = normalizeJacksonTypeName(className);
        try {
            return classLoader.loadClass(normalized);
        } catch (ClassNotFoundException original) {
            String[] segments = normalized.split("\\.");
            for (int packageSegments = segments.length - 2; packageSegments >= 1; packageSegments--) {
                String packageName = String.join(".", Arrays.copyOfRange(segments, 0, packageSegments));
                String nestedTypeName = String.join("$", Arrays.copyOfRange(segments, packageSegments, segments.length));
                try {
                    return classLoader.loadClass(packageName + "." + nestedTypeName);
                } catch (ClassNotFoundException ignored) {
                    // Try the next possible package/type boundary.
                }
            }
            throw original;
        }
    }

    private static void requireText(String value, String field) {
        if (value == null || value.isBlank()) {
            throw new CommandEffectStoreException(field + " must not be blank");
        }
    }

    private static <T> Optional<T> requireOptional(Optional<T> value, String field) {
        if (value == null) {
            throw new CommandEffectStoreException("Durable Command effect is missing " + field + " metadata");
        }
        return value;
    }

    public record OpaqueTypedValue(
        String runtimeType,
        String encoding,
        JsonNode value
    ) {
        public OpaqueTypedValue {
            requireText(runtimeType, "runtime type");
            requireText(encoding, "value encoding");
            Objects.requireNonNull(value, "opaque JSON value must not be null");
        }
    }

    public record DecodedSnapshot(
        CommandEffectRecord record,
        String inputDeclaredType,
        String outputDeclaredType
    ) {
    }

    private record TypedValueSnapshot(
        String runtimeType,
        String encoding,
        JsonNode value
    ) {
    }

    private record PersistedAttemptSnapshotV3(
        String attemptId,
        String occurrenceId,
        int attemptNumber,
        String executionId,
        CommandAttemptPurpose purpose,
        CommandEffectStatus status,
        Optional<TypedValueSnapshot> output,
        Optional<String> errorClass,
        Optional<String> errorMessage,
        Optional<CommandOutcomeSnapshot> outcome,
        Optional<String> reason,
        long createdAtEpochMs,
        long updatedAtEpochMs,
        Optional<CommandRecoveryBinding> recoveryBinding,
        Optional<CommandReconciliationReceipt> reconciliationReceipt
    ) {
    }

    private record PersistedSnapshotV3(
        int schemaVersion,
        String tenantId,
        String executionId,
        String stepId,
        String command,
        String commandId,
        CommandEffectStatus status,
        Optional<TypedValueSnapshot> input,
        Optional<TypedValueSnapshot> output,
        Optional<String> errorClass,
        Optional<String> errorMessage,
        Optional<CommandOutcomeSnapshot> outcome,
        List<PersistedAttemptSnapshotV3> attempts,
        long createdAtEpochMs,
        long updatedAtEpochMs,
        String inputDeclaredType,
        String outputDeclaredType
    ) {
    }

    private record PersistedAttemptSnapshotV1(
        String attemptId,
        int attemptNumber,
        String executionId,
        CommandEffectStatus status,
        Optional<String> errorClass,
        Optional<String> errorMessage,
        Optional<CommandOutcomeSnapshot> outcome,
        long createdAtEpochMs,
        long updatedAtEpochMs
    ) {
    }

    private record PersistedSnapshotV1(
        int schemaVersion,
        String tenantId,
        String executionId,
        String stepId,
        String command,
        String commandId,
        CommandEffectStatus status,
        Optional<TypedValueSnapshot> input,
        Optional<TypedValueSnapshot> output,
        Optional<String> errorClass,
        Optional<String> errorMessage,
        Optional<CommandOutcomeSnapshot> outcome,
        List<PersistedAttemptSnapshotV1> attempts,
        long createdAtEpochMs,
        long updatedAtEpochMs,
        String inputDeclaredType,
        String outputDeclaredType
    ) {
    }
}
