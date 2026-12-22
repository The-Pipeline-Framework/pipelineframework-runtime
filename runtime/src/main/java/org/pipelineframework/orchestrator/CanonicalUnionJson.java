package org.pipelineframework.orchestrator;

import com.fasterxml.jackson.annotation.JsonFormat;
import com.fasterxml.jackson.annotation.JsonTypeInfo;
import tools.jackson.core.JsonGenerator;
import tools.jackson.core.JsonParser;
import tools.jackson.core.JsonToken;
import tools.jackson.core.StreamReadFeature;
import tools.jackson.core.type.WritableTypeId;
import tools.jackson.databind.BeanDescription;
import tools.jackson.databind.BeanProperty;
import tools.jackson.databind.DatabindException;
import tools.jackson.databind.DeserializationConfig;
import tools.jackson.databind.DeserializationContext;
import tools.jackson.databind.JavaType;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.SerializationConfig;
import tools.jackson.databind.SerializationContext;
import tools.jackson.databind.ValueDeserializer;
import tools.jackson.databind.ValueSerializer;
import tools.jackson.databind.cfg.MapperConfig;
import tools.jackson.databind.deser.Deserializers;
import tools.jackson.databind.deser.std.StdDeserializer;
import tools.jackson.databind.introspect.Annotated;
import tools.jackson.databind.introspect.AnnotatedClass;
import tools.jackson.databind.introspect.NopAnnotationIntrospector;
import tools.jackson.databind.jsontype.NamedType;
import tools.jackson.databind.jsontype.TypeDeserializer;
import tools.jackson.databind.jsontype.TypeIdResolver;
import tools.jackson.databind.jsontype.TypeSerializer;
import tools.jackson.databind.jsontype.impl.StdTypeResolverBuilder;
import tools.jackson.databind.module.SimpleModule;
import tools.jackson.databind.ser.Serializers;
import tools.jackson.databind.ser.std.StdSerializer;
import java.io.IOException;
import java.lang.invoke.MethodHandle;
import java.lang.invoke.MethodHandles;
import java.lang.reflect.Constructor;
import java.lang.reflect.Method;
import java.lang.reflect.RecordComponent;
import java.lang.reflect.Type;
import java.util.Collection;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;
import org.pipelineframework.config.pipeline.PipelineJson;

/** Codec-local polymorphism: Jackson owns object/container traversal, declared sealed types own case admission. */
final class CanonicalUnionJson {
    private static final JsonTypeInfo.Value SEALED_UNION_TYPE_INFO = JsonTypeInfo.Value.construct(
        JsonTypeInfo.Id.CUSTOM, JsonTypeInfo.As.WRAPPER_OBJECT, "case", null, false, null);
    private static final JsonTypeInfo.Value NO_TYPE_INFO = JsonTypeInfo.Value.construct(
        JsonTypeInfo.Id.NONE, null, null, null, false, null);

    private CanonicalUnionJson() {
    }

    static ObjectMapper mapper() {
        return mapper(Map.of());
    }

    static ObjectMapper mapper(Map<String, Map<String, Object>> definitions) {
        return mapper(definitions, Optional.empty());
    }

    static ObjectMapper mapper(Map<String, Map<String, Object>> definitions, Optional<String> canonicalIdentity) {
        Map<String, Map<String, Object>> selectedDefinitions = reachableDefinitions(definitions, canonicalIdentity);
        Set<String> declaredWrapperClasses = declaredWrapperClasses(selectedDefinitions);
        return PipelineJson.rebuild()
            .enable(StreamReadFeature.STRICT_DUPLICATE_DETECTION)
            .addModule(new SimpleModule("durable-canonical-unions") {
                @Override
                public void setupModule(SetupContext context) {
                    super.setupModule(context);
                    context.insertAnnotationIntrospector(new NopAnnotationIntrospector() {
                        @Override
                        public JsonTypeInfo.Value findPolymorphicTypeInfo(MapperConfig<?> config, Annotated annotated) {
                            if (!(annotated instanceof AnnotatedClass ac)) {
                                return super.findPolymorphicTypeInfo(config, annotated);
                            }
                            Class<?> raw = ac.getRawType();
                            if (raw == org.pipelineframework.type.CanonicalFieldValue.class) {
                                return super.findPolymorphicTypeInfo(config, annotated);
                            }
                            if (raw.isSealed() && !raw.isEnum()) {
                                return SEALED_UNION_TYPE_INFO;
                            }
                            // Canonical concrete values must not inherit application Jackson type envelopes.
                            return NO_TYPE_INFO;
                        }

                        @Override
                        public Object findTypeResolverBuilder(MapperConfig<?> config, Annotated annotated) {
                            if (!(annotated instanceof AnnotatedClass ac)) {
                                return super.findTypeResolverBuilder(config, annotated);
                            }
                            Class<?> raw = ac.getRawType();
                            if (raw == org.pipelineframework.type.CanonicalFieldValue.class) {
                                return super.findTypeResolverBuilder(config, annotated);
                            }
                            if (raw.isSealed() && !raw.isEnum()) {
                                return new UnionResolver(selectedDefinitions);
                            }
                            return null;
                        }
                    });
                    if (!selectedDefinitions.isEmpty()) {
                        context.addSerializers(new CanonicalWrapperSerializers(declaredWrapperClasses, selectedDefinitions));
                        context.addDeserializers(new CanonicalWrapperDeserializers(declaredWrapperClasses));
                    }
                }
            })
            .build();
    }

    private static Set<String> declaredWrapperClasses(Map<String, Map<String, Object>> definitions) {
        Set<String> wrappers = new java.util.HashSet<>();
        for (var definition : definitions.values()) {
            if (definition.get("runtimeClass") instanceof String runtimeClass
                && !runtimeClass.isBlank()
                && definition.get("definition") instanceof Map<?, ?> schema
                && "wrapper".equals(schema.get("kind"))) {
                wrappers.add(runtimeClass);
            }
        }
        return Set.copyOf(wrappers);
    }

    private static Map<String, Map<String, Object>> reachableDefinitions(
        Map<String, Map<String, Object>> definitions, Optional<String> canonicalIdentity
    ) {
        if (canonicalIdentity.isEmpty() || definitions.isEmpty()) return definitions;
        String root = canonicalIdentity.orElseThrow();
        while (root.startsWith("List<") && root.endsWith(">")) root = root.substring(5, root.length() - 1);
        Map<String, Map<String, Object>> selected = new java.util.HashMap<>();
        collectDefinition(root, definitions, selected);
        return Map.copyOf(selected);
    }

    private static void collectDefinition(String id, Map<String, Map<String, Object>> definitions,
                                          Map<String, Map<String, Object>> selected) {
        var definition = definitions.get(id);
        if (definition == null || selected.putIfAbsent(id, definition) != null) return;
        collectReferences(definition.get("definition"), definitions, selected);
    }

    private static void collectReferences(Object value, Map<String, Map<String, Object>> definitions,
                                          Map<String, Map<String, Object>> selected) {
        if (value instanceof Map<?, ?> map) {
            if (map.get("id") instanceof String id) collectDefinition(id, definitions, selected);
            map.values().forEach(item -> collectReferences(item, definitions, selected));
        } else if (value instanceof Collection<?> items) {
            items.forEach(item -> collectReferences(item, definitions, selected));
        }
    }

    private static boolean isSingleValueRecord(Class<?> candidate) {
        if (candidate == null || !candidate.isRecord()) {
            return false;
        }
        RecordComponent[] components = candidate.getRecordComponents();
        return components.length == 1 && "value".equals(components[0].getName());
    }

    private static String canonicalVariantClassName(String discriminator) {
        if (discriminator == null || discriminator.isBlank()) {
            throw new IllegalArgumentException("Canonical union discriminator must not be blank");
        }
        return Character.toUpperCase(discriminator.charAt(0)) + discriminator.substring(1);
    }

    private static MethodHandle unreflectMethod(Class<?> owner, Method method) throws IllegalAccessException {
        try {
            return MethodHandles.publicLookup().unreflect(method);
        } catch (IllegalAccessException ignored) {
            return MethodHandles.privateLookupIn(owner, MethodHandles.lookup()).unreflect(method);
        }
    }

    private static MethodHandle unreflectConstructor(Class<?> owner, Constructor<?> constructor)
        throws IllegalAccessException {
        try {
            return MethodHandles.publicLookup().unreflectConstructor(constructor);
        } catch (IllegalAccessException ignored) {
            return MethodHandles.privateLookupIn(owner, MethodHandles.lookup()).unreflectConstructor(constructor);
        }
    }

    private record SingleValueRecordHandle(
        Class<?> recordClass,
        Type genericValueType,
        MethodHandle accessor,
        MethodHandle constructor
    ) {
        static SingleValueRecordHandle of(Class<?> recordClass) {
            RecordComponent component = recordClass.getRecordComponents()[0];
            try {
                MethodHandle accessor = unreflectMethod(recordClass, component.getAccessor());
                Constructor<?> ctor = recordClass.getDeclaredConstructor(component.getType());
                MethodHandle constructor = unreflectConstructor(recordClass, ctor);
                return new SingleValueRecordHandle(recordClass, component.getGenericType(), accessor, constructor);
            } catch (NoSuchMethodException | IllegalAccessException e) {
                throw new IllegalArgumentException(
                    "Cannot access canonical single-value record " + recordClass.getName(), e);
            }
        }

        Object readValue(Object instance, JsonGenerator generator) {
            try {
                return accessor.invoke(instance);
            } catch (Error e) {
                throw e;
            } catch (Throwable e) {
                throw DatabindException.from(generator,
                    "Failed reading value from canonical record " + recordClass.getName(), e);
            }
        }

        Object construct(Object value, JsonParser parser) {
            try {
                return constructor.invoke(value);
            } catch (Error e) {
                throw e;
            } catch (Throwable e) {
                throw DatabindException.from(parser,
                    "Failed constructing canonical record " + recordClass.getName() + ": " + e.getMessage(), e);
            }
        }
    }

    private static final class CanonicalWrapperSerializers extends Serializers.Base {
        private final Set<String> declaredWrapperClasses;
        private final Map<String, Map<String, Object>> definitions;

        private CanonicalWrapperSerializers(
            Set<String> declaredWrapperClasses,
            Map<String, Map<String, Object>> definitions
        ) {
            this.declaredWrapperClasses = declaredWrapperClasses;
            this.definitions = definitions;
        }

        @Override
        public ValueSerializer<?> findSerializer(
            SerializationConfig config,
            JavaType type,
            BeanDescription.Supplier beanDescRef,
            JsonFormat.Value formatOverrides
        ) {
            Class<?> raw = type.getRawClass();
            if (!isSingleValueRecord(raw)) {
                return null;
            }
            if (declaredWrapperClasses.contains(raw.getName()) || isDeclaredUnionWrapperVariant(raw, definitions)) {
                return new SingleValueUnwrappingSerializer(SingleValueRecordHandle.of(raw));
            }
            return null;
        }

        private static boolean isDeclaredUnionWrapperVariant(
            Class<?> candidate,
            Map<String, Map<String, Object>> definitions
        ) {
            for (Class<?> iface : candidate.getInterfaces()) {
                if (!iface.isSealed() || iface.isEnum()) {
                    continue;
                }
                for (var definition : definitions.values()) {
                    if (!iface.getName().equals(definition.get("runtimeClass"))
                        || !(definition.get("definition") instanceof Map<?, ?> schema)
                        || !"union".equals(schema.get("kind"))
                        || !(schema.get("variants") instanceof java.util.List<?> variants)) {
                        continue;
                    }
                    if (matchesWrapperVariant(candidate, variants, definitions)) {
                        return true;
                    }
                }
            }
            return false;
        }

        private static boolean matchesWrapperVariant(
            Class<?> candidate,
            java.util.List<?> variants,
            Map<String, Map<String, Object>> definitions
        ) {
            for (Object rawVariant : variants) {
                if (!(rawVariant instanceof Map<?, ?> variant)
                    || !(variant.get("discriminator") instanceof String label)
                    || !(variant.get("payload") instanceof Map<?, ?> payload)) {
                    continue;
                }
                String payloadKind = payload.get("kind") instanceof String kind ? kind : "named";
                if ("named".equals(payloadKind) && payload.get("id") instanceof String payloadId) {
                    var target = definitions.get(payloadId);
                    if (target != null && candidate.getName().equals(target.get("runtimeClass"))) {
                        return false;
                    }
                }
                if (candidate.getSimpleName().equals(canonicalVariantClassName(label))) {
                    return true;
                }
            }
            return false;
        }
    }

    private static final class CanonicalWrapperDeserializers extends Deserializers.Base {
        private final Set<String> declaredWrapperClasses;

        private CanonicalWrapperDeserializers(Set<String> declaredWrapperClasses) {
            this.declaredWrapperClasses = declaredWrapperClasses;
        }

        @Override
        public boolean hasDeserializerFor(DeserializationConfig config, Class<?> valueType) {
            return declaredWrapperClasses.contains(valueType.getName()) && isSingleValueRecord(valueType);
        }

        @Override
        public ValueDeserializer<?> findBeanDeserializer(
            JavaType type,
            DeserializationConfig config,
            BeanDescription.Supplier beanDescRef
        ) {
            Class<?> raw = type.getRawClass();
            if (declaredWrapperClasses.contains(raw.getName()) && isSingleValueRecord(raw)) {
                return new CanonicalWrapperDeserializer(SingleValueRecordHandle.of(raw));
            }
            return null;
        }
    }

    private static final class SingleValueUnwrappingSerializer extends StdSerializer<Object> {
        private final SingleValueRecordHandle handle;

        private SingleValueUnwrappingSerializer(SingleValueRecordHandle handle) {
            super(handle.recordClass());
            this.handle = handle;
        }

        @Override
        public void serialize(Object value, JsonGenerator generator, SerializationContext ctxt) {
            Object inner = handle.readValue(value, generator);
            if (inner == null) {
                ctxt.defaultSerializeNullValue(generator);
                return;
            }
            JavaType innerType = ctxt.getTypeFactory().constructType(handle.genericValueType());
            TypeSerializer innerTypeSer = ctxt.findTypeSerializer(innerType);
            if (innerTypeSer != null) {
                ValueSerializer<Object> runtimeSerializer = ctxt.findPrimaryPropertySerializer(inner.getClass(), null);
                runtimeSerializer.serializeWithType(inner, generator, ctxt, innerTypeSer);
            } else {
                ValueSerializer<Object> serializer = ctxt.findTypedValueSerializer(innerType, true);
                serializer.serialize(inner, generator, ctxt);
            }
        }

        @Override
        public void serializeWithType(
            Object value,
            JsonGenerator generator,
            SerializationContext ctxt,
            TypeSerializer typeSer
        ) {
            WritableTypeId typeId = typeSer.writeTypePrefix(
                generator, ctxt, typeSer.typeId(value, JsonToken.VALUE_EMBEDDED_OBJECT));
            serialize(value, generator, ctxt);
            typeSer.writeTypeSuffix(generator, ctxt, typeId);
        }
    }

    private static final class CanonicalWrapperDeserializer extends StdDeserializer<Object> {
        private final SingleValueRecordHandle handle;

        private CanonicalWrapperDeserializer(SingleValueRecordHandle handle) {
            super(handle.recordClass());
            this.handle = handle;
        }

        @Override
        public Object deserialize(JsonParser parser, DeserializationContext context) {
            JsonNode node = context.readTree(parser);
            JavaType innerType = context.getTypeFactory().constructType(handle.genericValueType());
            try {
                Object inner = context.readTreeAsValue(node, innerType);
                return handle.construct(inner, parser);
            } catch (RuntimeException primaryFailure) {
                if (node != null && node.isObject() && node.size() == 1 && node.has("value")) {
                    JsonNode wrappedValue = node.get("value");
                    if (wrappedValue == null || wrappedValue.isNull()) {
                        return handle.construct(null, parser);
                    }
                    try {
                        Object legacyInner = context.readTreeAsValue(wrappedValue, innerType);
                        return handle.construct(legacyInner, parser);
                    } catch (RuntimeException ignored) {
                        // Fall through and throw primaryFailure for clear diagnostics.
                    }
                }
                throw primaryFailure;
            }
        }
    }

    private record Union(
        JavaType type,
        Map<String, Class<?>> cases,
        Optional<MethodHandle> discriminator,
        Map<Class<?>, String> compiledDiscriminators,
        Map<String, Class<?>> discriminatorsToCases,
        Map<Class<?>, SingleValueRecordHandle> decodeWrapperVariants
    ) {
        static Union of(JavaType type, Map<String, Map<String, Object>> definitions) {
            // Jackson's dynamic case serializer erases a generic union's parameters. Fail before writing lossy JSON.
            // Generic records and containers whose values are non-generic unions remain supported.
            if (type.hasGenericTypes() || type.getRawClass().getTypeParameters().length > 0) {
                throw new IllegalArgumentException("Parameterized canonical unions are not supported: " + type);
            }
            Map<String, Class<?>> cases = new TreeMap<>();
            for (Class<?> candidate : type.getRawClass().getPermittedSubclasses()) {
                if (candidate.getTypeParameters().length > 0) {
                    throw new IllegalArgumentException("Parameterized canonical union cases are not supported: " + candidate);
                }
                if (cases.put(candidate.getSimpleName(), candidate) != null) {
                    throw new IllegalArgumentException("Ambiguous canonical union case in " + type);
                }
            }
            Optional<MethodHandle> discriminator;
            try {
                Method method = type.getRawClass().getMethod("discriminator");
                if (method.getReturnType() != String.class || method.getParameterCount() != 0) {
                    throw new IllegalArgumentException("Canonical union discriminator must return String: " + type);
                }
                discriminator = Optional.of(unreflectMethod(type.getRawClass(), method));
            } catch (NoSuchMethodException e) {
                discriminator = Optional.empty();
            } catch (IllegalAccessException e) {
                throw new IllegalArgumentException("Cannot access canonical union discriminator: " + type, e);
            }
            Map<Class<?>, String> compiledLabels = new java.util.HashMap<>();
            Map<String, Class<?>> labelToCase = new java.util.HashMap<>();
            Map<Class<?>, SingleValueRecordHandle> wrapperVariants = new java.util.HashMap<>();
            boolean matchedCompiledUnion = inspectCompiledVariants(
                type, cases, definitions, compiledLabels, labelToCase, wrapperVariants);
            if (!matchedCompiledUnion && discriminator.isPresent()) {
                for (Class<?> candidate : cases.values()) {
                    if (candidate.getDeclaringClass() == type.getRawClass() && isSingleValueRecord(candidate)) {
                        wrapperVariants.put(candidate, SingleValueRecordHandle.of(candidate));
                    }
                }
            }
            return new Union(
                type,
                Map.copyOf(cases),
                discriminator,
                Map.copyOf(compiledLabels),
                Map.copyOf(labelToCase),
                Map.copyOf(wrapperVariants));
        }

        private static boolean inspectCompiledVariants(
            JavaType type,
            Map<String, Class<?>> cases,
            Map<String, Map<String, Object>> definitions,
            Map<Class<?>, String> compiledLabels,
            Map<String, Class<?>> labelToCase,
            Map<Class<?>, SingleValueRecordHandle> wrapperVariants
        ) {
            boolean matchedUnion = false;
            for (var definition : definitions.values()) {
                if (!type.getRawClass().getName().equals(definition.get("runtimeClass"))
                    || !(definition.get("definition") instanceof Map<?, ?> schema)
                    || !"union".equals(schema.get("kind"))
                    || !(schema.get("variants") instanceof java.util.List<?> variants)) {
                    continue;
                }
                matchedUnion = true;
                for (Object raw : variants) {
                    if (!(raw instanceof Map<?, ?> variant)
                        || !(variant.get("discriminator") instanceof String label)
                        || label.isBlank()
                        || !(variant.get("payload") instanceof Map<?, ?> payload)) {
                        throw new IllegalArgumentException("Incomplete compiled union variant for " + type);
                    }
                    String payloadKind = payload.get("kind") instanceof String kind ? kind : "named";
                    Class<?> directMatch = null;
                    if ("named".equals(payloadKind)) {
                        if (!(payload.get("id") instanceof String payloadId)) {
                            throw new IllegalArgumentException("Incomplete compiled union variant for " + type);
                        }
                        var target = definitions.get(payloadId);
                        if (target == null) {
                            throw new IllegalArgumentException("Missing compiled union payload " + payloadId);
                        }
                        for (Class<?> candidate : cases.values()) {
                            if (!candidate.getName().equals(target.get("runtimeClass"))) {
                                continue;
                            }
                            directMatch = candidate;
                            registerCompiledLabel(compiledLabels, labelToCase, candidate, label);
                        }
                    } else if (!"scalar".equals(payloadKind) && !"map".equals(payloadKind)) {
                        throw new IllegalArgumentException("Unsupported compiled union payload kind '" + payloadKind
                            + "' for " + type);
                    }
                    if (directMatch == null) {
                        Class<?> wrapperCandidate = cases.get(canonicalVariantClassName(label));
                        if (isSingleValueRecord(wrapperCandidate)) {
                            registerCompiledLabel(compiledLabels, labelToCase, wrapperCandidate, label);
                            wrapperVariants.put(wrapperCandidate, SingleValueRecordHandle.of(wrapperCandidate));
                        }
                    }
                }
            }
            return matchedUnion;
        }

        private static void registerCompiledLabel(
            Map<Class<?>, String> compiledLabels,
            Map<String, Class<?>> labelToCase,
            Class<?> candidate,
            String label
        ) {
            String previous = compiledLabels.putIfAbsent(candidate, label);
            if (previous != null && !previous.equals(label)) {
                throw new IllegalArgumentException("Ambiguous compiled discriminator for " + candidate.getName());
            }
            labelToCase.putIfAbsent(label, candidate);
        }

        Class<?> resolveByDiscriminator(String label) {
            if (label == null || label.isBlank()) {
                return null;
            }
            Class<?> compiled = discriminatorsToCases.get(label);
            if (compiled != null) {
                return compiled;
            }
            Class<?> direct = cases.get(label);
            if (direct != null) {
                return direct;
            }
            if (discriminator.isPresent()) {
                return cases.get(canonicalVariantClassName(label));
            }
            return null;
        }

        String discriminator(Object value) throws IOException {
            String compiled = compiledDiscriminators.get(value.getClass());
            if (compiled != null) return compiled;
            return legacyDiscriminator(value);
        }

        String legacyDiscriminator(Object value) throws IOException {
            try {
                String result = discriminator.isPresent()
                    ? (String) discriminator.orElseThrow().invoke(value) : value.getClass().getSimpleName();
                if (result == null || result.isBlank()) {
                    throw new IllegalArgumentException("Canonical union discriminator must not be blank");
                }
                return result;
            } catch (Error e) {
                throw e;
            } catch (Throwable e) {
                throw new IOException("Failed resolving canonical union discriminator for " + type, e);
            }
        }
    }

    private static final class UnionResolver extends StdTypeResolverBuilder {
        private final Map<String, Map<String, Object>> definitions;

        private UnionResolver(Map<String, Map<String, Object>> definitions) {
            this.definitions = definitions;
        }
        @Override
        public TypeSerializer buildTypeSerializer(
            SerializationContext ctxt, JavaType baseType, Collection<NamedType> subtypes
        ) {
            return new UnionSerializer(Union.of(baseType, definitions));
        }

        @Override
        public TypeDeserializer buildTypeDeserializer(
            DeserializationContext ctxt, JavaType baseType, Collection<NamedType> subtypes
        ) {
            return new UnionDeserializer(Union.of(baseType, definitions));
        }
    }

    private static final class UnionSerializer extends TypeSerializer {
        private final Union union;

        private UnionSerializer(Union union) {
            this.union = union;
        }

        @Override public TypeSerializer forProperty(SerializationContext ctxt, BeanProperty property) { return this; }
        @Override public JsonTypeInfo.As getTypeInclusion() { return JsonTypeInfo.As.WRAPPER_OBJECT; }
        @Override public String getPropertyName() { return "case"; }
        @Override public TypeIdResolver getTypeIdResolver() { return null; }

        @Override
        public WritableTypeId writeTypePrefix(JsonGenerator generator, SerializationContext ctxt, WritableTypeId id) {
            Object value = id.forValue;
            String caseName = value.getClass().getSimpleName();
            if (union.cases().get(caseName) != value.getClass()) {
                throw DatabindException.from(generator, "Undeclared canonical union case for " + union.type());
            }
            try {
                generator.writeStartObject();
                generator.writeStringProperty("discriminator", union.discriminator(value));
                generator.writeStringProperty("case", caseName);
                generator.writeName("value");
                if (id.valueShape == JsonToken.START_OBJECT) {
                    generator.writeStartObject(value);
                } else if (id.valueShape == JsonToken.START_ARRAY) {
                    generator.writeStartArray(value);
                }
                return id;
            } catch (IOException e) {
                throw DatabindException.from(generator, "Failed writing canonical union prefix", e);
            }
        }

        @Override
        public WritableTypeId writeTypeSuffix(JsonGenerator generator, SerializationContext ctxt, WritableTypeId id) {
            if (id.valueShape == JsonToken.START_OBJECT) {
                generator.writeEndObject();
            } else if (id.valueShape == JsonToken.START_ARRAY) {
                generator.writeEndArray();
            }
            generator.writeEndObject();
            return id;
        }
    }

    private static final class UnionDeserializer extends TypeDeserializer {
        private final Union union;

        private UnionDeserializer(Union union) {
            this.union = union;
        }

        @Override public TypeDeserializer forProperty(BeanProperty property) { return this; }
        @Override public JsonTypeInfo.As getTypeInclusion() { return JsonTypeInfo.As.WRAPPER_OBJECT; }
        @Override public String getPropertyName() { return "case"; }
        @Override public TypeIdResolver getTypeIdResolver() { return null; }
        @Override public Class<?> getDefaultImpl() { return null; }
        @Override public Object deserializeTypedFromObject(JsonParser p, DeserializationContext c) {
            return deserializeTypedFromAny(p, c);
        }
        @Override public Object deserializeTypedFromArray(JsonParser p, DeserializationContext c) {
            return deserializeTypedFromAny(p, c);
        }
        @Override public Object deserializeTypedFromScalar(JsonParser p, DeserializationContext c) {
            return deserializeTypedFromAny(p, c);
        }

        @Override
        public Object deserializeTypedFromAny(JsonParser parser, DeserializationContext context) {
            JsonNode envelope = context.readTree(parser);
            if (!envelope.isObject()) {
                throw DatabindException.from(parser, "Malformed canonical union durable payload for " + union.type());
            }
            JsonNode caseNode = envelope.get("case");
            JsonNode discriminator = envelope.get("discriminator");
            JsonNode valueNode = envelope.get("value");
            boolean threeField = envelope.size() == 3 && caseNode != null && caseNode.isString()
                && discriminator != null && discriminator.isString() && valueNode != null && !valueNode.isNull();
            boolean twoField = envelope.size() == 2 && caseNode == null
                && discriminator != null && discriminator.isString() && valueNode != null && !valueNode.isNull();
            if (!threeField && !twoField) {
                throw DatabindException.from(parser, "Malformed canonical union durable payload for " + union.type());
            }
            Class<?> candidate = threeField
                ? union.cases().get(caseNode.stringValue())
                : union.resolveByDiscriminator(discriminator.stringValue());
            if (candidate == null) {
                throw DatabindException.from(parser, threeField
                    ? "Unknown canonical union case '" + caseNode.stringValue() + "' for " + union.type()
                    : "Unknown canonical union discriminator '" + discriminator.stringValue() + "' for " + union.type());
            }
            Object value = deserializeCase(parser, context, candidate, valueNode);
            try {
                if (value == null || value.getClass() != candidate
                    || !(discriminator.stringValue().equals(union.discriminator(value))
                        || discriminator.stringValue().equals(union.legacyDiscriminator(value)))) {
                    throw DatabindException.from(parser, "Canonical union discriminator mismatch for " + union.type());
                }
            } catch (IOException e) {
                throw DatabindException.from(parser, "Failed validating canonical union discriminator", e);
            }
            return value;
        }

        private Object deserializeCase(
            JsonParser parser,
            DeserializationContext context,
            Class<?> candidate,
            JsonNode valueNode
        ) {
            SingleValueRecordHandle wrapper = union.decodeWrapperVariants().get(candidate);
            if (wrapper != null) {
                JavaType payloadType = context.getTypeFactory().constructType(wrapper.genericValueType());
                try {
                    Object payload = context.readTreeAsValue(valueNode, payloadType);
                    return wrapper.construct(payload, parser);
                } catch (RuntimeException primaryFailure) {
                    if (valueNode.isObject() && valueNode.size() == 1 && valueNode.has("value")
                        && !valueNode.get("value").isNull()) {
                        try {
                            Object legacyPayload = context.readTreeAsValue(valueNode.get("value"), payloadType);
                            return wrapper.construct(legacyPayload, parser);
                        } catch (RuntimeException ignored) {
                            // Fall through and throw primaryFailure for clear diagnostics.
                        }
                    }
                    throw primaryFailure;
                }
            }
            JavaType caseType = context.getTypeFactory().constructSpecializedType(union.type(), candidate);
            return context.readTreeAsValue(valueNode, caseType);
        }
    }
}
