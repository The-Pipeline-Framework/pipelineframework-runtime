package org.pipelineframework.orchestrator;

import com.fasterxml.jackson.annotation.JsonTypeInfo;
import tools.jackson.core.JsonGenerator;
import tools.jackson.core.JsonParser;
import tools.jackson.core.JsonToken;
import tools.jackson.core.StreamReadFeature;
import tools.jackson.core.type.WritableTypeId;
import tools.jackson.databind.BeanProperty;
import tools.jackson.databind.DatabindException;
import tools.jackson.databind.DeserializationContext;
import tools.jackson.databind.JavaType;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.SerializationContext;
import tools.jackson.databind.cfg.MapperConfig;
import tools.jackson.databind.introspect.Annotated;
import tools.jackson.databind.introspect.AnnotatedClass;
import tools.jackson.databind.introspect.NopAnnotationIntrospector;
import tools.jackson.databind.jsontype.NamedType;
import tools.jackson.databind.jsontype.TypeDeserializer;
import tools.jackson.databind.jsontype.TypeIdResolver;
import tools.jackson.databind.jsontype.TypeSerializer;
import tools.jackson.databind.jsontype.impl.StdTypeResolverBuilder;
import tools.jackson.databind.module.SimpleModule;
import java.io.IOException;
import java.lang.invoke.MethodHandle;
import java.lang.invoke.MethodHandles;
import java.lang.reflect.Method;
import java.util.Collection;
import java.util.Map;
import java.util.Optional;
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
                }
            })
            .build();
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

    private record Union(JavaType type, Map<String, Class<?>> cases, Optional<MethodHandle> discriminator,
                         Map<Class<?>, String> compiledDiscriminators) {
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
                discriminator = Optional.of(MethodHandles.privateLookupIn(type.getRawClass(), MethodHandles.lookup())
                    .unreflect(method));
            } catch (NoSuchMethodException e) {
                discriminator = Optional.empty();
            } catch (IllegalAccessException e) {
                throw new IllegalArgumentException("Cannot access canonical union discriminator: " + type, e);
            }
            return new Union(type, Map.copyOf(cases), discriminator, compiledDiscriminators(type, cases, definitions));
        }

        private static Map<Class<?>, String> compiledDiscriminators(
            JavaType type, Map<String, Class<?>> cases, Map<String, Map<String, Object>> definitions
        ) {
            Map<Class<?>, String> labels = new java.util.HashMap<>();
            for (var definition : definitions.values()) {
                if (!type.getRawClass().getName().equals(definition.get("runtimeClass"))
                    || !(definition.get("definition") instanceof Map<?, ?> schema)
                    || !"union".equals(schema.get("kind"))
                    || !(schema.get("variants") instanceof java.util.List<?> variants)) continue;
                for (Object raw : variants) {
                    if (!(raw instanceof Map<?, ?> variant)
                        || !(variant.get("discriminator") instanceof String label)
                        || !(variant.get("payload") instanceof Map<?, ?> payload)
                        || !(payload.get("id") instanceof String payloadId)) {
                        throw new IllegalArgumentException("Incomplete compiled union variant for " + type);
                    }
                    var target = definitions.get(payloadId);
                    if (target == null) throw new IllegalArgumentException("Missing compiled union payload " + payloadId);
                    for (Class<?> candidate : cases.values()) {
                        if (!candidate.getName().equals(target.get("runtimeClass"))) continue;
                        String previous = labels.putIfAbsent(candidate, label);
                        if (previous != null && !previous.equals(label)) {
                            throw new IllegalArgumentException("Ambiguous compiled discriminator for " + candidate.getName());
                        }
                    }
                }
            }
            return Map.copyOf(labels);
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
            JsonNode caseNode = envelope.get("case");
            JsonNode discriminator = envelope.get("discriminator");
            JsonNode valueNode = envelope.get("value");
            if (!envelope.isObject() || envelope.size() != 3 || caseNode == null || !caseNode.isString()
                || discriminator == null || !discriminator.isString() || valueNode == null || valueNode.isNull()) {
                throw DatabindException.from(parser, "Malformed canonical union durable payload for " + union.type());
            }
            Class<?> candidate = union.cases().get(caseNode.stringValue());
            if (candidate == null) {
                throw DatabindException.from(parser, "Unknown canonical union case '" + caseNode.stringValue()
                    + "' for " + union.type());
            }
            JavaType caseType = context.getTypeFactory().constructSpecializedType(union.type(), candidate);
            Object value = context.readTreeAsValue(valueNode, caseType);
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
    }
}
