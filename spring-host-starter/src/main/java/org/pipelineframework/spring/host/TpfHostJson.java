/*
 * Copyright (c) 2023-2026 Mariano Barcia
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.pipelineframework.spring.host;

import java.io.IOException;
import java.nio.charset.StandardCharsets;

import tools.jackson.core.JacksonException;
import tools.jackson.core.StreamReadFeature;
import tools.jackson.core.StreamWriteFeature;
import tools.jackson.databind.DeserializationFeature;
import tools.jackson.databind.JavaType;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.MapperFeature;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.ObjectReader;
import tools.jackson.databind.cfg.DateTimeFeature;
import tools.jackson.databind.cfg.EnumFeature;
import tools.jackson.databind.cfg.JsonNodeFeature;
import tools.jackson.databind.json.JsonMapper;

/**
 * Exact-decimal JSON codec for the Spring Boot ADR-0092 Foreign Function &amp; Connector Host.
 *
 * <p>Preserves full arbitrary-precision {@link java.math.BigDecimal} values (including trailing
 * zeroes and plain-string representation) and 64-bit {@code long} precision beyond IEEE-754's
 * {@code 2^53} safe-integer ceiling.</p>
 */
public final class TpfHostJson {

    private static final ObjectMapper MAPPER = createExactMapper();
    private static final ObjectMapper BINDING_MAPPER = createBindingMapper();
    private static final ObjectReader STRICT_READER = MAPPER.reader()
        .with(DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
        .with(StreamReadFeature.STRICT_DUPLICATE_DETECTION);

    private TpfHostJson() {
    }

    public static ObjectMapper mapper() {
        return MAPPER;
    }

    public static ObjectReader strictReader() {
        return STRICT_READER;
    }

    public static ObjectMapper createExactMapper() {
        return baseBuilder()
            .enable(StreamWriteFeature.WRITE_BIGDECIMAL_AS_PLAIN)
            .build();
    }

    private static ObjectMapper createBindingMapper() {
        return baseBuilder().build();
    }

    private static JsonMapper.Builder baseBuilder() {
        return JsonMapper.builder()
            .enable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES)
            .disable(DeserializationFeature.FAIL_ON_NULL_FOR_PRIMITIVES)
            .disable(MapperFeature.SORT_PROPERTIES_ALPHABETICALLY)
            .disable(EnumFeature.READ_ENUMS_USING_TO_STRING)
            .disable(EnumFeature.WRITE_ENUMS_USING_TO_STRING)
            .disable(DateTimeFeature.WRITE_DATES_AS_TIMESTAMPS)
            .enable(DateTimeFeature.WRITE_DURATIONS_AS_TIMESTAMPS)
            .enable(DeserializationFeature.USE_BIG_DECIMAL_FOR_FLOATS)
            .disable(JsonNodeFeature.STRIP_TRAILING_BIGDECIMAL_ZEROES);
    }

    public static JsonNode readStrictObject(byte[] bytes) throws IOException {
        try {
            JsonNode root = STRICT_READER.readTree(bytes);
            if (root == null || !root.isObject()) {
                throw new IOException("Expected JSON object payload");
            }
            return root;
        } catch (JacksonException e) {
            throw new IOException("Invalid JSON payload", e);
        }
    }

    public static JsonNode readStrictObject(String line) throws IOException {
        return readStrictObject(line.getBytes(StandardCharsets.UTF_8));
    }

    public static Object decodeValue(JsonNode node, JavaType targetType) throws IOException {
        if (JsonNode.class.isAssignableFrom(targetType.getRawClass())) {
            return node;
        }
        try {
            // Preserve exact BigDecimal scale (including negative scales like 1E+3) and int64 values.
            byte[] exactBytes = BINDING_MAPPER.writeValueAsBytes(node);
            return BINDING_MAPPER.readValue(exactBytes, targetType);
        } catch (JacksonException e) {
            throw new IOException("Failed decoding JSON value to " + targetType, e);
        }
    }

    public static JsonNode encodeValue(Object value) {
        if (value == null) {
            return MAPPER.nullNode();
        }
        if (value instanceof JsonNode node) {
            return node;
        }
        try {
            byte[] exactBytes = MAPPER.writeValueAsBytes(value);
            return MAPPER.readTree(exactBytes);
        } catch (JacksonException e) {
            throw new IllegalStateException("Failed encoding Java value to canonical JSON", e);
        }
    }

    public static byte[] writeBytes(Object value) {
        try {
            return MAPPER.writeValueAsBytes(value);
        } catch (JacksonException e) {
            throw new IllegalStateException("Failed serializing JSON response", e);
        }
    }

    public static byte[] writeNdjsonLine(Object value) {
        try {
            return (MAPPER.writeValueAsString(value) + "\n").getBytes(StandardCharsets.UTF_8);
        } catch (JacksonException e) {
            throw new IllegalStateException("Failed serializing NDJSON frame", e);
        }
    }
}
