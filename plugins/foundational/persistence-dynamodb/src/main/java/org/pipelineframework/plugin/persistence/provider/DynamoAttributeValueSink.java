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

package org.pipelineframework.plugin.persistence.provider;

import java.math.BigDecimal;
import java.nio.file.Path;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.OffsetDateTime;
import java.util.ArrayList;
import java.util.Currency;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import java.util.function.Consumer;

import org.pipelineframework.persistence.document.DocumentArraySink;
import org.pipelineframework.persistence.document.DocumentSink;
import software.amazon.awssdk.core.SdkBytes;
import software.amazon.awssdk.services.dynamodb.model.AttributeValue;

/**
 * Zero-reflection DynamoDB {@link DocumentSink} translating canonical snapshot fields directly
 * into AWS SDK v2 {@link AttributeValue} maps (ADR-0105).
 */
final class DynamoAttributeValueSink implements DocumentSink {

    private static final AttributeValue NULL_ATTR = AttributeValue.fromNul(true);

    private final Map<String, AttributeValue> attributes;
    private final Optional<String> ttlAttributeName;

    DynamoAttributeValueSink() {
        this(Optional.empty());
    }

    DynamoAttributeValueSink(Optional<String> ttlAttributeName) {
        this.attributes = new LinkedHashMap<>();
        this.ttlAttributeName = Objects.requireNonNull(ttlAttributeName, "ttlAttributeName must not be null");
    }

    Map<String, AttributeValue> toAttributeMap() {
        return attributes;
    }

    @Override
    public void putNull(String name) {
        attributes.put(requireName(name), NULL_ATTR);
    }

    @Override
    public void putString(String name, String value) {
        attributes.put(requireName(name), value == null ? NULL_ATTR : AttributeValue.fromS(value));
    }

    @Override
    public void putBoolean(String name, Boolean value) {
        attributes.put(requireName(name), value == null ? NULL_ATTR : AttributeValue.fromBool(value));
    }

    @Override
    public void putInt(String name, Integer value) {
        attributes.put(requireName(name), value == null ? NULL_ATTR : AttributeValue.fromN(Integer.toString(value)));
    }

    @Override
    public void putLong(String name, Long value) {
        attributes.put(requireName(name), value == null ? NULL_ATTR : AttributeValue.fromN(Long.toString(value)));
    }

    @Override
    public void putDouble(String name, Double value) {
        attributes.put(requireName(name), value == null ? NULL_ATTR : encodeDouble(value));
    }

    @Override
    public void putDecimal(String name, BigDecimal value) {
        attributes.put(requireName(name), value == null ? NULL_ATTR : AttributeValue.fromN(value.toPlainString()));
    }

    @Override
    public void putInstant(String name, Instant value) {
        attributes.put(requireName(name), value == null ? NULL_ATTR : AttributeValue.fromS(value.toString()));
    }

    @Override
    public void putLocalDate(String name, LocalDate value) {
        attributes.put(requireName(name), value == null ? NULL_ATTR : AttributeValue.fromS(value.toString()));
    }

    @Override
    public void putLocalDateTime(String name, LocalDateTime value) {
        attributes.put(requireName(name), value == null ? NULL_ATTR : AttributeValue.fromS(value.toString()));
    }

    @Override
    public void putOffsetDateTime(String name, OffsetDateTime value) {
        attributes.put(requireName(name), value == null ? NULL_ATTR : AttributeValue.fromS(value.toString()));
    }

    @Override
    public void putUuid(String name, UUID value) {
        attributes.put(requireName(name), value == null ? NULL_ATTR : AttributeValue.fromS(value.toString()));
    }

    @Override
    public void putBytes(String name, byte[] value) {
        attributes.put(requireName(name),
            value == null ? NULL_ATTR : AttributeValue.fromB(SdkBytes.fromByteArray(value)));
    }

    @Override
    public void putDocument(String name, Consumer<DocumentSink> writer) {
        Objects.requireNonNull(writer, "writer must not be null");
        DynamoAttributeValueSink nested = new DynamoAttributeValueSink();
        writer.accept(nested);
        attributes.put(requireName(name), AttributeValue.fromM(nested.toAttributeMap()));
    }

    @Override
    public void putArray(String name, Consumer<DocumentArraySink> writer) {
        Objects.requireNonNull(writer, "writer must not be null");
        DynamoArraySink nested = new DynamoArraySink();
        writer.accept(nested);
        attributes.put(requireName(name), AttributeValue.fromL(nested.toAttributeList()));
    }

    @Override
    public void putValue(String name, Object value) {
        attributes.put(requireName(name), toAttributeValue(value));
    }

    @Override
    public void putTtlEpochSeconds(String name, Long epochSeconds) {
        String fieldName = requireName(name);
        if (epochSeconds == null) {
            return;
        }
        AttributeValue encoded = AttributeValue.fromN(Long.toString(epochSeconds));
        attributes.put(fieldName, encoded);
        if (ttlAttributeName.isPresent() && !ttlAttributeName.get().equals(fieldName)) {
            attributes.put(ttlAttributeName.get(), encoded);
        }
    }

    static AttributeValue toAttributeValue(Object value) {
        if (value == null) {
            return NULL_ATTR;
        }
        if (value instanceof AttributeValue attr) {
            return attr;
        }
        if (value instanceof String s) {
            return AttributeValue.fromS(s);
        }
        if (value instanceof Boolean b) {
            return AttributeValue.fromBool(b);
        }
        if (value instanceof Byte || value instanceof Short || value instanceof Integer) {
            return AttributeValue.fromN(Integer.toString(((Number) value).intValue()));
        }
        if (value instanceof Long l) {
            return AttributeValue.fromN(Long.toString(l));
        }
        if (value instanceof Float f) {
            if (!Float.isFinite(f)) {
                throw new IllegalArgumentException(
                    "DynamoDB numeric attribute does not support non-finite floating-point value: " + f);
            }
            return AttributeValue.fromN(Float.toString(f));
        }
        if (value instanceof Double d) {
            return encodeDouble(d);
        }
        if (value instanceof BigDecimal bd) {
            return AttributeValue.fromN(bd.toPlainString());
        }
        if (value instanceof Instant
            || value instanceof LocalDate
            || value instanceof LocalDateTime
            || value instanceof OffsetDateTime
            || value instanceof UUID
            || value instanceof Path) {
            return AttributeValue.fromS(value.toString());
        }
        if (value instanceof Currency currency) {
            return AttributeValue.fromS(currency.getCurrencyCode());
        }
        if (value instanceof Enum<?> enumValue) {
            return AttributeValue.fromS(enumValue.name());
        }
        if (value instanceof byte[] bytes) {
            return AttributeValue.fromB(SdkBytes.fromByteArray(bytes));
        }
        throw new IllegalArgumentException(
            "Unsupported DynamoDB codec wire value type '" + value.getClass().getName() + "'");
    }

    private static AttributeValue encodeDouble(double value) {
        if (!Double.isFinite(value)) {
            throw new IllegalArgumentException(
                "DynamoDB numeric attribute does not support non-finite floating-point value: " + value);
        }
        return AttributeValue.fromN(Double.toString(value));
    }

    private static String requireName(String name) {
        Objects.requireNonNull(name, "document field name must not be null");
        if (name.isBlank()) {
            throw new IllegalArgumentException("document field name must not be blank");
        }
        return name;
    }

    static final class DynamoArraySink implements DocumentArraySink {
        private final List<AttributeValue> values = new ArrayList<>();

        List<AttributeValue> toAttributeList() {
            return values;
        }

        @Override
        public void addNull() {
            values.add(NULL_ATTR);
        }

        @Override
        public void addString(String value) {
            values.add(value == null ? NULL_ATTR : AttributeValue.fromS(value));
        }

        @Override
        public void addBoolean(Boolean value) {
            values.add(value == null ? NULL_ATTR : AttributeValue.fromBool(value));
        }

        @Override
        public void addInt(Integer value) {
            values.add(value == null ? NULL_ATTR : AttributeValue.fromN(Integer.toString(value)));
        }

        @Override
        public void addLong(Long value) {
            values.add(value == null ? NULL_ATTR : AttributeValue.fromN(Long.toString(value)));
        }

        @Override
        public void addDouble(Double value) {
            values.add(value == null ? NULL_ATTR : encodeDouble(value));
        }

        @Override
        public void addDecimal(BigDecimal value) {
            values.add(value == null ? NULL_ATTR : AttributeValue.fromN(value.toPlainString()));
        }

        @Override
        public void addInstant(Instant value) {
            values.add(value == null ? NULL_ATTR : AttributeValue.fromS(value.toString()));
        }

        @Override
        public void addLocalDate(LocalDate value) {
            values.add(value == null ? NULL_ATTR : AttributeValue.fromS(value.toString()));
        }

        @Override
        public void addLocalDateTime(LocalDateTime value) {
            values.add(value == null ? NULL_ATTR : AttributeValue.fromS(value.toString()));
        }

        @Override
        public void addOffsetDateTime(OffsetDateTime value) {
            values.add(value == null ? NULL_ATTR : AttributeValue.fromS(value.toString()));
        }

        @Override
        public void addUuid(UUID value) {
            values.add(value == null ? NULL_ATTR : AttributeValue.fromS(value.toString()));
        }

        @Override
        public void addBytes(byte[] value) {
            values.add(value == null ? NULL_ATTR : AttributeValue.fromB(SdkBytes.fromByteArray(value)));
        }

        @Override
        public void addDocument(Consumer<DocumentSink> writer) {
            Objects.requireNonNull(writer, "writer must not be null");
            DynamoAttributeValueSink nested = new DynamoAttributeValueSink();
            writer.accept(nested);
            values.add(AttributeValue.fromM(nested.toAttributeMap()));
        }

        @Override
        public void addArray(Consumer<DocumentArraySink> writer) {
            Objects.requireNonNull(writer, "writer must not be null");
            DynamoArraySink nested = new DynamoArraySink();
            writer.accept(nested);
            values.add(AttributeValue.fromL(nested.toAttributeList()));
        }

        @Override
        public void addValue(Object value) {
            values.add(toAttributeValue(value));
        }
    }
}
