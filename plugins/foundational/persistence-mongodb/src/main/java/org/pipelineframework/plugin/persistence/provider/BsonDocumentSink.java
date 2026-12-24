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
import java.util.Date;
import java.util.List;
import java.util.Objects;
import java.util.UUID;
import java.util.function.Consumer;

import org.bson.Document;
import org.bson.types.Binary;
import org.bson.types.Decimal128;
import org.pipelineframework.persistence.document.DocumentArraySink;
import org.pipelineframework.persistence.document.DocumentSink;

/**
 * Zero-reflection BSON {@link DocumentSink} translating canonical snapshot fields into a
 * {@link org.bson.Document} with deterministic BSON wire types (ADR-0104).
 */
final class BsonDocumentSink implements DocumentSink {

    private final Document document;

    BsonDocumentSink() {
        this(new Document());
    }

    BsonDocumentSink(Document target) {
        this.document = Objects.requireNonNull(target, "target document must not be null");
    }

    Document toDocument() {
        return document;
    }

    @Override
    public void putNull(String name) {
        document.put(requireName(name), null);
    }

    @Override
    public void putString(String name, String value) {
        document.put(requireName(name), value);
    }

    @Override
    public void putBoolean(String name, Boolean value) {
        document.put(requireName(name), value);
    }

    @Override
    public void putInt(String name, Integer value) {
        document.put(requireName(name), value);
    }

    @Override
    public void putLong(String name, Long value) {
        document.put(requireName(name), value);
    }

    @Override
    public void putDouble(String name, Double value) {
        document.put(requireName(name), value);
    }

    @Override
    public void putDecimal(String name, BigDecimal value) {
        document.put(requireName(name), value == null ? null : toDecimal128(value));
    }

    @Override
    public void putInstant(String name, Instant value) {
        document.put(requireName(name), value == null ? null : Date.from(value));
    }

    @Override
    public void putLocalDate(String name, LocalDate value) {
        document.put(requireName(name), value == null ? null : value.toString());
    }

    @Override
    public void putLocalDateTime(String name, LocalDateTime value) {
        document.put(requireName(name), value == null ? null : value.toString());
    }

    @Override
    public void putOffsetDateTime(String name, OffsetDateTime value) {
        document.put(requireName(name), value == null ? null : value.toString());
    }

    @Override
    public void putUuid(String name, UUID value) {
        document.put(requireName(name), value == null ? null : value.toString());
    }

    @Override
    public void putBytes(String name, byte[] value) {
        document.put(requireName(name), value == null ? null : new Binary(value));
    }

    @Override
    public void putDocument(String name, Consumer<DocumentSink> writer) {
        Objects.requireNonNull(writer, "writer must not be null");
        BsonDocumentSink nested = new BsonDocumentSink();
        writer.accept(nested);
        document.put(requireName(name), nested.toDocument());
    }

    @Override
    public void putArray(String name, Consumer<DocumentArraySink> writer) {
        Objects.requireNonNull(writer, "writer must not be null");
        BsonArraySink nested = new BsonArraySink();
        writer.accept(nested);
        document.put(requireName(name), nested.toList());
    }

    @Override
    public void putValue(String name, Object value) {
        document.put(requireName(name), normalizeValue(value));
    }

    static Object normalizeValue(Object value) {
        if (value == null) {
            return null;
        }
        if (value instanceof String
            || value instanceof Boolean
            || value instanceof Integer
            || value instanceof Long
            || value instanceof Double
            || value instanceof Decimal128
            || value instanceof Date
            || value instanceof Binary
            || value instanceof Document) {
            return value;
        }
        if (value instanceof Byte || value instanceof Short) {
            return ((Number) value).intValue();
        }
        if (value instanceof Float f) {
            return f.doubleValue();
        }
        if (value instanceof BigDecimal bd) {
            return toDecimal128(bd);
        }
        if (value instanceof Instant instant) {
            return Date.from(instant);
        }
        if (value instanceof LocalDate
            || value instanceof LocalDateTime
            || value instanceof OffsetDateTime
            || value instanceof UUID
            || value instanceof Path) {
            return value.toString();
        }
        if (value instanceof Currency currency) {
            return currency.getCurrencyCode();
        }
        if (value instanceof Enum<?> enumValue) {
            return enumValue.name();
        }
        if (value instanceof byte[] bytes) {
            return new Binary(bytes);
        }
        throw new IllegalArgumentException(
            "Unsupported BSON codec wire value type '" + value.getClass().getName() + "'");
    }

    private static Decimal128 toDecimal128(BigDecimal value) {
        try {
            return new Decimal128(value);
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException(
                "BigDecimal value '" + value + "' cannot be represented exactly as BSON Decimal128", e);
        }
    }

    private static String requireName(String name) {
        Objects.requireNonNull(name, "document field name must not be null");
        if (name.isBlank()) {
            throw new IllegalArgumentException("document field name must not be blank");
        }
        return name;
    }

    static final class BsonArraySink implements DocumentArraySink {
        private final List<Object> values = new ArrayList<>();

        List<Object> toList() {
            return values;
        }

        @Override
        public void addNull() {
            values.add(null);
        }

        @Override
        public void addString(String value) {
            values.add(value);
        }

        @Override
        public void addBoolean(Boolean value) {
            values.add(value);
        }

        @Override
        public void addInt(Integer value) {
            values.add(value);
        }

        @Override
        public void addLong(Long value) {
            values.add(value);
        }

        @Override
        public void addDouble(Double value) {
            values.add(value);
        }

        @Override
        public void addDecimal(BigDecimal value) {
            values.add(value == null ? null : toDecimal128(value));
        }

        @Override
        public void addInstant(Instant value) {
            values.add(value == null ? null : Date.from(value));
        }

        @Override
        public void addLocalDate(LocalDate value) {
            values.add(value == null ? null : value.toString());
        }

        @Override
        public void addLocalDateTime(LocalDateTime value) {
            values.add(value == null ? null : value.toString());
        }

        @Override
        public void addOffsetDateTime(OffsetDateTime value) {
            values.add(value == null ? null : value.toString());
        }

        @Override
        public void addUuid(UUID value) {
            values.add(value == null ? null : value.toString());
        }

        @Override
        public void addBytes(byte[] value) {
            values.add(value == null ? null : new Binary(value));
        }

        @Override
        public void addDocument(Consumer<DocumentSink> writer) {
            Objects.requireNonNull(writer, "writer must not be null");
            BsonDocumentSink nested = new BsonDocumentSink();
            writer.accept(nested);
            values.add(nested.toDocument());
        }

        @Override
        public void addArray(Consumer<DocumentArraySink> writer) {
            Objects.requireNonNull(writer, "writer must not be null");
            BsonArraySink nested = new BsonArraySink();
            writer.accept(nested);
            values.add(nested.toList());
        }

        @Override
        public void addValue(Object value) {
            values.add(normalizeValue(value));
        }
    }
}
