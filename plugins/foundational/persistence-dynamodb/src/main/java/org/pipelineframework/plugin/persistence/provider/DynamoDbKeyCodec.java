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

import java.util.Map;
import java.util.Objects;

import org.pipelineframework.persistence.document.DocumentCollectionSpec;
import org.pipelineframework.persistence.document.SnapshotDocumentAdapter;
import software.amazon.awssdk.services.dynamodb.model.AttributeValue;

/**
 * Self-describing partition-key and sort-key encoder for DynamoDB snapshot items (ADR-0105).
 *
 * <p>Key format is always {@code <entityType>#<escapedId>} regardless of whether entities share
 * one table or are promoted to dedicated per-entity tables:</p>
 * <ul>
 *   <li>Single ID: {@code pk = <entityType>#<id>}, {@code sk = <entityType>#<id>}</li>
 *   <li>Composite ID ({@code id1, id2, ...}): {@code pk = <entityType>#<id1>},
 *       {@code sk = <id2>[#<id3>...]}</li>
 * </ul>
 */
final class DynamoDbKeyCodec {

    record PartitionAndSortKey(String pk, String sk) {
        PartitionAndSortKey {
            Objects.requireNonNull(pk, "pk must not be null");
            Objects.requireNonNull(sk, "sk must not be null");
        }
    }

    private DynamoDbKeyCodec() {
    }

    static PartitionAndSortKey encodeKey(
        DocumentCollectionSpec spec,
        Map<String, AttributeValue> idAttributes
    ) {
        Objects.requireNonNull(spec, "spec must not be null");
        Objects.requireNonNull(idAttributes, "idAttributes must not be null");

        AttributeValue rawId = idAttributes.get(SnapshotDocumentAdapter.ID_FIELD_NAME);
        if (rawId == null || Boolean.TRUE.equals(rawId.nul())) {
            throw new IllegalStateException(
                "SnapshotDocumentAdapter for collection '" + spec.collectionName()
                    + "' did not emit a non-null '_id' value.");
        }

        String entityPrefix = escapeSegment(spec.collectionName());
        if (!spec.compositeId()) {
            String rawSingle = canonicalScalarString(rawId, spec.idFields().getFirst());
            if (rawSingle.isEmpty()) {
                throw new IllegalArgumentException(
                    "DynamoDB primary key component '" + spec.idFields().getFirst()
                        + "' for collection '" + spec.collectionName() + "' must not be empty.");
            }
            String idSegment = escapeSegment(rawSingle);
            String fullKey = entityPrefix + "#" + idSegment;
            return new PartitionAndSortKey(fullKey, fullKey);
        }

        if (!rawId.hasM()) {
            throw new IllegalStateException(
                "Composite SnapshotDocumentAdapter for collection '" + spec.collectionName()
                    + "' must emit a map '_id' containing all declared idFields.");
        }
        Map<String, AttributeValue> composite = rawId.m();
        String firstField = spec.idFields().getFirst();
        AttributeValue firstVal = composite.get(firstField);
        String rawFirst = canonicalScalarString(firstVal, firstField);
        if (rawFirst.isEmpty()) {
            throw new IllegalArgumentException(
                "DynamoDB primary key component '" + firstField
                    + "' for collection '" + spec.collectionName() + "' must not be empty.");
        }
        String pk = entityPrefix + "#" + escapeSegment(rawFirst);

        StringBuilder skBuilder = new StringBuilder();
        for (int i = 1; i < spec.idFields().size(); i++) {
            String fieldName = spec.idFields().get(i);
            AttributeValue partVal = composite.get(fieldName);
            String rawPart = canonicalScalarString(partVal, fieldName);
            if (rawPart.isEmpty()) {
                throw new IllegalArgumentException(
                    "DynamoDB sort key component '" + fieldName
                        + "' for collection '" + spec.collectionName() + "' must not be empty.");
            }
            if (i > 1) {
                skBuilder.append('#');
            }
            skBuilder.append(escapeSegment(rawPart));
        }
        String sk = skBuilder.toString();
        if (sk.isEmpty()) {
            throw new IllegalArgumentException(
                "DynamoDB sort key for collection '" + spec.collectionName() + "' must not be empty.");
        }
        return new PartitionAndSortKey(pk, sk);
    }

    static String escapeSegment(String raw) {
        Objects.requireNonNull(raw, "key segment must not be null");
        return raw.replace("%", "%25").replace("#", "%23");
    }

    static String canonicalScalarString(AttributeValue value, String fieldName) {
        if (value == null || Boolean.TRUE.equals(value.nul())) {
            throw new IllegalStateException(
                "DynamoDB primary-key component '" + fieldName + "' must not be null.");
        }
        if (value.s() != null) {
            return value.s();
        }
        if (value.n() != null) {
            return value.n();
        }
        if (value.bool() != null) {
            return Boolean.toString(value.bool());
        }
        throw new IllegalArgumentException(
            "Unsupported DynamoDB primary-key AttributeValue for component '" + fieldName
                + "': expected string, number, or boolean scalar.");
    }
}
