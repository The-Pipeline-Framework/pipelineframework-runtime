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

import java.util.Set;
import java.util.concurrent.TimeoutException;

import org.pipelineframework.persistence.PersistenceFailureKind;
import software.amazon.awssdk.awscore.exception.AwsErrorDetails;
import software.amazon.awssdk.awscore.exception.AwsServiceException;
import software.amazon.awssdk.core.exception.SdkClientException;
import software.amazon.awssdk.services.dynamodb.model.CancellationReason;
import software.amazon.awssdk.services.dynamodb.model.ConditionalCheckFailedException;
import software.amazon.awssdk.services.dynamodb.model.InternalServerErrorException;
import software.amazon.awssdk.services.dynamodb.model.ItemCollectionSizeLimitExceededException;
import software.amazon.awssdk.services.dynamodb.model.LimitExceededException;
import software.amazon.awssdk.services.dynamodb.model.ProvisionedThroughputExceededException;
import software.amazon.awssdk.services.dynamodb.model.RequestLimitExceededException;
import software.amazon.awssdk.services.dynamodb.model.ResourceNotFoundException;
import software.amazon.awssdk.services.dynamodb.model.TransactionCanceledException;
import software.amazon.awssdk.services.dynamodb.model.TransactionConflictException;

/**
 * Classifies AWS DynamoDB SDK failures into TPF {@link PersistenceFailureKind} categories
 * (ADR-0105).
 */
final class DynamoDbFailureClassifier {

    private static final int MAX_CAUSE_DEPTH = 16;

    private static final Set<String> TRANSIENT_ERROR_CODES = Set.of(
        "ThrottlingException",
        "ProvisionedThroughputExceededException",
        "RequestLimitExceeded",
        "RequestLimitExceededException",
        "LimitExceededException",
        "TransactionConflictException",
        "InternalServerError",
        "ServiceUnavailable"
    );

    private static final Set<String> NON_RETRYABLE_ERROR_CODES = Set.of(
        "ValidationException",
        "AccessDeniedException",
        "UnrecognizedClientException",
        "ResourceNotFoundException",
        "ItemCollectionSizeLimitExceededException",
        "SerializationException"
    );

    private DynamoDbFailureClassifier() {
    }

    static boolean isConditionalCheckFailed(Throwable failure) {
        return classify(failure) == PersistenceFailureKind.PRIMARY_KEY_DUPLICATE;
    }

    static PersistenceFailureKind classify(Throwable failure) {
        Throwable current = failure;
        int depth = 0;
        while (current != null && depth++ < MAX_CAUSE_DEPTH) {
            if (current instanceof ConditionalCheckFailedException) {
                return PersistenceFailureKind.PRIMARY_KEY_DUPLICATE;
            }
            if (current instanceof TransactionCanceledException txCanceled) {
                PersistenceFailureKind txKind = classifyTransactionCancellation(txCanceled);
                if (txKind != PersistenceFailureKind.UNKNOWN) {
                    return txKind;
                }
            }
            if (current instanceof ProvisionedThroughputExceededException
                || current instanceof RequestLimitExceededException
                || current instanceof LimitExceededException
                || current instanceof TransactionConflictException
                || current instanceof InternalServerErrorException
                || current instanceof SdkClientException
                || current instanceof TimeoutException
                || current instanceof io.smallrye.mutiny.TimeoutException) {
                return PersistenceFailureKind.TRANSIENT;
            }
            if (current instanceof ResourceNotFoundException
                || current instanceof ItemCollectionSizeLimitExceededException
                || current instanceof IllegalArgumentException
                || current instanceof IllegalStateException) {
                return PersistenceFailureKind.NON_RETRYABLE;
            }
            if (current instanceof AwsServiceException aws) {
                if (aws.isThrottlingException() || aws.statusCode() == 429 || aws.statusCode() >= 500) {
                    return PersistenceFailureKind.TRANSIENT;
                }
                AwsErrorDetails details = aws.awsErrorDetails();
                String code = details != null ? details.errorCode() : "";
                if (code != null) {
                    if ("ConditionalCheckFailedException".equals(code)) {
                        return PersistenceFailureKind.PRIMARY_KEY_DUPLICATE;
                    }
                    if (TRANSIENT_ERROR_CODES.contains(code)) {
                        return PersistenceFailureKind.TRANSIENT;
                    }
                    if (NON_RETRYABLE_ERROR_CODES.contains(code)) {
                        return PersistenceFailureKind.NON_RETRYABLE;
                    }
                }
            }
            current = current.getCause();
        }
        return PersistenceFailureKind.UNKNOWN;
    }

    private static PersistenceFailureKind classifyTransactionCancellation(TransactionCanceledException failure) {
        if (failure.cancellationReasons() == null || failure.cancellationReasons().isEmpty()) {
            return PersistenceFailureKind.UNKNOWN;
        }
        boolean sawTransient = false;
        for (CancellationReason reason : failure.cancellationReasons()) {
            if (reason == null || reason.code() == null) {
                continue;
            }
            if ("ConditionalCheckFailed".equals(reason.code())) {
                return PersistenceFailureKind.PRIMARY_KEY_DUPLICATE;
            }
            if ("TransactionConflict".equals(reason.code())
                || "ProvisionedThroughputExceeded".equals(reason.code())) {
                sawTransient = true;
            }
        }
        return sawTransient ? PersistenceFailureKind.TRANSIENT : PersistenceFailureKind.UNKNOWN;
    }
}
