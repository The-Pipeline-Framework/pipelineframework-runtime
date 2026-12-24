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

import java.util.ArrayDeque;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Set;
import java.util.regex.Pattern;

import com.mongodb.ErrorCategory;
import com.mongodb.MongoBulkWriteException;
import com.mongodb.MongoException;
import com.mongodb.MongoInterruptedException;
import com.mongodb.MongoNodeIsRecoveringException;
import com.mongodb.MongoNotPrimaryException;
import com.mongodb.MongoServerUnavailableException;
import com.mongodb.MongoSocketException;
import com.mongodb.MongoTimeoutException;
import com.mongodb.MongoWriteException;
import com.mongodb.bulk.BulkWriteError;
import org.pipelineframework.persistence.PersistenceFailureKind;

/**
 * Authoritative MongoDB driver failure classifier for {@link MongoPersistenceProvider}.
 *
 * <p>Positively distinguishes MongoDB primary-key ({@code _id_}) {@code E11000} duplicate errors
 * from secondary unique index violations (failing closed on secondary or ambiguous unique errors)
 * and classifies transient topology/connectivity failures for pipeline retry.</p>
 */
final class MongoFailureClassifier {

    private static final int DUPLICATE_KEY_CODE = 11000;
    private static final Pattern INDEX_NAME_PATTERN = Pattern.compile("\\bindex:\\s+(\\S+)");

    private MongoFailureClassifier() {
    }

    static PersistenceFailureKind classify(Throwable failure) {
        if (failure == null) {
            return PersistenceFailureKind.UNKNOWN;
        }
        ArrayDeque<Throwable> pending = new ArrayDeque<>();
        Set<Throwable> seen = Collections.newSetFromMap(new IdentityHashMap<>());
        pending.add(failure);

        boolean matchedPrimaryDuplicate = false;
        boolean matchedSecondaryDuplicate = false;
        boolean matchedTransient = false;

        while (!pending.isEmpty()) {
            Throwable current = pending.removeFirst();
            if (!seen.add(current)) {
                continue;
            }
            if (current instanceof MongoWriteException writeEx) {
                var error = writeEx.getError();
                if (error != null && (error.getCategory() == ErrorCategory.DUPLICATE_KEY || error.getCode() == DUPLICATE_KEY_CODE)) {
                    if (identifiesPrimaryIdIndex(error.getMessage())) {
                        matchedPrimaryDuplicate = true;
                    } else {
                        matchedSecondaryDuplicate = true;
                    }
                }
            } else if (current instanceof MongoBulkWriteException bulkEx) {
                List<BulkWriteError> errors = bulkEx.getWriteErrors();
                if (errors != null && !errors.isEmpty()) {
                    boolean hasNonDup = false;
                    boolean sawPrimaryDup = false;
                    for (BulkWriteError error : errors) {
                        if (error.getCategory() != ErrorCategory.DUPLICATE_KEY && error.getCode() != DUPLICATE_KEY_CODE) {
                            hasNonDup = true;
                            continue;
                        }
                        if (identifiesPrimaryIdIndex(error.getMessage())) {
                            sawPrimaryDup = true;
                        } else {
                            matchedSecondaryDuplicate = true;
                        }
                    }
                    if (!hasNonDup && !matchedSecondaryDuplicate && sawPrimaryDup) {
                        matchedPrimaryDuplicate = true;
                    }
                }
            }

            if (isTransientMongoException(current)) {
                matchedTransient = true;
            }

            Throwable cause = current.getCause();
            if (cause != null) {
                pending.add(cause);
            }
            for (Throwable suppressed : current.getSuppressed()) {
                if (suppressed != null) {
                    pending.add(suppressed);
                }
            }
        }

        if (matchedSecondaryDuplicate) {
            return PersistenceFailureKind.SECONDARY_UNIQUE_VIOLATION;
        }
        if (matchedPrimaryDuplicate) {
            return PersistenceFailureKind.PRIMARY_KEY_DUPLICATE;
        }
        if (matchedTransient) {
            return PersistenceFailureKind.TRANSIENT;
        }
        return PersistenceFailureKind.NON_RETRYABLE;
    }

    static boolean identifiesPrimaryIdIndex(String errorMessage) {
        if (errorMessage == null || errorMessage.isBlank()) {
            return false;
        }
        // Restrict scanning to the portion before "dup key:" so user payload text cannot spoof "_id_".
        int dupKeyOffset = errorMessage.toLowerCase(java.util.Locale.ROOT).indexOf("dup key:");
        String header = dupKeyOffset >= 0 ? errorMessage.substring(0, dupKeyOffset) : errorMessage;
        var matcher = INDEX_NAME_PATTERN.matcher(header);
        if (!matcher.find()) {
            return false;
        }
        return "_id_".equals(matcher.group(1));
    }

    private static boolean isTransientMongoException(Throwable throwable) {
        if (throwable instanceof MongoTimeoutException
            || throwable instanceof MongoSocketException
            || throwable instanceof MongoNotPrimaryException
            || throwable instanceof MongoNodeIsRecoveringException
            || throwable instanceof MongoServerUnavailableException
            || throwable instanceof MongoInterruptedException
            || throwable instanceof io.smallrye.mutiny.TimeoutException
            || throwable instanceof java.util.concurrent.TimeoutException) {
            return true;
        }
        if (throwable instanceof MongoException mongoException) {
            return mongoException.hasErrorLabel(MongoException.TRANSIENT_TRANSACTION_ERROR_LABEL)
                || mongoException.hasErrorLabel("RetryableWriteError")
                || mongoException.hasErrorLabel("ResetPool");
        }
        return false;
    }
}
