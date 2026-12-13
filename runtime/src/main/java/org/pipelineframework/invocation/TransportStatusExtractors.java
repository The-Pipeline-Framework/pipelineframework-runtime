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

package org.pipelineframework.invocation;

import java.util.ArrayDeque;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Optional;
import java.util.ServiceLoader;
import java.util.Set;
import java.util.concurrent.CancellationException;

import org.pipelineframework.context.DispatchDeadlineExceededException;

/**
 * Resolves canonical RPC status codes from throwables via registered {@link TransportStatusExtractor}
 * service providers and transport-neutral runtime exceptions.
 */
public final class TransportStatusExtractors {
    public static final int CODE_OK = 0;
    public static final int CODE_CANCELLED = 1;
    public static final int CODE_UNKNOWN = 2;
    public static final int CODE_INVALID_ARGUMENT = 3;
    public static final int CODE_DEADLINE_EXCEEDED = 4;
    public static final int CODE_NOT_FOUND = 5;
    public static final int CODE_PERMISSION_DENIED = 7;
    public static final int CODE_FAILED_PRECONDITION = 9;
    public static final int CODE_OUT_OF_RANGE = 11;
    public static final int CODE_UNIMPLEMENTED = 12;
    public static final int CODE_INTERNAL = 13;
    public static final int CODE_UNAVAILABLE = 14;
    public static final int CODE_DATA_LOSS = 15;
    public static final int CODE_UNAUTHENTICATED = 16;

    private static final List<TransportStatusExtractor> EXTRACTORS = loadExtractors();

    private TransportStatusExtractors() {
    }

    private static List<TransportStatusExtractor> loadExtractors() {
        List<TransportStatusExtractor> fromTccl = ServiceLoader.load(TransportStatusExtractor.class)
            .stream()
            .map(ServiceLoader.Provider::get)
            .toList();
        if (!fromTccl.isEmpty()) {
            return fromTccl;
        }
        return ServiceLoader.load(TransportStatusExtractor.class, TransportStatusExtractor.class.getClassLoader())
            .stream()
            .map(ServiceLoader.Provider::get)
            .toList();
    }

    /**
     * Attempts to extract a transport status directly from a single throwable without walking causes.
     *
     * @param throwable candidate throwable
     * @return extracted transport status when recognised
     */
    public static Optional<TransportStatusExtractor.TransportStatus> extractDirect(Throwable throwable) {
        if (throwable == null) {
            return Optional.empty();
        }
        for (TransportStatusExtractor extractor : EXTRACTORS) {
            Optional<TransportStatusExtractor.TransportStatus> status = extractor.extractDirect(throwable);
            if (status.isPresent()) {
                return status;
            }
        }
        return Optional.empty();
    }

    /**
     * Walks the cause chain to resolve a canonical RPC status code.
     *
     * @param throwable failure to inspect
     * @return canonical RPC status code, or {@link #CODE_UNKNOWN} when none is present
     */
    public static int statusCodeForThrowable(Throwable throwable) {
        if (throwable == null) {
            return CODE_UNKNOWN;
        }
        Set<Throwable> visited = Collections.newSetFromMap(new IdentityHashMap<>());
        ArrayDeque<Throwable> queue = new ArrayDeque<>();
        queue.add(throwable);
        while (!queue.isEmpty()) {
            Throwable current = queue.removeFirst();
            if (current == null || !visited.add(current)) {
                continue;
            }
            Optional<TransportStatusExtractor.TransportStatus> extracted = extractDirect(current);
            if (extracted.isPresent()) {
                return extracted.get().code();
            }
            if (current instanceof DispatchDeadlineExceededException) {
                return CODE_DEADLINE_EXCEEDED;
            }
            if (current instanceof CancellationException) {
                return CODE_CANCELLED;
            }
            if (current.getCause() != null) {
                queue.add(current.getCause());
            }
        }
        return CODE_UNKNOWN;
    }
}
