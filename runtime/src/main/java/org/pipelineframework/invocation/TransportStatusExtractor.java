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

import java.util.Optional;

/**
 * Service provider interface for extracting canonical RPC status codes from optional transport-specific
 * exceptions (such as gRPC {@code StatusRuntimeException} or {@code StatusException}) without coupling
 * core runtime classes to optional transport dependencies.
 */
public interface TransportStatusExtractor {

    /**
     * Canonical RPC status extracted from a transport exception.
     *
     * @param code numeric RPC status code matching {@code com.google.rpc.Code}
     * @param description optional human-readable error description
     */
    record TransportStatus(int code, String description) {
    }

    /**
     * Attempts to extract a canonical RPC status directly from the supplied throwable without walking causes.
     *
     * @param throwable candidate throwable
     * @return extracted status when recognised by this transport extractor
     */
    Optional<TransportStatus> extractDirect(Throwable throwable);
}
