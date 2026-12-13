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

package org.pipelineframework.grpc;

import java.util.Optional;

import io.grpc.Status;
import io.grpc.StatusException;
import io.grpc.StatusRuntimeException;
import org.pipelineframework.invocation.TransportStatusExtractor;

/**
 * Extracts canonical RPC status codes from gRPC {@link StatusRuntimeException} and {@link StatusException}.
 */
public final class GrpcTransportStatusExtractor implements TransportStatusExtractor {

    @Override
    public Optional<TransportStatus> extractDirect(Throwable throwable) {
        if (throwable instanceof StatusRuntimeException sre && sre.getStatus() != null) {
            Status status = sre.getStatus();
            return Optional.of(new TransportStatus(status.getCode().value(), status.getDescription()));
        }
        if (throwable instanceof StatusException se && se.getStatus() != null) {
            Status status = se.getStatus();
            return Optional.of(new TransportStatus(status.getCode().value(), status.getDescription()));
        }
        return Optional.empty();
    }
}
