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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Optional;
import java.util.concurrent.CompletionException;
import java.util.concurrent.Flow;
import java.util.concurrent.atomic.AtomicReference;

import com.google.rpc.Code;
import io.grpc.Status;
import io.grpc.StatusException;
import io.grpc.StatusRuntimeException;
import jakarta.ws.rs.core.HttpHeaders;
import jakarta.ws.rs.core.Response;
import org.junit.jupiter.api.Test;
import org.pipelineframework.paging.PagedSourceRequest;
import org.pipelineframework.paging.PagedSourceStream;
import org.pipelineframework.paging.RemotePageFrame;
import org.pipelineframework.paging.RemotePagedSourceBridge;
import org.pipelineframework.rest.RestExceptionMapper;
import org.pipelineframework.step.ConfigurableStep;
import org.pipelineframework.step.NonRetryableException;
import org.pipelineframework.transport.http.ProtobufHttpStatusMapper;

class GrpcTransportStatusIntegrationTest {

    @Test
    void extractsGrpcStatusRuntimeAndCheckedExceptions() {
        var runtimeStatus = TransportStatusExtractors.extractDirect(
            Status.DEADLINE_EXCEEDED.withDescription("too late").asRuntimeException());
        assertTrue(runtimeStatus.isPresent());
        assertEquals(TransportStatusExtractors.CODE_DEADLINE_EXCEEDED, runtimeStatus.get().code());
        assertEquals("too late", runtimeStatus.get().description());

        var checkedStatus = TransportStatusExtractors.extractDirect(
            new StatusException(Status.UNIMPLEMENTED.withDescription("missing")));
        assertTrue(checkedStatus.isPresent());
        assertEquals(TransportStatusExtractors.CODE_UNIMPLEMENTED, checkedStatus.get().code());
        assertEquals("missing", checkedStatus.get().description());
    }

    @Test
    void classifiesGrpcFailuresThroughCoreClassifier() {
        TransportBoundaryFailureClassifier classifier = new TransportBoundaryFailureClassifier();
        assertEquals(TransportBoundaryFailureCategory.TIMEOUT,
            classifier.classify(new StatusRuntimeException(Status.DEADLINE_EXCEEDED), false));
        assertEquals(TransportBoundaryFailureCategory.AUTH,
            classifier.classify(new StatusRuntimeException(Status.UNAUTHENTICATED), false));
        assertEquals(TransportBoundaryFailureCategory.AUTH,
            classifier.classify(new StatusRuntimeException(Status.PERMISSION_DENIED), false));
        assertEquals(TransportBoundaryFailureCategory.UNAVAILABLE,
            classifier.classify(new StatusRuntimeException(Status.UNAVAILABLE), false));
        assertEquals(TransportBoundaryFailureCategory.PROTOCOL,
            classifier.classify(new StatusRuntimeException(Status.INVALID_ARGUMENT), false));
        assertEquals(TransportBoundaryFailureCategory.CANCELLED,
            classifier.classify(new StatusRuntimeException(Status.CANCELLED), false));
        assertEquals(TransportBoundaryFailureCategory.REMOTE_SERVER,
            classifier.classify(new StatusRuntimeException(Status.INTERNAL), false));
    }

    @Test
    void configurableShouldRetryRejectsGrpcCancelled() {
        ConfigurableStep step = new ConfigurableStep() { };
        assertFalse(step.shouldRetry(new StatusRuntimeException(Status.CANCELLED.withDescription("stream reset"))));
        assertFalse(step.shouldRetry(new StatusException(Status.CANCELLED.withDescription("checked cancel"))));
    }

    @Test
    void remotePagedSourceTreatsGrpcUnimplementedAsNonRetryable() {
        RemotePagedSourceBridge bridge = new RemotePagedSourceBridge();
        PagedSourceRequest<String> request = new PagedSourceRequest<>("input", "snapshot", Optional.empty(), 2);
        AtomicReference<Throwable> seen = new AtomicReference<>();
        Flow.Publisher<RemotePageFrame<String>> remote = subscriber -> subscriber.onSubscribe(new Flow.Subscription() {
            @Override
            public void request(long n) {
                subscriber.onError(new CompletionException(Status.UNIMPLEMENTED.asRuntimeException()));
            }

            @Override
            public void cancel() {
            }
        });

        PagedSourceStream<String> stream = bridge.open(request, remote, frame -> frame);
        stream.items().subscribe(new Flow.Subscriber<>() {
            @Override
            public void onSubscribe(Flow.Subscription subscription) {
                subscription.request(1);
            }

            @Override
            public void onNext(String item) {
            }

            @Override
            public void onError(Throwable throwable) {
                seen.set(throwable);
            }

            @Override
            public void onComplete() {
            }
        });

        assertInstanceOf(NonRetryableException.class, seen.get());
    }

    @Test
    void restAndProtobufMappersPreserveGrpcStatusCodes() {
        RestExceptionMapper mapper = new RestExceptionMapper();
        HttpHeaders headers = mock(HttpHeaders.class);
        when(headers.getHeaderString("Accept")).thenReturn("application/json");
        when(headers.getHeaderString("Content-Type")).thenReturn("application/json");

        StatusRuntimeException deadline = Status.DEADLINE_EXCEEDED.withDescription("grpc timeout").asRuntimeException();
        Response response = mapper.handleException(deadline, headers);
        assertEquals(504, response.getStatus());
        assertEquals("Deadline exceeded", response.getEntity());

        com.google.rpc.Status protoStatus = ProtobufHttpStatusMapper.fromThrowable(deadline, "exec-1", "step");
        assertEquals(Code.DEADLINE_EXCEEDED_VALUE, protoStatus.getCode());
        assertEquals("grpc timeout", protoStatus.getMessage());
    }

    @Test
    void rpcMetricsRemainsThinDelegate() throws Exception {
        String source = Files.readString(Path.of("src", "main", "java", "org", "pipelineframework",
            "telemetry", "RpcMetrics.java"));
        assertFalse(source.contains(".meter("));
        assertFalse(source.contains(".tracer("));
        assertFalse(source.contains("Span.current()"));
        assertFalse(source.contains("Attributes.builder()"));
    }
}
