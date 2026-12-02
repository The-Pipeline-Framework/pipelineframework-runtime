package org.pipelineframework.orchestrator.dto;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonProperty;
import org.pipelineframework.orchestrator.ExecutionInputShape;
import org.pipelineframework.orchestrator.SerializedTransitionPayload;

/**
 * Generic hosted-control-plane async execution submission.
 *
 * @param pipelineId logical pipeline id to execute
 * @param inputShape submitted input shape
 * @param inputPayload serialized pipeline input payload
 * @param idempotencyKey optional submission idempotency key
 * @param outputStreaming whether caller expects materialized multi-output retrieval
 */
public record HostedExecutionSubmitRequest(
    String pipelineId,
    ExecutionInputShape inputShape,
    SerializedTransitionPayload inputPayload,
    String idempotencyKey,
    boolean outputStreaming
) {
    public HostedExecutionSubmitRequest {
        if (pipelineId == null || pipelineId.isBlank()) {
            throw new IllegalArgumentException("pipelineId must not be blank");
        }
        if (inputShape == null) {
            throw new IllegalArgumentException("inputShape must not be null");
        }
        if (inputPayload == null) {
            throw new IllegalArgumentException("inputPayload must not be null");
        }
    }

    @JsonCreator(mode = JsonCreator.Mode.PROPERTIES)
    public static HostedExecutionSubmitRequest fromJson(
        @JsonProperty("pipelineId") String pipelineId,
        @JsonProperty("inputShape") ExecutionInputShape inputShape,
        @JsonProperty("inputPayload") SerializedTransitionPayload inputPayload,
        @JsonProperty("idempotencyKey") String idempotencyKey,
        @JsonProperty("outputStreaming") Boolean outputStreaming
    ) {
        return new HostedExecutionSubmitRequest(
            pipelineId,
            inputShape,
            inputPayload,
            idempotencyKey,
            Boolean.TRUE.equals(outputStreaming));
    }
}
