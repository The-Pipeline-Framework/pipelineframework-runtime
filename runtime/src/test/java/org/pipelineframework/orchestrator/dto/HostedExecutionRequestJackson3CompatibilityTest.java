package org.pipelineframework.orchestrator.dto;

import org.junit.jupiter.api.Test;
import org.pipelineframework.orchestrator.ExecutionInputShape;
import org.pipelineframework.orchestrator.ExecutionRedriveIntent;
import tools.jackson.databind.DeserializationFeature;
import tools.jackson.databind.json.JsonMapper;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class HostedExecutionRequestJackson3CompatibilityTest {

    @Test
    void submitRequestDefaultsOmittedOutputStreamingWithStrictJackson3Mapper() {
        JsonMapper strictMapper = JsonMapper.builder()
            .enable(DeserializationFeature.FAIL_ON_NULL_FOR_PRIMITIVES)
            .build();
        String json = """
            {
              "pipelineId": "example-pipeline",
              "inputShape": "UNI",
              "idempotencyKey": "key-1",
              "inputPayload": {
                "payloadTypeId": "java.lang.String",
                "payloadEncoding": "application/tpf-transition+json",
                "payload": "\\"hello\\""
              }
            }
            """;

        HostedExecutionSubmitRequest request = strictMapper.readValue(json, HostedExecutionSubmitRequest.class);

        assertEquals("example-pipeline", request.pipelineId());
        assertEquals(ExecutionInputShape.UNI, request.inputShape());
        assertFalse(request.outputStreaming());
    }

    @Test
    void redriveRequestDefaultsOmittedAllowFailedWithStrictJackson3Mapper() {
        JsonMapper strictMapper = JsonMapper.builder()
            .enable(DeserializationFeature.FAIL_ON_NULL_FOR_PRIMITIVES)
            .build();

        HostedExecutionRedriveRequest omitted = strictMapper.readValue(
            "{\"expectedVersion\":2,\"reason\":\"retry\"}",
            HostedExecutionRedriveRequest.class);
        HostedExecutionRedriveRequest explicit = strictMapper.readValue(
            "{\"expectedVersion\":2,\"reason\":\"retry\",\"allowFailed\":true}",
            HostedExecutionRedriveRequest.class);

        assertFalse(omitted.allowFailed());
        assertEquals(ExecutionRedriveIntent.REPLAY, omitted.intent());
        assertTrue(explicit.allowFailed());
    }
}
