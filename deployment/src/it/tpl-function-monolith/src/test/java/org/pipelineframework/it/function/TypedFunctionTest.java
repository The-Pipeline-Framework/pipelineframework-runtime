package org.pipelineframework.it.function;

import com.amazonaws.services.lambda.runtime.Context;
import io.quarkus.amazon.lambda.runtime.AmazonLambdaRecorder;
import io.quarkus.test.junit.QuarkusTest;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.nio.charset.StandardCharsets;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

@QuarkusTest
class TypedFunctionTest {
    @Test
    void roundTripsUnionAndMapWhenOptionalFieldIsOmitted() throws Exception {
        JsonNode result = invoke("""
            {"discriminator":"partnerRequest","partnerRequest":{"attributes":{"tenant":"north"}}}
            """);

        assertEquals("empty_request", result.path("discriminator").asText());
        assertEquals("north", result.at("/empty_request/attributes/tenant").asText());
        assertEquals("OMITTED", result.at("/empty_request/summary").asText());
    }

    @Test
    void roundTripsTheOtherUnionVariantWithAnEmptyMap() throws Exception {
        JsonNode result = invoke("""
            {"discriminator":"app_config","app_config":{"attributes":{},"section":"billing"}}
            """);

        assertEquals("accepted", result.path("discriminator").asText());
        assertEquals(JsonMapper.shared().readTree("{}"), result.at("/accepted/attributes"));
        assertEquals("BILLING", result.at("/accepted/summary").asText());
        assertTrue(result.at("/accepted/note").isMissingNode());
    }

    @Test
    void rejectsUnknownDiscriminatorsAndExplicitNullForOptionalNonNullFields() {
        assertThrows(RuntimeException.class, () -> invoke("""
            {"discriminator":"unknown","partnerRequest":{"attributes":{}}}
            """));
        assertThrows(RuntimeException.class, () -> invoke("""
            {"discriminator":"partnerRequest","partnerRequest":{"attributes":{},"note":null}}
            """));
    }

    @Test
    void guardRejectsAnExplicitlyEmptyNote() {
        var rejected = assertThrows(RuntimeException.class, () -> invoke("""
            {"discriminator":"partnerRequest","partnerRequest":{"attributes":{},"note":""}}
            """));
        assertEquals("EMPTY: Empty summary", rejected.getCause().getMessage());
    }

    private JsonNode invoke(String json) throws Exception {
        var context = mock(Context.class);
        when(context.getAwsRequestId()).thenReturn("typed-function-test");
        when(context.getFunctionName()).thenReturn("typed-function-fixture");
        var response = new ByteArrayOutputStream();
        AmazonLambdaRecorder.handle(new ByteArrayInputStream(json.getBytes(StandardCharsets.UTF_8)), response, context);
        return JsonMapper.shared().readTree(response.toByteArray());
    }
}
