package org.pipelineframework.aws.durable;

import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.dataformat.yaml.YAMLFactory;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class AwsDurableDeploymentContractTest {
    private JsonNode template() throws Exception {
        try (var template = getClass().getResourceAsStream("/aws-durable-queue-async.yaml")) {
            return DeploymentProfileTestSupport.hardened(tools.jackson.dataformat.yaml.YAMLMapper.builder().build().readTree(template));
        }
    }

    private JsonNode resources() throws Exception {
        return template().path("Resources");
    }

    @Test
    void everySemanticHostDisablesInProcessSqsDispatch() throws Exception {
        var resources = resources();
        int hosts = 0;
        for (var resource : resources) {
            var encoded = resource.path("Properties").path("Environment").path("Variables")
                .path("TPF_AWS_DURABLE_CONFIGURATION");
            if (encoded.isMissingNode()) continue;
            assertTrue(encoded.isTextual(), "Native deployment settings must be a JSON string");
            hosts++;
            assertEquals("false", tools.jackson.databind.json.JsonMapper.builder().build().readTree(encoded.asText())
                .path("sqs.local-loopback").asText(), "Each native semantic host must dispatch only through SQS");
        }
        assertEquals(9, hosts, "Must inspect every native semantic host");
    }

    @Test
    void deploymentRequiresExplicitGenerationMigrationValidation() throws Exception {
        JsonNode template = template();
        JsonNode validation = template.path("Parameters").path("CallbackGenerationMigrationValidation");
        assertEquals("String", validation.path("Type").asText());
        assertFalse(validation.has("Default"), "Migration validation must never be assumed");
        assertEquals(1, validation.path("AllowedValues").size());
        assertEquals("validated", validation.path("AllowedValues").get(0).asText());
        JsonNode assertions = template.path("Rules").path("CallbackGenerationMigrationValidated").path("Assertions");
        assertEquals(1, assertions.size());
        JsonNode comparison = assertions.get(0).path("Assert");
        assertEquals(2, comparison.size());
        assertEquals("CallbackGenerationMigrationValidation", comparison.get(0).asText());
        assertEquals("validated", comparison.get(1).asText());
    }

    @Test
    void occurrenceWritersRequireExplicitProtocolUpgradeValidation() throws Exception {
        JsonNode template = template();
        JsonNode parameter = template.path("Parameters").path("CallbackOccurrenceMigrationValidation");
        assertFalse(parameter.has("Default"));
        assertEquals("validated", parameter.path("AllowedValues").get(0).asText());
        JsonNode comparison = template.path("Rules").path("CallbackOccurrenceMigrationValidated")
            .path("Assertions").get(0).path("Assert");
        assertEquals("CallbackOccurrenceMigrationValidation", comparison.get(0).asText());
        assertEquals("validated", comparison.get(1).asText());
    }

    @Test
    void stackReplacementCannotDeleteParkedCodeOrMechanicalRecoveryEvidence() throws Exception {
        JsonNode resources = resources();
        for (String name : new String[]{"DurableFunction", "DurableVersion", "CallbackBindingTable"}) {
            assertEquals("Retain", resources.path(name).path("DeletionPolicy").asText(), name);
            assertEquals("Retain", resources.path(name).path("UpdateReplacePolicy").asText(), name);
        }
    }

    @Test
    void lambdaQueueVisibilityHasRetryHeadroom() throws Exception {
        JsonNode resources = resources();
        assertVisibility(resources, "WorkQueue", "WorkFunction");
        assertVisibility(resources, "TransitionRequestQueue", "TransitionWorkerFunction");
        assertVisibility(resources, "AwaitCompletionQueue", "AwaitCompletionFunction");
    }

    @Test
    void everyQueueAndBindingTableHasExplicitEncryption() throws Exception {
        JsonNode resources = resources();
        var entries = resources.properties().iterator();
        while (entries.hasNext()) {
            var entry = entries.next();
            if ("AWS::SQS::Queue".equals(entry.getValue().path("Type").asText())) {
                assertEquals("HostKmsKeyArn", entry.getValue().path("Properties").path("KmsMasterKeyId").asText(),
                    entry.getKey());
            }
        }
        assertTrue(resources.path("CallbackBindingTable").path("Properties")
            .path("SSESpecification").path("SSEEnabled").asBoolean());
    }

    @Test
    void streamConsumerCanWriteItsConfiguredFailureDestination() throws Exception {
        JsonNode statements = resources().path("WakeupRole").path("Properties")
            .path("Policies").get(0).path("PolicyDocument").path("Statement");
        boolean destinationAllowed = false;
        for (JsonNode statement : statements) {
            if ("sqs:SendMessage".equals(statement.path("Action").asString(""))
                && "StreamFailureDlq.Arn".equals(statement.path("Resource").asString(""))) {
                destinationAllowed = true;
            }
        }
        assertTrue(destinationAllowed, "Stream failure destination must have a scoped send grant");
    }

    @Test
    void registrationIndexSelectsRegistrationsBeforeEvaluatingTheLimit() throws Exception {
        JsonNode resources = resources();
        JsonNode indexes = resources.path("CallbackBindingTable").path("Properties")
            .path("GlobalSecondaryIndexes");
        boolean registrationIndexFound = false;
        boolean legacyIndexRetained = false;
        for (JsonNode index : indexes) {
            if ("provider-registration-index".equals(index.path("IndexName").asText())) {
                registrationIndexFound = true;
                assertEquals("provider_execution_arn", index.path("KeySchema").get(0).path("AttributeName").asText());
                assertEquals("HASH", index.path("KeySchema").get(0).path("KeyType").asText());
                assertEquals("sk", index.path("KeySchema").get(1).path("AttributeName").asText());
                assertEquals("RANGE", index.path("KeySchema").get(1).path("KeyType").asText());
                assertEquals("ALL", index.path("Projection").path("ProjectionType").asText());
            }
            legacyIndexRetained |= "provider-execution-index".equals(index.path("IndexName").asText());
        }
        assertTrue(registrationIndexFound);
        assertTrue(legacyIndexRetained, "Retained host versions still need their original index");
        boolean indexGranted = false;
        for (JsonNode statement : resources.path("WakeupRole").path("Properties").path("Policies").get(0)
                .path("PolicyDocument").path("Statement")) {
            for (JsonNode resource : statement.path("Resource")) {
                indexGranted |= "${CallbackBindingTable.Arn}/index/provider-registration-index"
                    .equals(resource.asText());
            }
        }
        assertTrue(indexGranted, "Targeted repair must be authorised to query its new index");
    }

    @Test
    void callbackWritersCanConditionTransactionsOnGenerationAuthority() throws Exception {
        JsonNode resources = resources();
        for (String role : new String[]{"ActionRole", "WakeupRole"}) {
            boolean granted = false;
            for (JsonNode statement : resources.path(role).path("Properties").path("Policies").get(0)
                    .path("PolicyDocument").path("Statement")) {
                boolean checksGeneration = false;
                for (JsonNode action : statement.path("Action")) {
                    checksGeneration |= "dynamodb:ConditionCheckItem".equals(action.asText());
                }
                if (checksGeneration) {
                    granted |= "CallbackBindingTable.Arn".equals(statement.path("Resource").asString(""));
                    for (JsonNode resource : statement.path("Resource")) {
                        granted |= "CallbackBindingTable.Arn".equals(resource.asString(""));
                    }
                }
            }
            assertTrue(granted, role + " must condition writes on the callback table generation fence");
        }
    }

    @Test
    void wakeupRoutesExactSemanticAndMechanicalStreamSources() throws Exception {
        JsonNode function = resources().path("AwaitWakeupFunction").path("Properties");
        JsonNode variables = function.path("Environment").path("Variables");
        assertEquals("AwaitInteractionStreamArn", variables.path("TPF_AWS_DURABLE_AWAIT_STREAM_ARN").asText());
        assertEquals("CallbackBindingTable.StreamArn", variables.path("TPF_AWS_DURABLE_BINDING_STREAM_ARN").asText());
        assertEquals(variables.path("TPF_AWS_DURABLE_AWAIT_STREAM_ARN"),
            resources().path("AwaitWakeupFunctionAwaitState").path("Properties").path("EventSourceArn"));
        assertEquals(variables.path("TPF_AWS_DURABLE_BINDING_STREAM_ARN"),
            resources().path("AwaitWakeupFunctionCallbackBinding").path("Properties").path("EventSourceArn"));
    }

    private void assertVisibility(JsonNode resources, String queue, String function) {
        JsonNode properties = resources.path(function).path("Properties");
        int timeout = properties.path("Timeout").asInt(
            resources.path("ActionFunction").path("Properties").path("Timeout").asInt());
        assertTrue(timeout > 0, function);
        assertTrue(resources.path(queue).path("Properties").path("VisibilityTimeout").asInt()
            >= 6 * timeout, queue + " must allow Lambda retry headroom");
    }
}
