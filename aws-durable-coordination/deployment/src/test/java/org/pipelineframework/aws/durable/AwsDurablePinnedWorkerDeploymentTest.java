package org.pipelineframework.aws.durable;

import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.dataformat.yaml.YAMLFactory;
import java.util.HashSet;
import java.util.Set;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

class AwsDurablePinnedWorkerDeploymentTest {
    @Test
    void attachmentOwnsOnlyWorkerResourcesAndUsesOnlyLaneAndCredentialPermissions() throws Exception {
        try (var input = getClass().getResourceAsStream("/aws-durable-pinned-worker.yaml")) {
            var template = tools.jackson.dataformat.yaml.YAMLMapper.builder().build().readTree(input);
            assertFalse(template.has("Transform"));
            var resources = template.required("Resources");
            var types = new HashSet<String>();
            resources.forEach(resource -> types.add(resource.required("Type").asText()));
            assertEquals(Set.of("AWS::Logs::LogGroup", "AWS::IAM::Role", "AWS::Lambda::Function",
                "AWS::Lambda::Version", "AWS::Lambda::Alias", "AWS::Lambda::Url", "AWS::Lambda::Permission",
                "AWS::Lambda::EventInvokeConfig"), types);
            assertEquals(10, resources.size());
            assertEquals("org.pipelineframework.aws.durable.AwsDurableBoundedWorkerStreamHandler::handleRequest",
                resources.path("WorkerFunction").path("Properties").path("Handler").asText());
            assertEquals(0, resources.path("WorkerAsyncInvokeConfig").path("Properties")
                .path("MaximumRetryAttempts").asInt());
            assertEquals("CoordinatorInvokerRoleArn", resources.path("CoordinatorAsyncInvokePermission")
                .path("Properties").path("Principal").asText());
            assertEquals("lambda:InvokeFunction", resources.path("CoordinatorAsyncInvokePermission")
                .path("Properties").path("Action").asText());
            assertFalse(resources.path("CoordinatorAsyncInvokePermission").path("Properties")
                .has("InvokedViaFunctionUrl"));
            assertEquals("AWS_IAM", resources.path("WorkerUrl").path("Properties").path("AuthType").asText());
            assertFalse(resources.path("WorkerAlias").path("Properties").has("RoutingConfig"));
            assertEquals("ConfigurationDigest", resources.path("WorkerVersion").path("Properties")
                .path("Description").asText());
            assertEquals("Retain", resources.path("WorkerVersion").path("DeletionPolicy").asText());
            for (String name : Set.of("CoordinatorUrlPermission", "CoordinatorInvokePermission")) {
                var permission = resources.path(name).path("Properties");
                assertEquals("CoordinatorInvokerRoleArn", permission.path("Principal").asText());
                assertEquals("WorkerAlias", permission.path("FunctionName").asText());
            }
            assertTrue(resources.path("CoordinatorInvokePermission").path("Properties")
                .path("InvokedViaFunctionUrl").asBoolean());
            var statements = resources.path("WorkerRole").path("Properties").path("Policies").get(0)
                .path("PolicyDocument").required("Statement");
            var credential = statements.required(0);
            assertEquals("WorkerUsesParameter", credential.required(0).asText());
            assertCredential(credential.required(1), "ssm:GetParameter", "WorkerParameterArn");
            assertCredential(credential.required(2), "secretsmanager:GetSecretValue", "WorkerSecretArn");

            var actions = new HashSet<String>();
            for (int i = 1; i < statements.size(); i++) {
                var action = statements.required(i).required("Action");
                if (action.isArray()) action.forEach(value -> actions.add(value.asText()));
                else actions.add(action.asText());
            }
            assertEquals(Set.of("lambda:InvokeFunctionUrl", "lambda:InvokeFunction",
                "logs:CreateLogStream", "logs:PutLogEvents"), actions);
            var callbackPolicy = statements.get(4);
            assertEquals("CoordinatorLifecycleAliasArn", callbackPolicy.path("Resource").asText());
            assertEquals("true", callbackPolicy.path("Condition").path("Bool")
                .path("lambda:InvokedViaFunctionUrl").asText());

            var policies = resources.path("WorkerRole").path("Properties").required("Policies");
            assertEquals(2, policies.size());
            var appPolicyBranch = policies.get(1);
            assertEquals("HasAppRuntimeParameters", appPolicyBranch.required(0).asText());
            assertEquals("worker-app-runtime-parameters", appPolicyBranch.required(1).path("PolicyName").asText());
            var appStatements = appPolicyBranch.required(1).path("PolicyDocument").required("Statement");
            assertEquals(3, appStatements.size());
            assertEquals("HasAppConfigParameter", appStatements.get(0).required(0).asText());
            assertCredential(appStatements.get(0).required(1), "ssm:GetParameter", "AppConfigParameterArn");
            assertEquals("HasAppSecretsParameter", appStatements.get(1).required(0).asText());
            assertCredential(appStatements.get(1).required(1), "ssm:GetParameter", "AppSecretsParameterArn");
            assertEquals("HasDependencyBindings", appStatements.get(2).required(0).asText());
            assertEquals("Allow", appStatements.get(2).required(1).required("Effect").asText());
            assertEquals("ssm:GetParameter", appStatements.get(2).required(1).required("Action").asText());
            assertEquals("AWS::NoValue", appPolicyBranch.required(2).asText());

            var envVars = resources.path("WorkerFunction").path("Properties").path("Environment").required("Variables");
            assertTrue(envVars.has("TPF_AWS_DURABLE_APP_CONFIG_PARAMETER_ARN"));
            assertTrue(envVars.has("TPF_AWS_DURABLE_APP_CONFIG_PARAMETER_VERSION"));
            assertTrue(envVars.has("TPF_AWS_DURABLE_APP_SECRETS_PARAMETER_ARN"));
            assertTrue(envVars.has("TPF_AWS_DURABLE_APP_SECRETS_PARAMETER_VERSION"));
            assertTrue(envVars.has("TPF_DEPENDENCY_BINDINGS_JSON"));
            assertTrue(envVars.has("TPF_DEPENDENCY_BINDINGS_DIGEST"));
            assertTrue(envVars.has("TPF_WORKER_MAX_LOG_BYTES_PER_INVOKE"));

            var params = template.required("Parameters");
            assertEquals(1024, params.required("WorkerMemorySize").required("Default").asInt());
            assertEquals(300, params.required("WorkerTimeoutSeconds").required("Default").asInt());
            assertEquals(30, params.required("LogRetentionDays").required("Default").asInt());
            assertEquals(65536, params.required("WorkerMaxLogBytesPerInvoke").required("Default").asInt());
            assertEquals("arm64", params.required("WorkerArchitecture").required("Default").asText());
            assertEquals("java21", params.required("WorkerRuntime").required("Default").asText());

            var rules = template.required("Rules");
            assertTrue(rules.has("CompleteAppConfigSource"));
            assertTrue(rules.has("CompleteAppSecretsSource"));
            assertTrue(rules.has("CompleteDependencyBindingsSource"));
        }
    }

    private static void assertCredential(JsonNode statement, String action, String resource) {
        assertEquals("Allow", statement.required("Effect").asText());
        assertEquals(action, statement.required("Action").asText());
        assertEquals(resource, statement.required("Resource").asText());
    }
}
