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
            assertEquals(4, appStatements.size());
            assertEquals("HasAppConfigParameter", appStatements.get(0).required(0).asText());
            assertCredential(appStatements.get(0).required(1), "ssm:GetParameter", "AppConfigParameterArn");
            assertEquals("HasAppSecretsParameter", appStatements.get(1).required(0).asText());
            assertCredential(appStatements.get(1).required(1), "ssm:GetParameter", "AppSecretsParameterArn");
            assertEquals("HasDependencyParameters", appStatements.get(2).required(0).asText());
            assertEquals("Allow", appStatements.get(2).required(1).required("Effect").asText());
            assertEquals("ssm:GetParameter", appStatements.get(2).required(1).required("Action").asText());
            assertEquals("HasDependencyBindingsS3", appStatements.get(3).required(0).asText());
            assertEquals("Allow", appStatements.get(3).required(1).required("Effect").asText());
            var s3Actions = new HashSet<String>();
            appStatements.get(3).required(1).required("Action").forEach(a -> s3Actions.add(a.asText()));
            assertEquals(Set.of("s3:GetObject", "s3:GetObjectVersion"), s3Actions);
            assertEquals("arn:${AWS::Partition}:s3:::${DependencyBindingsS3Bucket}/${DependencyBindingsS3Key}",
                appStatements.get(3).required(1).required("Resource").asText());
            assertEquals("AWS::NoValue", appPolicyBranch.required(2).asText());

            var managedPolicyBranch = resources.path("WorkerRole").path("Properties").required("ManagedPolicyArns");
            assertEquals("HasDependencyManagedPolicies", managedPolicyBranch.required(0).asText());
            assertEquals("AWS::NoValue", managedPolicyBranch.required(2).asText());

            var envVars = resources.path("WorkerFunction").path("Properties").path("Environment").required("Variables");
            assertTrue(envVars.has("TPF_AWS_DURABLE_APP_CONFIG_PARAMETER_ARN"));
            assertTrue(envVars.has("TPF_AWS_DURABLE_APP_CONFIG_PARAMETER_VERSION"));
            assertTrue(envVars.has("TPF_AWS_DURABLE_APP_SECRETS_PARAMETER_ARN"));
            assertTrue(envVars.has("TPF_AWS_DURABLE_APP_SECRETS_PARAMETER_VERSION"));
            assertTrue(envVars.has("TPF_DEPENDENCY_BINDINGS_JSON"));
            assertTrue(envVars.has("TPF_DEPENDENCY_BINDINGS_S3_URI"));
            assertTrue(envVars.has("TPF_DEPENDENCY_BINDINGS_S3_VERSION_ID"));
            assertTrue(envVars.has("TPF_DEPENDENCY_BINDINGS_DIGEST"));
            assertTrue(envVars.has("TPF_WORKER_MAX_LOG_BYTES_PER_INVOKE"));

            var params = template.required("Parameters");
            assertTrue(params.has("DependencyBindingsS3Bucket"));
            assertEquals("", params.required("DependencyBindingsS3Bucket").required("Default").asText());
            assertTrue(params.has("DependencyBindingsS3Key"));
            assertEquals("", params.required("DependencyBindingsS3Key").required("Default").asText());
            assertTrue(params.has("DependencyBindingsS3VersionId"));
            assertEquals("", params.required("DependencyBindingsS3VersionId").required("Default").asText());
            assertTrue(params.has("DependencyManagedPolicyArnsCsv"));
            assertEquals("", params.required("DependencyManagedPolicyArnsCsv").required("Default").asText());
            assertEquals(1024, params.required("WorkerMemorySize").required("Default").asInt());
            assertEquals(300, params.required("WorkerTimeoutSeconds").required("Default").asInt());
            assertEquals(30, params.required("LogRetentionDays").required("Default").asInt());
            assertEquals(65536, params.required("WorkerMaxLogBytesPerInvoke").required("Default").asInt());
            assertEquals("arm64", params.required("WorkerArchitecture").required("Default").asText());
            assertEquals("java25", params.required("WorkerRuntime").required("Default").asText());

            var rules = template.required("Rules");
            assertTrue(rules.has("CompleteAppConfigSource"));
            assertTrue(rules.has("CompleteAppSecretsSource"));
            assertTrue(rules.has("CompleteDependencyBindingsSource"));
            assertFalse(template.toString().contains("dynamodb:"));
        }
    }

    @Test
    void dependencyBindingsRuleAndConditionsSupportDependencyFreeSsmIamGrantAndMixedStacks() throws Exception {
        try (var input = getClass().getResourceAsStream("/aws-durable-pinned-worker.yaml")) {
            assertNotNull(input);
            var root = new org.yaml.snakeyaml.Yaml().compose(
                new java.io.InputStreamReader(input, java.nio.charset.StandardCharsets.UTF_8));
            var ruleAssert = navigate(root, "Rules", "CompleteDependencyBindingsSource", "Assertions");
            var assertExpr = findValue(
                (org.yaml.snakeyaml.nodes.MappingNode) ((org.yaml.snakeyaml.nodes.SequenceNode) ruleAssert).getValue().getFirst(),
                "Assert");
            var conditions = (org.yaml.snakeyaml.nodes.MappingNode) navigate(root, "Conditions");
            var envVars = (org.yaml.snakeyaml.nodes.MappingNode) navigate(
                root, "Resources", "WorkerFunction", "Properties", "Environment", "Variables");
            var workerRoleProps = (org.yaml.snakeyaml.nodes.MappingNode) navigate(
                root, "Resources", "WorkerRole", "Properties");
            var managedPoliciesExpr = findValue(workerRoleProps, "ManagedPolicyArns");
            assertNotNull(managedPoliciesExpr);
            assertEquals("!If", managedPoliciesExpr.getTag().getValue());
            var splitNode = ((org.yaml.snakeyaml.nodes.SequenceNode) managedPoliciesExpr).getValue().get(1);
            assertEquals("!Split", splitNode.getTag().getValue());
            var jsonEnvExpr = findValue(envVars, "TPF_DEPENDENCY_BINDINGS_JSON");
            var s3UriEnvExpr = findValue(envVars, "TPF_DEPENDENCY_BINDINGS_S3_URI");
            var s3VersionEnvExpr = findValue(envVars, "TPF_DEPENDENCY_BINDINGS_S3_VERSION_ID");
            var digestEnvExpr = findValue(envVars, "TPF_DEPENDENCY_BINDINGS_DIGEST");
            assertEquals("HasDependencyBindingsInline",
                ((org.yaml.snakeyaml.nodes.ScalarNode) ((org.yaml.snakeyaml.nodes.SequenceNode) jsonEnvExpr).getValue().getFirst()).getValue());
            assertEquals("HasDependencyBindingsS3",
                ((org.yaml.snakeyaml.nodes.ScalarNode) ((org.yaml.snakeyaml.nodes.SequenceNode) s3UriEnvExpr).getValue().getFirst()).getValue());
            assertEquals("!Sub", ((org.yaml.snakeyaml.nodes.SequenceNode) s3UriEnvExpr).getValue().get(1).getTag().getValue());
            assertEquals("s3://${DependencyBindingsS3Bucket}/${DependencyBindingsS3Key}",
                ((org.yaml.snakeyaml.nodes.ScalarNode) ((org.yaml.snakeyaml.nodes.SequenceNode) s3UriEnvExpr).getValue().get(1)).getValue());
            assertEquals("HasDependencyBindingsS3",
                ((org.yaml.snakeyaml.nodes.ScalarNode) ((org.yaml.snakeyaml.nodes.SequenceNode) s3VersionEnvExpr).getValue().getFirst()).getValue());
            assertEquals("HasDependencyBindings",
                ((org.yaml.snakeyaml.nodes.ScalarNode) ((org.yaml.snakeyaml.nodes.SequenceNode) digestEnvExpr).getValue().getFirst()).getValue());

            // Dependency-free stack
            var none = params("", "", "", "", "", "");
            assertTrue(evalBool(assertExpr, none, conditions));
            assertFalse(evalCondition("HasDependencyBindingsInline", none, conditions));
            assertFalse(evalCondition("HasDependencyBindingsS3", none, conditions));
            assertFalse(evalCondition("HasDependencyBindings", none, conditions));
            assertFalse(evalCondition("HasDependencyParameters", none, conditions));
            assertFalse(evalCondition("HasDependencyManagedPolicies", none, conditions));
            assertFalse(evalCondition("HasAppRuntimeParameters", none, conditions));

            // SSM-only stack (inline JSON)
            var ssmOnly = params("[{}]", "sha256:abc", "arn:aws:ssm:us-east-2:123456789012:parameter/tpf/deps/a", "", "", "");
            assertTrue(evalBool(assertExpr, ssmOnly, conditions));
            assertTrue(evalCondition("HasDependencyBindingsInline", ssmOnly, conditions));
            assertFalse(evalCondition("HasDependencyBindingsS3", ssmOnly, conditions));
            assertTrue(evalCondition("HasDependencyBindings", ssmOnly, conditions));
            assertTrue(evalCondition("HasDependencyParameters", ssmOnly, conditions));
            assertFalse(evalCondition("HasDependencyManagedPolicies", ssmOnly, conditions));
            assertTrue(evalCondition("HasAppRuntimeParameters", ssmOnly, conditions));

            // IAM_GRANT-only stack (inline JSON, no SSM dependency policy created)
            var iamOnly = params("[{}]", "sha256:abc", "", "arn:aws:iam::123456789012:policy/tpf/deps/s/e/slot/role", "", "");
            assertTrue(evalBool(assertExpr, iamOnly, conditions));
            assertTrue(evalCondition("HasDependencyBindingsInline", iamOnly, conditions));
            assertFalse(evalCondition("HasDependencyBindingsS3", iamOnly, conditions));
            assertTrue(evalCondition("HasDependencyBindings", iamOnly, conditions));
            assertFalse(evalCondition("HasDependencyParameters", iamOnly, conditions));
            assertTrue(evalCondition("HasDependencyManagedPolicies", iamOnly, conditions));
            assertFalse(evalCondition("HasAppRuntimeParameters", iamOnly, conditions));

            // IAM_GRANT + AppConfig stack (runtime parameters policy exists only for AppConfig)
            var iamWithAppConfig = params("[{}]", "sha256:abc", "",
                "arn:aws:iam::123456789012:policy/tpf/deps/s/e/slot/role",
                "arn:aws:ssm:us-east-2:123456789012:parameter/tpf/app-config/e/v1", "");
            assertTrue(evalBool(assertExpr, iamWithAppConfig, conditions));
            assertFalse(evalCondition("HasDependencyParameters", iamWithAppConfig, conditions));
            assertTrue(evalCondition("HasDependencyManagedPolicies", iamWithAppConfig, conditions));
            assertTrue(evalCondition("HasAppRuntimeParameters", iamWithAppConfig, conditions));

            // Mixed SSM + IAM_GRANT stack (inline JSON)
            var mixed = params("[{}]", "sha256:abc",
                "arn:aws:ssm:us-east-2:123456789012:parameter/tpf/deps/a",
                "arn:aws:iam::123456789012:policy/tpf/deps/s/e/slot/role", "", "");
            assertTrue(evalBool(assertExpr, mixed, conditions));
            assertTrue(evalCondition("HasDependencyBindingsInline", mixed, conditions));
            assertFalse(evalCondition("HasDependencyBindingsS3", mixed, conditions));
            assertTrue(evalCondition("HasDependencyBindings", mixed, conditions));
            assertTrue(evalCondition("HasDependencyParameters", mixed, conditions));
            assertTrue(evalCondition("HasDependencyManagedPolicies", mixed, conditions));
            assertTrue(evalCondition("HasAppRuntimeParameters", mixed, conditions));

            // S3 manifest mode: SSM-only stack
            var s3SsmOnly = paramsS3("tpf-releases-us-east-2", "tpf/deps/env1/bindings.json", "ver-123",
                "sha256:abc", "arn:aws:ssm:us-east-2:123456789012:parameter/tpf/deps/a", "", "", "");
            assertTrue(evalBool(assertExpr, s3SsmOnly, conditions));
            assertFalse(evalCondition("HasDependencyBindingsInline", s3SsmOnly, conditions));
            assertTrue(evalCondition("HasDependencyBindingsS3", s3SsmOnly, conditions));
            assertTrue(evalCondition("HasDependencyBindings", s3SsmOnly, conditions));
            assertTrue(evalCondition("HasDependencyParameters", s3SsmOnly, conditions));
            assertFalse(evalCondition("HasDependencyManagedPolicies", s3SsmOnly, conditions));
            assertTrue(evalCondition("HasAppRuntimeParameters", s3SsmOnly, conditions));

            // S3 manifest mode: IAM_GRANT-only stack (still enables HasAppRuntimeParameters for single-object S3 read grant!)
            var s3IamOnly = paramsS3("tpf-releases-us-east-2", "tpf/deps/env1/bindings.json", "ver-123",
                "sha256:abc", "", "arn:aws:iam::123456789012:policy/tpf/deps/s/e/slot/role", "", "");
            assertTrue(evalBool(assertExpr, s3IamOnly, conditions));
            assertFalse(evalCondition("HasDependencyBindingsInline", s3IamOnly, conditions));
            assertTrue(evalCondition("HasDependencyBindingsS3", s3IamOnly, conditions));
            assertTrue(evalCondition("HasDependencyBindings", s3IamOnly, conditions));
            assertFalse(evalCondition("HasDependencyParameters", s3IamOnly, conditions));
            assertTrue(evalCondition("HasDependencyManagedPolicies", s3IamOnly, conditions));
            assertTrue(evalCondition("HasAppRuntimeParameters", s3IamOnly, conditions));

            // Invalid partial & mutually exclusive combinations must fail CompleteDependencyBindingsSource
            assertFalse(evalBool(assertExpr, params("[{}]", "sha256:abc", "", "", "", ""), conditions));
            assertFalse(evalBool(assertExpr, params("", "", "", "arn:aws:iam::123456789012:policy/tpf/deps/s/e/slot/role", "", ""), conditions));
            assertFalse(evalBool(assertExpr, params("", "", "arn:aws:ssm:us-east-2:123456789012:parameter/tpf/deps/a", "", "", ""), conditions));
            assertFalse(evalBool(assertExpr, params("[{}]", "", "", "arn:aws:iam::123456789012:policy/tpf/deps/s/e/slot/role", "", ""), conditions));
            assertFalse(evalBool(assertExpr, params("", "sha256:abc", "arn:aws:ssm:us-east-2:123456789012:parameter/tpf/deps/a", "", "", ""), conditions));
            assertFalse(evalBool(assertExpr, params("", "", "arn:aws:ssm:us-east-2:123456789012:parameter/tpf/deps/a",
                "arn:aws:iam::123456789012:policy/tpf/deps/s/e/slot/role", "", ""), conditions));
            // Partial S3 manifest combinations
            assertFalse(evalBool(assertExpr, paramsS3("tpf-bucket", "", "ver-1", "sha256:abc",
                "arn:aws:ssm:us-east-2:123456789012:parameter/tpf/deps/a", "", "", ""), conditions));
            assertFalse(evalBool(assertExpr, paramsS3("tpf-bucket", "k/b.json", "", "sha256:abc",
                "arn:aws:ssm:us-east-2:123456789012:parameter/tpf/deps/a", "", "", ""), conditions));
            assertFalse(evalBool(assertExpr, paramsS3("", "k/b.json", "ver-1", "sha256:abc",
                "arn:aws:ssm:us-east-2:123456789012:parameter/tpf/deps/a", "", "", ""), conditions));
            assertFalse(evalBool(assertExpr, paramsS3("tpf-bucket", "k/b.json", "ver-1", "",
                "arn:aws:ssm:us-east-2:123456789012:parameter/tpf/deps/a", "", "", ""), conditions));
            assertFalse(evalBool(assertExpr, paramsS3("tpf-bucket", "k/b.json", "ver-1", "sha256:abc",
                "", "", "", ""), conditions));
            // Mutual exclusion: both inline JSON and S3 manifest supplied
            var bothInlineAndS3 = new java.util.HashMap<>(s3SsmOnly);
            bothInlineAndS3.put("DependencyBindingsJson", "[{}]");
            assertFalse(evalBool(assertExpr, bothInlineAndS3, conditions));
        }
    }

    private static java.util.Map<String, String> params(
        String json, String digest, String paramCsv, String policyCsv, String appConfigArn, String appSecretsArn) {
        return java.util.Map.of(
            "DependencyBindingsJson", json,
            "DependencyBindingsS3Bucket", "",
            "DependencyBindingsS3Key", "",
            "DependencyBindingsS3VersionId", "",
            "DependencyBindingsDigest", digest,
            "DependencyParameterArnsCsv", paramCsv,
            "DependencyManagedPolicyArnsCsv", policyCsv,
            "AppConfigParameterArn", appConfigArn,
            "AppSecretsParameterArn", appSecretsArn);
    }

    private static java.util.Map<String, String> paramsS3(
        String bucket, String key, String versionId, String digest,
        String paramCsv, String policyCsv, String appConfigArn, String appSecretsArn) {
        return java.util.Map.of(
            "DependencyBindingsJson", "",
            "DependencyBindingsS3Bucket", bucket,
            "DependencyBindingsS3Key", key,
            "DependencyBindingsS3VersionId", versionId,
            "DependencyBindingsDigest", digest,
            "DependencyParameterArnsCsv", paramCsv,
            "DependencyManagedPolicyArnsCsv", policyCsv,
            "AppConfigParameterArn", appConfigArn,
            "AppSecretsParameterArn", appSecretsArn);
    }

    private static boolean evalCondition(
        String name, java.util.Map<String, String> paramValues, org.yaml.snakeyaml.nodes.MappingNode conditions) {
        var expr = findValue(conditions, name);
        assertNotNull(expr, "Missing condition: " + name);
        return evalBool(expr, paramValues, conditions);
    }

    @Test
    void workerOpensJavaLangOnlyOnJava25() throws Exception {
        try (var input = getClass().getResourceAsStream("/aws-durable-pinned-worker.yaml")) {
            assertNotNull(input);
            var root = new org.yaml.snakeyaml.Yaml().compose(
                new java.io.InputStreamReader(input, java.nio.charset.StandardCharsets.UTF_8));
            var conditions = assertInstanceOf(org.yaml.snakeyaml.nodes.MappingNode.class, navigate(root, "Conditions"));
            assertTrue(evalCondition("IsJava25", java.util.Map.of("WorkerRuntime", "java25"), conditions));
            assertFalse(evalCondition("IsJava25", java.util.Map.of("WorkerRuntime", "java21"), conditions));
            var javaToolOptions = navigate(root, "Resources", "WorkerFunction", "Properties", "Environment", "Variables",
                "JAVA_TOOL_OPTIONS");
            assertEquals("!If", javaToolOptions.getTag().getValue());
            var branch = assertInstanceOf(org.yaml.snakeyaml.nodes.SequenceNode.class, javaToolOptions).getValue();
            assertEquals("IsJava25", assertInstanceOf(org.yaml.snakeyaml.nodes.ScalarNode.class, branch.get(0)).getValue());
            assertEquals("--add-opens=java.base/java.lang=ALL-UNNAMED",
                assertInstanceOf(org.yaml.snakeyaml.nodes.ScalarNode.class, branch.get(1)).getValue());
            assertEquals("!Ref", branch.get(2).getTag().getValue());
            assertEquals("AWS::NoValue", assertInstanceOf(org.yaml.snakeyaml.nodes.ScalarNode.class, branch.get(2)).getValue());
        }
    }

    @Test
    void workerEnablesSnapStartOnPublishedVersionsForManagedJavaRuntimesWithoutNewParameters() throws Exception {
        try (var input = getClass().getResourceAsStream("/aws-durable-pinned-worker.yaml")) {
            assertNotNull(input);
            var root = new org.yaml.snakeyaml.Yaml().compose(
                new java.io.InputStreamReader(input, java.nio.charset.StandardCharsets.UTF_8));
            var parameters = assertInstanceOf(org.yaml.snakeyaml.nodes.MappingNode.class, navigate(root, "Parameters"));
            assertFalse(parameters.getValue().stream().anyMatch(pair ->
                pair.getKeyNode() instanceof org.yaml.snakeyaml.nodes.ScalarNode scalar
                    && scalar.getValue().toLowerCase(java.util.Locale.ROOT).contains("snapstart")),
                "Must not add new SnapStart CloudFormation Parameters");
            assertEquals(35, parameters.getValue().size());

            var conditions = assertInstanceOf(org.yaml.snakeyaml.nodes.MappingNode.class, navigate(root, "Conditions"));
            assertTrue(evalCondition("IsJavaSnapStartRuntime", java.util.Map.of("WorkerRuntime", "java21"), conditions));
            assertTrue(evalCondition("IsJavaSnapStartRuntime", java.util.Map.of("WorkerRuntime", "java25"), conditions));
            assertFalse(evalCondition("IsJavaSnapStartRuntime", java.util.Map.of("WorkerRuntime", "provided.al2023"), conditions));

            var snapStart = navigate(root, "Resources", "WorkerFunction", "Properties", "SnapStart");
            assertEquals("!If", snapStart.getTag().getValue());
            var branch = assertInstanceOf(org.yaml.snakeyaml.nodes.SequenceNode.class, snapStart).getValue();
            assertEquals("IsJavaSnapStartRuntime",
                assertInstanceOf(org.yaml.snakeyaml.nodes.ScalarNode.class, branch.get(0)).getValue());
            var enabled = assertInstanceOf(org.yaml.snakeyaml.nodes.MappingNode.class, branch.get(1));
            assertEquals("PublishedVersions",
                assertInstanceOf(org.yaml.snakeyaml.nodes.ScalarNode.class, findValue(enabled, "ApplyOn")).getValue());
            assertEquals("!Ref", branch.get(2).getTag().getValue());
            assertEquals("AWS::NoValue",
                assertInstanceOf(org.yaml.snakeyaml.nodes.ScalarNode.class, branch.get(2)).getValue());

            // Confirm alias, Function URL, and async invoke config all target published versions (never $LATEST).
            var aliasVersion = navigate(root, "Resources", "WorkerAlias", "Properties", "FunctionVersion");
            assertEquals("!GetAtt", aliasVersion.getTag().getValue());
            assertEquals("WorkerVersion.Version",
                assertInstanceOf(org.yaml.snakeyaml.nodes.ScalarNode.class, aliasVersion).getValue());
            assertEquals("release",
                assertInstanceOf(org.yaml.snakeyaml.nodes.ScalarNode.class,
                    navigate(root, "Resources", "WorkerUrl", "Properties", "Qualifier")).getValue());
            assertEquals("release",
                assertInstanceOf(org.yaml.snakeyaml.nodes.ScalarNode.class,
                    navigate(root, "Resources", "WorkerAsyncInvokeConfig", "Properties", "Qualifier")).getValue());
        }
    }

    private static boolean evalBool(
        org.yaml.snakeyaml.nodes.Node node,
        java.util.Map<String, String> paramValues,
        org.yaml.snakeyaml.nodes.MappingNode conditions) {
        String tag = node.getTag().getValue();
        return switch (tag) {
            case "!Not" -> !evalBool(((org.yaml.snakeyaml.nodes.SequenceNode) node).getValue().getFirst(), paramValues, conditions);
            case "!And" -> ((org.yaml.snakeyaml.nodes.SequenceNode) node).getValue().stream()
                .allMatch(child -> evalBool(child, paramValues, conditions));
            case "!Or" -> ((org.yaml.snakeyaml.nodes.SequenceNode) node).getValue().stream()
                .anyMatch(child -> evalBool(child, paramValues, conditions));
            case "!Equals" -> {
                var items = ((org.yaml.snakeyaml.nodes.SequenceNode) node).getValue();
                yield evalStr(items.get(0), paramValues).equals(evalStr(items.get(1), paramValues));
            }
            case "!Condition" -> evalCondition(((org.yaml.snakeyaml.nodes.ScalarNode) node).getValue(), paramValues, conditions);
            default -> throw new IllegalArgumentException("Unsupported CloudFormation intrinsic in test: " + tag);
        };
    }

    private static String evalStr(org.yaml.snakeyaml.nodes.Node node, java.util.Map<String, String> paramValues) {
        String tag = node.getTag().getValue();
        if ("!Ref".equals(tag)) {
            String ref = ((org.yaml.snakeyaml.nodes.ScalarNode) node).getValue();
            return paramValues.getOrDefault(ref, "");
        }
        return ((org.yaml.snakeyaml.nodes.ScalarNode) node).getValue();
    }

    private static org.yaml.snakeyaml.nodes.Node navigate(org.yaml.snakeyaml.nodes.Node node, String... path) {
        org.yaml.snakeyaml.nodes.Node current = node;
        for (String key : path) {
            current = findValue(assertInstanceOf(org.yaml.snakeyaml.nodes.MappingNode.class, current), key);
            assertNotNull(current, "Missing YAML path key: " + key);
        }
        return current;
    }

    private static org.yaml.snakeyaml.nodes.Node findValue(org.yaml.snakeyaml.nodes.MappingNode mapping, String key) {
        return mapping.getValue().stream()
            .filter(pair -> pair.getKeyNode() instanceof org.yaml.snakeyaml.nodes.ScalarNode scalar && key.equals(scalar.getValue()))
            .map(org.yaml.snakeyaml.nodes.NodeTuple::getValueNode)
            .findFirst()
            .orElse(null);
    }

    private static void assertCredential(JsonNode statement, String action, String resource) {
        assertEquals("Allow", statement.required("Effect").asText());
        assertEquals(action, statement.required("Action").asText());
        assertEquals(resource, statement.required("Resource").asText());
    }
}
