package org.pipelineframework.aws.durable;

import tools.jackson.databind.JsonNode;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import java.util.regex.Pattern;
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
            assertEquals(26, resources.size()); // 10 base worker + 8 conditional connector + 8 conditional read-query
            var handlerExpr = resources.path("WorkerFunction").path("Properties").path("Handler");
            assertEquals("HasCustomWorkerHandler", handlerExpr.required(0).asText());
            assertEquals("WorkerHandler", handlerExpr.required(1).asText());
            var defaultHandlerBranch = handlerExpr.required(2);
            assertEquals("IsPolyglotRuntime", defaultHandlerBranch.required(0).asText());
            assertEquals("index.handler", defaultHandlerBranch.required(1).asText());
            assertEquals("org.pipelineframework.aws.durable.AwsDurableBoundedWorkerStreamHandler::handleRequest",
                defaultHandlerBranch.required(2).asText());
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
                var stmt = statements.required(i);
                var action = stmt.isArray() ? stmt.required(1).required("Action") : stmt.required("Action");
                if (action.isArray()) action.forEach(value -> actions.add(value.asText()));
                else actions.add(action.asText());
            }
            assertEquals(Set.of("lambda:InvokeFunctionUrl", "lambda:InvokeFunction",
                "logs:CreateLogStream", "logs:PutLogEvents"), actions);
            var callbackPolicy = statements.get(4);
            assertEquals("IsJavaSnapStartRuntime", callbackPolicy.required(0).asText());
            assertEquals("CoordinatorLifecycleAliasArn", callbackPolicy.required(1).path("Resource").asText());
            assertEquals("true", callbackPolicy.required(1).path("Condition").path("Bool")
                .path("lambda:InvokedViaFunctionUrl").asText());

            var policies = resources.path("WorkerRole").path("Properties").required("Policies");
            assertEquals(3, policies.size());
            var appPolicyBranch = policies.get(1);
            assertEquals("JavaGetsAppRuntimeParameters", appPolicyBranch.required(0).asText());
            assertEquals("worker-app-runtime-parameters", appPolicyBranch.required(1).path("PolicyName").asText());
            var appStatements = appPolicyBranch.required(1).path("PolicyDocument").required("Statement");
            assertEquals(3, appStatements.size());
            assertEquals("HasAppConfigParameter", appStatements.get(0).required(0).asText());
            assertCredential(appStatements.get(0).required(1), "ssm:GetParameter", "AppConfigParameterArn");
            assertEquals("HasAppSecretsParameter", appStatements.get(1).required(0).asText());
            assertCredential(appStatements.get(1).required(1), "ssm:GetParameter", "AppSecretsParameterArn");
            assertEquals("HasDependencyParameters", appStatements.get(2).required(0).asText());
            assertEquals("Allow", appStatements.get(2).required(1).required("Effect").asText());
            assertEquals("ssm:GetParameter", appStatements.get(2).required(1).required("Action").asText());
            assertEquals("AWS::NoValue", appPolicyBranch.required(2).asText());

            var s3ManifestBranch = policies.get(2);
            assertEquals("JavaGetsDependencyBindingsS3", s3ManifestBranch.required(0).asText());
            assertEquals("worker-dependency-bindings-manifest", s3ManifestBranch.required(1).path("PolicyName").asText());
            var s3Stmt = s3ManifestBranch.required(1).path("PolicyDocument").required("Statement").required(0);
            assertEquals("Allow", s3Stmt.required("Effect").asText());
            var s3Actions = new HashSet<String>();
            s3Stmt.required("Action").forEach(a -> s3Actions.add(a.asText()));
            assertEquals(Set.of("s3:GetObject", "s3:GetObjectVersion"), s3Actions);
            assertEquals("AWS::NoValue", s3ManifestBranch.required(2).asText());

            var managedPolicyBranch = resources.path("WorkerRole").path("Properties").required("ManagedPolicyArns");
            assertEquals("JavaGetsDependencyManagedPolicies", managedPolicyBranch.required(0).asText());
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
            assertTrue(params.has("DependencyBindingsS3Uri"));
            assertEquals("", params.required("DependencyBindingsS3Uri").required("Default").asText());
            assertFalse(params.has("DependencyBindingsS3Bucket"));
            assertFalse(params.has("DependencyBindingsS3Key"));
            Pattern workerS3Pattern = Pattern.compile(
                params.required("DependencyBindingsS3Uri").required("AllowedPattern").asText());
            assertTrue(workerS3Pattern.matcher("").matches());
            assertTrue(workerS3Pattern.matcher(
                "s3://tpf-releases-us-east-2/tpf/dependency-bindings/" + "a".repeat(24) + "/worker-" + "b".repeat(64) + ".json").matches());
            assertTrue(workerS3Pattern.matcher(
                "s3://tpf-releases-us-east-2/tpf/dependency-bindings/" + "a".repeat(24) + "/conn-" + "c".repeat(64) + ".json").matches());
            assertFalse(workerS3Pattern.matcher("s3://bucket/arbitrary.json").matches());
            assertFalse(workerS3Pattern.matcher(
                "s3://tpf-releases-us-east-2/tpf/dependency-bindings/" + "a".repeat(24) + "/read-" + "b".repeat(64) + ".json").matches());

            Pattern readS3Pattern = Pattern.compile(
                params.required("ReadDependencyBindingsS3Uri").required("AllowedPattern").asText());
            assertTrue(readS3Pattern.matcher("").matches());
            assertTrue(readS3Pattern.matcher(
                "s3://tpf-releases-us-east-2/tpf/dependency-bindings/" + "a".repeat(24) + "/read-" + "d".repeat(64) + ".json").matches());
            assertFalse(readS3Pattern.matcher(
                "s3://tpf-releases-us-east-2/tpf/dependency-bindings/" + "a".repeat(24) + "/worker-" + "d".repeat(64) + ".json").matches());

            assertEquals("", params.required("DependencyBindingsS3VersionId").required("Default").asText());
            assertEquals("", params.required("DependencyManagedPolicyArnsCsv").required("Default").asText());
            assertEquals(1024, params.required("WorkerMemorySize").required("Default").asInt());
            assertEquals(300, params.required("WorkerTimeoutSeconds").required("Default").asInt());
            assertEquals(30, params.required("LogRetentionDays").required("Default").asInt());
            assertEquals(65536, params.required("WorkerMaxLogBytesPerInvoke").required("Default").asInt());
            assertEquals(65536, params.required("WorkerMaxLogBytesPerInvoke").required("MaxValue").asInt());
            assertEquals("arm64", params.required("WorkerArchitecture").required("Default").asText());
            assertEquals("java25", params.required("WorkerRuntime").required("Default").asText());
            // ADR 0013 Read Lock 4 defaults and bounds
            assertEquals(1024, params.required("ReadMemorySize").required("Default").asInt());
            assertEquals(256, params.required("ReadMemorySize").required("MinValue").asInt());
            assertEquals(7, params.required("ReadLogRetentionDays").required("Default").asInt());
            assertEquals(65536, params.required("ReadMaxLogBytesPerInvoke").required("Default").asInt());
            assertEquals(1024, params.required("ReadMaxLogBytesPerInvoke").required("MinValue").asInt());
            assertEquals(65536, params.required("ReadMaxLogBytesPerInvoke").required("MaxValue").asInt());

            var rules = template.required("Rules");
            assertTrue(rules.has("CompleteAppConfigSource"));
            assertTrue(rules.has("CompleteAppSecretsSource"));
            assertTrue(rules.has("CompleteDependencyBindingsSource"));
            assertTrue(rules.has("CompleteReadQuerySource"));
            assertTrue(rules.has("CompleteReadDependencyBindingsSource"));
            assertTrue(rules.has("PureFunctionZeroSecretsWithoutConnector"));
            assertTrue(rules.has("ConnectorHostDisabledOmitsParams"));
            assertTrue(rules.has("ConnectorHostRequiresCompleteConfig"));
            assertFalse(template.toString().contains("dynamodb:"));
        }
    }

    @Test
    void dependencyBindingsRuleAndConditionsSupportDependencyFreeSsmIamGrantAndS3UriSpill() throws Exception {
        try (var input = getClass().getResourceAsStream("/aws-durable-pinned-worker.yaml")) {
            assertNotNull(input);
            var root = new org.yaml.snakeyaml.Yaml().compose(
                new java.io.InputStreamReader(input, java.nio.charset.StandardCharsets.UTF_8));
            var ruleAssert = navigate(root, "Rules", "CompleteDependencyBindingsSource", "Assertions");
            var assertExpr = findValue(
                (org.yaml.snakeyaml.nodes.MappingNode) ((org.yaml.snakeyaml.nodes.SequenceNode) ruleAssert).getValue().getFirst(),
                "Assert");
            var conditions = (org.yaml.snakeyaml.nodes.MappingNode) navigate(root, "Conditions");
            String validUri = "s3://tpf-releases-us-east-2/tpf/dependency-bindings/" + "a".repeat(24) + "/worker-" + "b".repeat(64) + ".json";

            // Dependency-free stack
            var none = params("", "", "", "", "", "", "", "");
            assertTrue(evalBool(assertExpr, none, conditions));
            assertFalse(evalCondition("HasInlineDependencyBindings", none, conditions));
            assertFalse(evalCondition("WorkerUsesDependencyBindingsS3", none, conditions));
            assertFalse(evalCondition("HasDependencyBindings", none, conditions));
            assertFalse(evalCondition("HasDependencyParameters", none, conditions));
            assertFalse(evalCondition("HasDependencyManagedPolicies", none, conditions));
            assertFalse(evalCondition("HasAppRuntimeParameters", none, conditions));

            // SSM-only inline
            var ssmOnly = params("[{}]", "", "", "sha256:abc", "arn:aws:ssm:us-east-2:123456789012:parameter/tpf/deps/a", "", "", "");
            assertTrue(evalBool(assertExpr, ssmOnly, conditions));
            assertTrue(evalCondition("HasInlineDependencyBindings", ssmOnly, conditions));
            assertFalse(evalCondition("WorkerUsesDependencyBindingsS3", ssmOnly, conditions));
            assertTrue(evalCondition("HasDependencyBindings", ssmOnly, conditions));
            assertTrue(evalCondition("HasAppRuntimeParameters", ssmOnly, conditions));

            // IAM_GRANT-only inline
            var iamOnly = params("[{}]", "", "", "sha256:abc", "", "arn:aws:iam::123456789012:policy/tpf/deps/s/e/slot/role", "", "");
            assertTrue(evalBool(assertExpr, iamOnly, conditions));
            assertTrue(evalCondition("HasDependencyManagedPolicies", iamOnly, conditions));
            assertFalse(evalCondition("HasAppRuntimeParameters", iamOnly, conditions));

            // S3 URI spill with IAM_GRANT (WorkerUsesDependencyBindingsS3 grants manifest policy independently of HasAppRuntimeParameters)
            var s3Iam = params("", validUri, "ver-123", "sha256:abc", "", "arn:aws:iam::123456789012:policy/p", "", "");
            assertTrue(evalBool(assertExpr, s3Iam, conditions));
            assertTrue(evalCondition("WorkerUsesDependencyBindingsS3", s3Iam, conditions));
            assertTrue(evalCondition("HasDependencyBindings", s3Iam, conditions));
            assertFalse(evalCondition("HasAppRuntimeParameters", s3Iam, conditions));

            // Invalid VersionId == 'null' must fail
            assertFalse(evalBool(assertExpr, params("", validUri, "null", "sha256:abc",
                "arn:aws:ssm:us-east-2:1:parameter/a", "", "", ""), conditions));
            // Mutual exclusion: both inline JSON and S3 URI
            assertFalse(evalBool(assertExpr, params("[{}]", validUri, "ver-123", "sha256:abc",
                "arn:aws:ssm:us-east-2:1:parameter/a", "", "", ""), conditions));
            // Partial / empty grants
            assertFalse(evalBool(assertExpr, params("[{}]", "", "", "sha256:abc", "", "", "", ""), conditions));
            assertFalse(evalBool(assertExpr, params("", validUri, "", "sha256:abc",
                "arn:aws:ssm:us-east-2:1:parameter/a", "", "", ""), conditions));
        }
    }

    @Test
    void readQueryAndPolyglotRulesEnforceLeastPrivilegeAndParity() throws Exception {
        try (var input = getClass().getResourceAsStream("/aws-durable-pinned-worker.yaml")) {
            assertNotNull(input);
            var root = new org.yaml.snakeyaml.Yaml().compose(
                new java.io.InputStreamReader(input, java.nio.charset.StandardCharsets.UTF_8));
            var conditions = assertInstanceOf(org.yaml.snakeyaml.nodes.MappingNode.class, navigate(root, "Conditions"));
            var readRuleAssert = findValue(
                (org.yaml.snakeyaml.nodes.MappingNode) ((org.yaml.snakeyaml.nodes.SequenceNode)
                    navigate(root, "Rules", "CompleteReadQuerySource", "Assertions")).getValue().getFirst(),
                "Assert");
            var readDepsAssert = findValue(
                (org.yaml.snakeyaml.nodes.MappingNode) ((org.yaml.snakeyaml.nodes.SequenceNode)
                    navigate(root, "Rules", "CompleteReadDependencyBindingsSource", "Assertions")).getValue().getFirst(),
                "Assert");
            var pureAssert = findValue(
                (org.yaml.snakeyaml.nodes.MappingNode) ((org.yaml.snakeyaml.nodes.SequenceNode)
                    navigate(root, "Rules", "PureFunctionZeroSecretsWithoutConnector", "Assertions")).getValue().getFirst(),
                "Assert");
            var connDisabledAssert = findValue(
                (org.yaml.snakeyaml.nodes.MappingNode) ((org.yaml.snakeyaml.nodes.SequenceNode)
                    navigate(root, "Rules", "ConnectorHostDisabledOmitsParams", "Assertions")).getValue().getFirst(),
                "Assert");
            var connEnabledAssert = findValue(
                (org.yaml.snakeyaml.nodes.MappingNode) ((org.yaml.snakeyaml.nodes.SequenceNode)
                    navigate(root, "Rules", "ConnectorHostRequiresCompleteConfig", "Assertions")).getValue().get(1),
                "Assert");
            var polyglotRequiresRuntimeAssert = findValue(
                (org.yaml.snakeyaml.nodes.MappingNode) ((org.yaml.snakeyaml.nodes.SequenceNode)
                    navigate(root, "Rules", "PolyglotProtocolRequiresPolyglotRuntime", "Assertions")).getValue().getFirst(),
                "Assert");
            var polyglotRuntimeCondition = navigate(root, "Rules", "PolyglotRuntimeUsesPolyglotProtocol", "RuleCondition");
            var polyglotRuntimeAssert = findValue(
                (org.yaml.snakeyaml.nodes.MappingNode) ((org.yaml.snakeyaml.nodes.SequenceNode)
                    navigate(root, "Rules", "PolyglotRuntimeUsesPolyglotProtocol", "Assertions")).getValue().getFirst(),
                "Assert");

            // Polyglot protocol/runtime rules cover both nodejs22.x and python3.13 while rejecting Java.
            assertTrue(evalBool(polyglotRequiresRuntimeAssert, Map.of("WorkerRuntime", "nodejs22.x"), conditions));
            assertTrue(evalBool(polyglotRequiresRuntimeAssert, Map.of("WorkerRuntime", "python3.13"), conditions));
            assertFalse(evalBool(polyglotRequiresRuntimeAssert, Map.of("WorkerRuntime", "java25"), conditions));
            assertTrue(evalBool(polyglotRuntimeCondition, Map.of("WorkerRuntime", "nodejs22.x"), conditions));
            assertTrue(evalBool(polyglotRuntimeCondition, Map.of("WorkerRuntime", "python3.13"), conditions));
            assertFalse(evalBool(polyglotRuntimeCondition, Map.of("WorkerRuntime", "java25"), conditions));
            assertTrue(evalBool(polyglotRuntimeAssert, Map.of("WorkerProtocol", "tpf-polyglot-host-v1"), conditions));
            assertFalse(evalBool(polyglotRuntimeAssert, Map.of("WorkerProtocol", "tpf-rest-worker-v1"), conditions));

            String readUri = "s3://tpf-releases-us-east-2/tpf/dependency-bindings/" + "a".repeat(24) + "/read-" + "b".repeat(64) + ".json";
            var disabledRead = Map.<String, String>ofEntries(
                Map.entry("EnableReadQueries", "false"),
                Map.entry("ReadHandler", ""),
                Map.entry("ReadQueryInvokerRoleArn", ""),
                Map.entry("QueryParameterArn", ""),
                Map.entry("QueryParameterVersion", ""),
                Map.entry("ReadDependencyBindingsJson", ""),
                Map.entry("ReadDependencyBindingsS3Uri", ""),
                Map.entry("ReadDependencyBindingsS3VersionId", ""),
                Map.entry("ReadDependencyBindingsDigest", ""),
                Map.entry("ReadDependencyParameterArnsCsv", ""),
                Map.entry("ReadDependencyManagedPolicyArnsCsv", ""),
                Map.entry("CoordinatorInvokerRoleArn", "arn:aws:iam::1:role/coord"),
                Map.entry("WorkerParameterArn", "arn:aws:ssm:us-east-2:1:parameter/w"),
                Map.entry("AppConfigParameterArn", "arn:aws:ssm:us-east-2:1:parameter/ac"),
                Map.entry("AppSecretsParameterArn", "arn:aws:ssm:us-east-2:1:parameter/as"),
                Map.entry("ConnectorParameterArn", "arn:aws:ssm:us-east-2:1:parameter/c"));
            assertTrue(evalBool(readRuleAssert, disabledRead, conditions));
            assertTrue(evalBool(readDepsAssert, disabledRead, conditions));

            // Passing ReadQueryInvokerRoleArn when disabled fails CompleteReadQuerySource
            var disabledLeak = new java.util.HashMap<>(disabledRead);
            disabledLeak.put("ReadQueryInvokerRoleArn", "arn:aws:iam::1:role/read");
            assertFalse(evalBool(readRuleAssert, disabledLeak, conditions));

            // Enabled read-query with distinct ARNs and IAM_GRANT managed policy succeeds
            var enabledRead = new java.util.HashMap<>(disabledRead);
            enabledRead.put("EnableReadQueries", "true");
            enabledRead.put("ReadQueryInvokerRoleArn", "arn:aws:iam::1:role/read-invoker");
            enabledRead.put("QueryParameterArn", "arn:aws:ssm:us-east-2:1:parameter/q");
            enabledRead.put("QueryParameterVersion", "1");
            enabledRead.put("ReadDependencyBindingsS3Uri", readUri);
            enabledRead.put("ReadDependencyBindingsS3VersionId", "ver-1");
            enabledRead.put("ReadDependencyBindingsDigest", "sha256:abc");
            enabledRead.put("ReadDependencyManagedPolicyArnsCsv", "arn:aws:iam::1:policy/ro");
            assertTrue(evalBool(readRuleAssert, enabledRead, conditions));
            assertTrue(evalBool(readDepsAssert, enabledRead, conditions));

            // VersionId == 'null' fails CompleteReadDependencyBindingsSource
            var nullVer = new java.util.HashMap<>(enabledRead);
            nullVer.put("ReadDependencyBindingsS3VersionId", "null");
            assertFalse(evalBool(readDepsAssert, nullVer, conditions));

            // Reusing CoordinatorInvokerRoleArn or AppSecretsParameterArn fails CompleteReadQuerySource
            var dupInvoker = new java.util.HashMap<>(enabledRead);
            dupInvoker.put("ReadQueryInvokerRoleArn", "arn:aws:iam::1:role/coord");
            assertFalse(evalBool(readRuleAssert, dupInvoker, conditions));
            var dupSecret = new java.util.HashMap<>(enabledRead);
            dupSecret.put("QueryParameterArn", "arn:aws:ssm:us-east-2:1:parameter/as");
            assertFalse(evalBool(readRuleAssert, dupSecret, conditions));

            // PureFunctionZeroSecretsWithoutConnector rejects S3 URI/version/digest and param versions
            var pureOk = Map.<String, String>of(
                "AppConfigParameterArn", "", "AppConfigParameterVersion", "",
                "AppSecretsParameterArn", "", "AppSecretsParameterVersion", "",
                "DependencyBindingsJson", "", "DependencyBindingsS3Uri", "",
                "DependencyBindingsS3VersionId", "", "DependencyBindingsDigest", "",
                "DependencyParameterArnsCsv", "", "DependencyManagedPolicyArnsCsv", "");
            assertTrue(evalBool(pureAssert, pureOk, conditions));
            for (String leakKey : Set.of("AppConfigParameterVersion", "AppSecretsParameterVersion",
                "DependencyBindingsS3Uri", "DependencyBindingsS3VersionId", "DependencyBindingsDigest")) {
                var leak = new java.util.HashMap<>(pureOk);
                leak.put(leakKey, "x");
                assertFalse(evalBool(pureAssert, leak, conditions), "Expected pure rule to reject " + leakKey);
            }

            // ConnectorHostDisabledOmitsParams & ConnectorHostRequiresCompleteConfig
            assertTrue(evalBool(connDisabledAssert, Map.of("ConnectorParameterArn", "", "ConnectorParameterVersion", ""), conditions));
            assertFalse(evalBool(connDisabledAssert, Map.of("ConnectorParameterArn", "arn:x", "ConnectorParameterVersion", ""), conditions));
            var connOk = Map.of(
                "ConnectorParameterArn", "arn:aws:ssm:us-east-2:1:parameter/conn",
                "ConnectorParameterVersion", "1",
                "WorkerParameterArn", "arn:aws:ssm:us-east-2:1:parameter/w",
                "AppConfigParameterArn", "arn:aws:ssm:us-east-2:1:parameter/ac",
                "AppSecretsParameterArn", "arn:aws:ssm:us-east-2:1:parameter/as");
            assertTrue(evalBool(connEnabledAssert, connOk, conditions));
            var connDupSecret = new java.util.HashMap<>(connOk);
            connDupSecret.put("ConnectorParameterArn", "arn:aws:ssm:us-east-2:1:parameter/as");
            assertFalse(evalBool(connEnabledAssert, connDupSecret, conditions));
        }
    }

    @Test
    void workerOpensJavaLangOnlyOnJava25() throws Exception {
        try (var input = getClass().getResourceAsStream("/aws-durable-pinned-worker.yaml")) {
            assertNotNull(input);
            var root = new org.yaml.snakeyaml.Yaml().compose(
                new java.io.InputStreamReader(input, java.nio.charset.StandardCharsets.UTF_8));
            var conditions = assertInstanceOf(org.yaml.snakeyaml.nodes.MappingNode.class, navigate(root, "Conditions"));
            assertTrue(evalCondition("IsJava25", Map.of("WorkerRuntime", "java25"), conditions));
            assertFalse(evalCondition("IsJava25", Map.of("WorkerRuntime", "java21"), conditions));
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
            assertEquals(56, parameters.getValue().size());

            var conditions = assertInstanceOf(org.yaml.snakeyaml.nodes.MappingNode.class, navigate(root, "Conditions"));
            assertTrue(evalCondition("IsJavaSnapStartRuntime", Map.of("WorkerRuntime", "java21"), conditions));
            assertTrue(evalCondition("IsJavaSnapStartRuntime", Map.of("WorkerRuntime", "java25"), conditions));
            assertFalse(evalCondition("IsJavaSnapStartRuntime", Map.of("WorkerRuntime", "nodejs22.x"), conditions));
            assertFalse(evalCondition("IsJavaSnapStartRuntime", Map.of("WorkerRuntime", "python3.13"), conditions));
            assertFalse(evalCondition("IsJavaSnapStartRuntime", Map.of("WorkerRuntime", "provided.al2023"), conditions));
            assertTrue(evalCondition("IsNodejs22Runtime", Map.of("WorkerRuntime", "nodejs22.x"), conditions));
            assertFalse(evalCondition("IsNodejs22Runtime", Map.of("WorkerRuntime", "python3.13"), conditions));
            assertFalse(evalCondition("IsNodejs22Runtime", Map.of("WorkerRuntime", "java25"), conditions));
            assertTrue(evalCondition("IsPython313Runtime", Map.of("WorkerRuntime", "python3.13"), conditions));
            assertFalse(evalCondition("IsPython313Runtime", Map.of("WorkerRuntime", "nodejs22.x"), conditions));
            assertFalse(evalCondition("IsPython313Runtime", Map.of("WorkerRuntime", "java25"), conditions));
            assertTrue(evalCondition("IsPolyglotRuntime", Map.of("WorkerRuntime", "nodejs22.x"), conditions));
            assertTrue(evalCondition("IsPolyglotRuntime", Map.of("WorkerRuntime", "python3.13"), conditions));
            assertFalse(evalCondition("IsPolyglotRuntime", Map.of("WorkerRuntime", "java21"), conditions));
            assertFalse(evalCondition("IsPolyglotRuntime", Map.of("WorkerRuntime", "java25"), conditions));
            assertTrue(evalCondition("DeployConnectorHost",
                Map.of("WorkerRuntime", "python3.13", "EnableConnectorHost", "true"), conditions));
            assertTrue(evalCondition("DeployConnectorHost",
                Map.of("WorkerRuntime", "nodejs22.x", "EnableConnectorHost", "true"), conditions));
            assertFalse(evalCondition("DeployConnectorHost",
                Map.of("WorkerRuntime", "java25", "EnableConnectorHost", "true"), conditions));
            for (String polyRuntime : Set.of("nodejs22.x", "python3.13")) {
                assertFalse(evalCondition("JavaGetsDependencyManagedPolicies",
                    Map.of("WorkerRuntime", polyRuntime, "DependencyManagedPolicyArnsCsv", "arn:aws:iam::1:policy/p"), conditions));
                assertFalse(evalCondition("JavaGetsAppRuntimeParameters",
                    Map.of("WorkerRuntime", polyRuntime, "AppSecretsParameterArn", "arn:aws:ssm:us-east-2:1:parameter/s"), conditions));
                assertFalse(evalCondition("JavaGetsDependencyBindingsS3",
                    Map.of("WorkerRuntime", polyRuntime, "DependencyBindingsS3Uri", "s3://b/k"), conditions));
            }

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

    @Test
    void pinnedWorkerStaysUnderCloudFormationInlineLimitAndIsolatesPolyglotAndReadRoles() throws Exception {
        byte[] raw;
        try (var input = getClass().getResourceAsStream("/aws-durable-pinned-worker.yaml")) {
            assertNotNull(input);
            raw = input.readAllBytes();
        }
        assertTrue(raw.length < 51_200, "aws-durable-pinned-worker.yaml must stay under 51,200B inline CFN limit; was " + raw.length);
        String text = new String(raw, java.nio.charset.StandardCharsets.UTF_8);
        assertTrue(text.contains("AllowedValues: [java21, java25, nodejs22.x, python3.13]"));
        assertTrue(text.contains("AllowedValues: [tpf-rest-worker-v1, tpf-polyglot-host-v1]"));
        assertTrue(text.contains("ConnectorRole:"));
        assertTrue(text.contains("ConnectorFunction:"));
        assertTrue(text.contains("ReadRole:"));
        assertTrue(text.contains("ReadFunction:"));
        assertFalse(text.contains("ReadQueryRole:"));
        assertFalse(text.contains("ReadQueryFunction:"));
        assertTrue(text.contains("${AWS::StackName}-fn"));
        assertTrue(text.contains("${AWS::StackName}-conn"));
        assertTrue(text.contains("${AWS::StackName}-read"));
        assertTrue(text.contains("index.handler"));
        assertTrue(text.contains("connector.handler"));
        assertTrue(text.contains("read.handler"));
        // Exactly 2 occurrences of ${AWS::StackName}-read (ReadLogs + ReadFunction)
        assertEquals(2, text.split("\\$\\{AWS::StackName\\}-read", -1).length - 1);

        try (var input = getClass().getResourceAsStream("/aws-durable-pinned-worker.yaml")) {
            var root = new org.yaml.snakeyaml.Yaml().compose(
                new java.io.InputStreamReader(input, java.nio.charset.StandardCharsets.UTF_8));
            var resources = assertInstanceOf(org.yaml.snakeyaml.nodes.MappingNode.class, navigate(root, "Resources"));
            for (String r : Set.of("ReadLogs", "ReadRole", "ReadFunction", "ReadVersion", "ReadAlias",
                "ReadUrl", "ReadQueryUrlPermission", "ReadQueryInvokePermission")) {
                assertNotNull(findValue(resources, r), "Missing unified ADR 0013 resource: " + r);
            }
            var readOutputs = assertInstanceOf(org.yaml.snakeyaml.nodes.MappingNode.class, navigate(root, "Outputs"));
            for (String o : Set.of("ReadVersionArn", "ReadAliasArn", "ReadOrigin", "ReadRoleArn")) {
                assertNotNull(findValue(readOutputs, o), "Missing unified ADR 0013 output: " + o);
            }
            // All 7 restored Java ReadFunction env vars present
            var readEnv = assertInstanceOf(org.yaml.snakeyaml.nodes.MappingNode.class,
                navigate(root, "Resources", "ReadFunction", "Properties", "Environment", "Variables"));
            for (String v : Set.of(
                "PIPELINE_ORCHESTRATOR_STATE_PROVIDER",
                "PIPELINE_ORCHESTRATOR_RELEASES_REGISTRY_PROVIDER",
                "PIPELINE_ORCHESTRATOR_RELEASES_STORAGE_PROVIDER",
                "PIPELINE_ORCHESTRATOR_WORKER_ARTIFACT_ID",
                "PIPELINE_ORCHESTRATOR_WORKER_ARTIFACT_DIGEST",
                "PIPELINE_ORCHESTRATOR_PROCESS_LOOPS_DISABLED",
                "TPF_AWS_DURABLE_REST_SIGNING_REGION",
                "PIPELINE_HOST_READ_ONLY",
                "PIPELINE_HOST_READ_QUERY_GUARD_ENABLED")) {
                assertNotNull(findValue(readEnv, v), "Missing ReadFunction env var: " + v);
            }
            var guardExpr = findValue(readEnv, "PIPELINE_HOST_READ_QUERY_GUARD_ENABLED");
            assertEquals("!If", guardExpr.getTag().getValue());
            var guardBranch = assertInstanceOf(org.yaml.snakeyaml.nodes.SequenceNode.class, guardExpr).getValue();
            assertEquals("IsPolyglotRuntime", assertInstanceOf(org.yaml.snakeyaml.nodes.ScalarNode.class, guardBranch.get(0)).getValue());
            assertEquals("true", assertInstanceOf(org.yaml.snakeyaml.nodes.ScalarNode.class, guardBranch.get(1)).getValue());
            assertEquals("AWS::NoValue", assertInstanceOf(org.yaml.snakeyaml.nodes.ScalarNode.class, guardBranch.get(2)).getValue());
            // ConnectorFunction runtime must parameterize WorkerRuntime (never hardcode nodejs22.x).
            var connRuntime = navigate(root, "Resources", "ConnectorFunction", "Properties", "Runtime");
            assertEquals("!Ref", connRuntime.getTag().getValue());
            assertEquals("WorkerRuntime", assertInstanceOf(org.yaml.snakeyaml.nodes.ScalarNode.class, connRuntime).getValue());
            // ReadFunction SnapStart on Java only, default handler read.handler on polyglot runtimes
            var readSnapStart = navigate(root, "Resources", "ReadFunction", "Properties", "SnapStart");
            assertEquals("!If", readSnapStart.getTag().getValue());
            var readHandler = navigate(root, "Resources", "ReadFunction", "Properties", "Handler");
            assertEquals("HasCustomReadHandler",
                assertInstanceOf(org.yaml.snakeyaml.nodes.ScalarNode.class,
                    ((org.yaml.snakeyaml.nodes.SequenceNode) readHandler).getValue().get(0)).getValue());
            var readHandlerInner = ((org.yaml.snakeyaml.nodes.SequenceNode)
                ((org.yaml.snakeyaml.nodes.SequenceNode) readHandler).getValue().get(2)).getValue();
            assertEquals("IsPolyglotRuntime",
                assertInstanceOf(org.yaml.snakeyaml.nodes.ScalarNode.class, readHandlerInner.get(0)).getValue());
            assertEquals("read.handler",
                assertInstanceOf(org.yaml.snakeyaml.nodes.ScalarNode.class, readHandlerInner.get(1)).getValue());
        }

        // ReadRole explicit Deny ssm:* boundary & separate manifest policy names
        String readRoleYaml = text.substring(text.indexOf("  ReadRole:"), text.indexOf("  ReadFunction:"));
        assertFalse(readRoleYaml.contains("WorkerParameterArn"));
        assertFalse(readRoleYaml.contains("ConnectorParameterArn"));
        assertFalse(readRoleYaml.contains("AppSecretsParameterArn"));
        assertTrue(readRoleYaml.contains("Effect: Deny"));
        assertTrue(readRoleYaml.contains("Action: 'ssm:*'"));
        for (String deniedPrefix : Set.of(
            "/tpf/worker-signing/*",
            "/tpf/deps/*/*/*/persistence_runtime/*",
            "/tpf/deps/*/*/*/app_rw/*",
            "/tpf/deps/*/*/*/schema_migrator/*",
            "/tpf/app-secrets/*",
            "/tpf/partners/*",
            "/tpf/resume/*")) {
            assertTrue(readRoleYaml.contains(deniedPrefix), "Missing ReadRole Deny prefix: " + deniedPrefix);
        }
        assertTrue(readRoleYaml.contains("PolicyName: read-query-dependency-bindings-manifest"));
        assertTrue(readRoleYaml.contains("ReadDependencyManagedPolicyArnsCsv"));
        String connectorRoleYaml = text.substring(text.indexOf("  ConnectorRole:"), text.indexOf("  ConnectorFunction:"));
        assertTrue(connectorRoleYaml.contains("PolicyName: worker-dependency-bindings-manifest"));
        assertTrue(connectorRoleYaml.contains("Effect: Deny"));
        assertTrue(connectorRoleYaml.contains("Action: 'ssm:*'"));
        for (String deniedPrefix : Set.of("/tpf/query-signing/*", "/tpf/partners/*", "/tpf/resume/*", "/tpf/deps/*/*/*/schema_migrator/*")) {
            assertTrue(connectorRoleYaml.contains(deniedPrefix), "Missing ConnectorRole Deny prefix: " + deniedPrefix);
        }
        assertEquals(1, connectorRoleYaml.split("WorkerParameterArn", -1).length - 1,
            "WorkerParameterArn must appear exactly once on ConnectorRole (only in the Deny statement)");
        assertTrue(connectorRoleYaml.contains("Effect: Deny\n                  Action: 'ssm:*'\n                  Resource: !Ref WorkerParameterArn"),
            "WorkerParameterArn on ConnectorRole must appear strictly inside an Effect: Deny statement");
        assertFalse(connectorRoleYaml.contains("/tpf/worker-signing/*"),
            "ConnectorRole must NOT wildcard-deny /tpf/worker-signing/* because ConnectorParameterArn lives there");
        try (var input = getClass().getResourceAsStream("/aws-durable-pinned-worker.yaml")) {
            var root = new org.yaml.snakeyaml.Yaml().compose(
                new java.io.InputStreamReader(input, java.nio.charset.StandardCharsets.UTF_8));
            var parameters = assertInstanceOf(org.yaml.snakeyaml.nodes.MappingNode.class, navigate(root, "Parameters"));
            for (String handlerParam : Set.of("WorkerHandler", "ConnectorHandler", "ReadHandler")) {
                var pattern = findValue(
                    assertInstanceOf(org.yaml.snakeyaml.nodes.MappingNode.class, findValue(parameters, handlerParam)),
                    "AllowedPattern");
                assertEquals("^$|^[A-Za-z0-9_./:-]{1,128}$",
                    assertInstanceOf(org.yaml.snakeyaml.nodes.ScalarNode.class, pattern).getValue(),
                    "Missing safe AllowedPattern on " + handlerParam);
            }
            var workerMaxLog = assertInstanceOf(org.yaml.snakeyaml.nodes.MappingNode.class,
                findValue(parameters, "WorkerMaxLogBytesPerInvoke"));
            assertEquals("1", assertInstanceOf(org.yaml.snakeyaml.nodes.ScalarNode.class,
                findValue(workerMaxLog, "MinValue")).getValue());
            assertEquals("65536", assertInstanceOf(org.yaml.snakeyaml.nodes.ScalarNode.class,
                findValue(workerMaxLog, "MaxValue")).getValue());

            var workerEnv = assertInstanceOf(org.yaml.snakeyaml.nodes.MappingNode.class,
                navigate(root, "Resources", "WorkerFunction", "Properties", "Environment", "Variables"));
            var bindingsJsonIf = assertInstanceOf(org.yaml.snakeyaml.nodes.SequenceNode.class,
                findValue(workerEnv, "TPF_DEPENDENCY_BINDINGS_JSON"));
            assertEquals("!If", findValue(workerEnv, "TPF_DEPENDENCY_BINDINGS_JSON").getTag().getValue());
            assertEquals("IsJavaSnapStartRuntime",
                assertInstanceOf(org.yaml.snakeyaml.nodes.ScalarNode.class, bindingsJsonIf.getValue().get(0)).getValue(),
                "TPF_DEPENDENCY_BINDINGS_JSON must be gated on IsJavaSnapStartRuntime so IAM_GRANT-only Java workers keep bindings");
            var innerIf = assertInstanceOf(org.yaml.snakeyaml.nodes.SequenceNode.class, bindingsJsonIf.getValue().get(1));
            assertEquals("HasInlineDependencyBindings",
                assertInstanceOf(org.yaml.snakeyaml.nodes.ScalarNode.class, innerIf.getValue().get(0)).getValue());
        }
    }

    private static Map<String, String> params(
        String json, String s3Uri, String s3VersionId, String digest,
        String paramCsv, String policyCsv, String appConfigArn, String appSecretsArn) {
        return Map.of(
            "DependencyBindingsJson", json,
            "DependencyBindingsS3Uri", s3Uri,
            "DependencyBindingsS3VersionId", s3VersionId,
            "DependencyBindingsDigest", digest,
            "DependencyParameterArnsCsv", paramCsv,
            "DependencyManagedPolicyArnsCsv", policyCsv,
            "AppConfigParameterArn", appConfigArn,
            "AppSecretsParameterArn", appSecretsArn);
    }

    private static boolean evalCondition(
        String name, Map<String, String> paramValues, org.yaml.snakeyaml.nodes.MappingNode conditions) {
        var expr = findValue(conditions, name);
        assertNotNull(expr, "Missing condition: " + name);
        return evalBool(expr, paramValues, conditions);
    }

    private static boolean evalBool(
        org.yaml.snakeyaml.nodes.Node node,
        Map<String, String> paramValues,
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

    private static String evalStr(org.yaml.snakeyaml.nodes.Node node, Map<String, String> paramValues) {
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
