package org.pipelineframework.aws.durable;

import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.dataformat.yaml.YAMLFactory;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.yaml.snakeyaml.Yaml;
import org.yaml.snakeyaml.nodes.MappingNode;
import org.yaml.snakeyaml.nodes.Node;
import org.yaml.snakeyaml.nodes.ScalarNode;
import org.yaml.snakeyaml.nodes.SequenceNode;
import static org.junit.jupiter.api.Assertions.*;

class AwsDurableSharedRestDeploymentTest {
    @Test
    void completionBindingsExposeTheExistingNativeQueue() throws Exception {
        var shared = template("aws-durable-shared-rest.yaml");
        var queue = shared.required("Resources").required("AwaitCompletionQueue");
        assertEquals("AWS::SQS::Queue", queue.required("Type").asText());
        try (var input = getClass().getResourceAsStream("/aws-durable-shared-rest.yaml")) {
            assertNotNull(input);
            var nodes = new Yaml().compose(new InputStreamReader(input, StandardCharsets.UTF_8));
            assertIntrinsic(nodes, "!Ref", "AwaitCompletionQueue", "Outputs", "AwaitCompletionQueueUrl", "Value");
            assertIntrinsic(nodes, "!GetAtt", "AwaitCompletionQueue.Arn", "Outputs", "AwaitCompletionQueueArn", "Value");
            assertIntrinsic(nodes, "!GetAtt", "AwaitCompletionQueue.Arn", "Resources", "AwaitCompletionFunctionAwaitCompletion",
                    "Properties", "EventSourceArn");
        }
    }

    private static void assertIntrinsic(Node node, String tag, String target, String... path) {
        for (String key : path) {
            var mapping = assertInstanceOf(MappingNode.class, node);
            node = mapping.getValue().stream()
                    .filter(pair -> pair.getKeyNode() instanceof ScalarNode scalar
                            && key.equals(scalar.getValue()))
                    .findFirst().orElseThrow().getValueNode();
        }
        assertEquals(tag, node.getTag().getValue(), String.join(".", path));
        assertEquals(target, assertInstanceOf(ScalarNode.class, node).getValue());
    }

    @Test
    void sharedAndAttachmentOwnershipProduceIndependentInventories() throws Exception {
        JsonNode shared = template("aws-durable-shared-rest.yaml");
        JsonNode worker = template("aws-durable-pinned-worker.yaml");
        assertEquals("AWS::LanguageExtensions", shared.path("Transform").asText());
        assertFalse(worker.has("Transform"));
        var resources = shared.required("Resources");
        var attachment = worker.required("Resources");
        int platformResources = resources.size() - 1; // The retained-grant loop adds policies only for retained publications.
        assertTrue(resources.has("Fn::ForEach::RetainedWorkerTargetReadPolicies"));
        assertEquals(Map.of("platform", 60, "expense", 60 + attachment.size(), "both", 60 + 2 * attachment.size(), "retained", 60 + 3 * attachment.size()),
            Map.of("platform", platformResources, "expense", platformResources + attachment.size(),
                "both", platformResources + 2 * attachment.size(),
                "retained", platformResources + 3 * attachment.size()));
        assertTrue(resources.has("ForeignDispatchIntentTable"));
        assertEquals("${AWS::StackName}-foreign-dispatch-intent",
            resources.path("ForeignDispatchIntentTable").path("Properties").path("TableName").asText());
        assertTrue(shared.path("Outputs").has("ForeignDispatchIntentTableName"));
        assertTrue(shared.path("Outputs").has("ForeignDispatchIntentTableArn"));
        assertEquals("ForeignDispatchIntentTable",
            resources.path("WorkFunction").path("Properties").path("Environment").path("Variables")
                .path("TPF_AWS_DURABLE_FOREIGN_DISPATCH_INTENT_TABLE").asText());
        assertFalse(resources.has("TransitionWorkerFunction"));
        assertFalse(resources.has("TransitionRequestQueue"));
        assertFalse(shared.path("Parameters").has("PipelineId"));
        assertFalse(shared.path("Parameters").has("ReleaseVersion"));
        assertEquals("AWS_IAM", resources.path("LifecycleUrl").path("Properties").path("AuthType").asText());
        assertEquals("true", resources.path("LifecycleFunction").path("Properties").path("Environment")
            .path("Variables").path("TPF_AWS_DURABLE_REST_LIFECYCLE_ONLY").asText());
        assertFalse(resources.path("CoordinationRole").toString().contains("lambda:UpdateAlias"));
        assertFalse(attachment.path("WorkerRole").toString().contains("dynamodb:"));
        assertFalse(attachment.path("WorkerRole").toString().contains("lambda:UpdateAlias"));
    }

    @Test
    void refreshableWorkerReadsUseSeparateAwsAuthorizationScopes() throws Exception {
        var role = template("aws-durable-shared-rest.yaml").path("Resources").path("CoordinationRole");
        var statements = role.path("Properties").path("Policies").findValues("Statement");
        var refreshableStatements = statements.stream().flatMap(JsonNode::valueStream)
            .filter(JsonNode::isArray)
            .filter(branch -> "RefreshableTargets".equals(branch.path(0).asText()))
            .map(branch -> branch.path(1)).toList();

        var getAliasResources = refreshableStatements.stream()
            .filter(statement -> "lambda:GetAlias".equals(statement.path("Action").asText()))
            .findFirst().orElseThrow().path("Resource");
        assertEquals(
            java.util.List.of(
                "arn:${AWS::Partition}:lambda:${AWS::Region}:${AWS::AccountId}:function:${WorkerFunctionNamePrefix}*-worker",
                "arn:${AWS::Partition}:lambda:${AWS::Region}:${AWS::AccountId}:function:${WorkerFunctionNamePrefix}*-fn",
                "arn:${AWS::Partition}:lambda:${AWS::Region}:${AWS::AccountId}:function:${WorkerFunctionNamePrefix}*-conn"),
            java.util.stream.StreamSupport.stream(getAliasResources.spliterator(), false).map(JsonNode::asText).toList());
        assertEquals(
            java.util.List.of("arn:${AWS::Partition}:lambda:${AWS::Region}:${AWS::AccountId}:function:${WorkerFunctionNamePrefix}*:release"),
            refreshableStatements.stream().filter(statement -> "lambda:GetFunctionUrlConfig".equals(statement.path("Action").asText()))
                .map(statement -> statement.path("Resource").asText()).toList());
    }

    @Test
    void sharedRestTemplateBoundsSqsConcurrencyExposesDlqOutputsAndWiresTenantQuotas() throws Exception {
        var shared = template("aws-durable-shared-rest.yaml");
        var params = shared.required("Parameters");
        assertEquals(10, params.required("WorkMaxConcurrency").required("Default").asInt());
        assertEquals(2, params.required("WorkMaxConcurrency").required("MinValue").asInt());
        assertEquals(5, params.required("AwaitCompletionMaxConcurrency").required("Default").asInt());
        assertEquals(2, params.required("DueWorkMaxConcurrency").required("Default").asInt());
        assertEquals(0, params.required("MaxInFlightTransitionsPerTenant").required("Default").asInt());
        assertEquals("false", params.required("DistributedTransitionAdmission").required("Default").asText());
        assertEquals(1536, params.required("CoordinatorMemorySize").required("Default").asInt());
        assertEquals(1536, params.required("WorkMemorySize").required("Default").asInt());
        assertEquals(1024, params.required("DriverMemorySize").required("Default").asInt());
        assertEquals(512, params.required("IngressMemorySize").required("Default").asInt());
        assertEquals(120, params.required("CoordinatorTimeoutSeconds").required("Default").asInt());
        assertEquals(30, params.required("ActionTimeoutSeconds").required("Default").asInt());
        assertEquals(30, params.required("LogRetentionDays").required("Default").asInt());
        assertEquals(65536, params.required("MaxTransitionPayloadBytes").required("Default").asInt());
        assertEquals("SYNC_REST", params.required("WorkerDispatchMode").required("Default").asText());
        assertEquals("arm64", params.required("LambdaArchitecture").required("Default").asText());
        assertEquals("java25", params.required("LambdaRuntime").required("Default").asText());
        assertTrue(params.has("TenantUsageTable"));

        try (var input = getClass().getResourceAsStream("/aws-durable-shared-rest.yaml")) {
            assertNotNull(input);
            var nodes = new Yaml().compose(new InputStreamReader(input, StandardCharsets.UTF_8));
            assertIntrinsic(nodes, "!Ref", "WorkMaxConcurrency",
                "Resources", "WorkFunctionWork", "Properties", "ScalingConfig", "MaximumConcurrency");
            assertIntrinsic(nodes, "!Ref", "AwaitCompletionMaxConcurrency",
                "Resources", "AwaitCompletionFunctionAwaitCompletion", "Properties", "ScalingConfig", "MaximumConcurrency");
            assertIntrinsic(nodes, "!Ref", "DueWorkMaxConcurrency",
                "Resources", "DueWorkFunctionTick", "Properties", "ScalingConfig", "MaximumConcurrency");
            assertIntrinsic(nodes, "!Ref", "MaxInFlightTransitionsPerTenant",
                "Resources", "WorkFunction", "Properties", "Environment", "Variables",
                "PIPELINE_ORCHESTRATOR_QUOTAS_MAX_IN_FLIGHT_TRANSITIONS_PER_TENANT");
            assertIntrinsic(nodes, "!Ref", "DistributedTransitionAdmission",
                "Resources", "WorkFunction", "Properties", "Environment", "Variables",
                "PIPELINE_ORCHESTRATOR_QUOTAS_DISTRIBUTED_TRANSITION_ADMISSION");
            assertEquals("PT15S", shared.required("Resources").required("WorkFunction").required("Properties")
                .required("Environment").required("Variables")
                .required("PIPELINE_ORCHESTRATOR_WORKER_SATURATED_DELAY").asText());
            assertIntrinsic(nodes, "!GetAtt", "WorkDlq.QueueName", "Outputs", "WorkDlqName", "Value");
            assertIntrinsic(nodes, "!GetAtt", "AwaitCompletionDlq.QueueName", "Outputs", "AwaitCompletionDlqName", "Value");
            assertIntrinsic(nodes, "!GetAtt", "DurableDlq.QueueName", "Outputs", "DurableDlqName", "Value");
            assertIntrinsic(nodes, "!GetAtt", "RepairFailureDlq.QueueName", "Outputs", "RepairFailureDlqName", "Value");
            assertIntrinsic(nodes, "!GetAtt", "StreamFailureDlq.QueueName", "Outputs", "StreamFailureDlqName", "Value");
            assertIntrinsic(nodes, "!Ref", "CommandEffectTable", "Resources", "LifecycleFunction", "Properties",
                "Environment", "Variables", "TPF_AWS_DURABLE_COMMAND_EFFECT_TABLE");
            assertIntrinsic(nodes, "!Ref", "CommandEffectTable", "Outputs", "CommandEffectTableName", "Value");
            assertIntrinsic(nodes, "!GetAtt", "CommandEffectTable.Arn", "Outputs", "CommandEffectTableArn", "Value");
            assertIntrinsic(nodes, "!Sub", "${AWS::StackName}-command-effects", "Resources", "CommandEffectTable",
                "Properties", "TableName");
        }
    }

    @Test
    void sharedRestProvisionsOnDemandCommandEffectTableOnlyForCoordinator() throws Exception {
        var shared = template("aws-durable-shared-rest.yaml");
        var worker = template("aws-durable-pinned-worker.yaml");
        var table = shared.required("Resources").required("CommandEffectTable");
        assertEquals("AWS::DynamoDB::Table", table.required("Type").asText());
        assertEquals("Retain", table.required("DeletionPolicy").asText());
        assertEquals("Retain", table.required("UpdateReplacePolicy").asText());
        var props = table.required("Properties");
        assertEquals("PAY_PER_REQUEST", props.required("BillingMode").asText());
        assertTrue(props.required("SSESpecification").required("SSEEnabled").asBoolean());
        assertTrue(props.required("DeletionProtectionEnabled").asBoolean());
        assertTrue(props.required("PointInTimeRecoverySpecification").required("PointInTimeRecoveryEnabled").asBoolean());
        assertEquals("command_key", props.required("KeySchema").get(0).required("AttributeName").asText());
        assertEquals("HASH", props.required("KeySchema").get(0).required("KeyType").asText());
        assertEquals("revision", props.required("KeySchema").get(1).required("AttributeName").asText());
        assertEquals("RANGE", props.required("KeySchema").get(1).required("KeyType").asText());
        assertEquals("S", props.required("AttributeDefinitions").get(0).required("AttributeType").asText());
        assertEquals("N", props.required("AttributeDefinitions").get(1).required("AttributeType").asText());

        var statements = shared.required("Resources").required("CoordinationRole")
            .path("Properties").path("Policies").get(0).path("PolicyDocument").required("Statement");
        var commandEffectStatements = new java.util.ArrayList<JsonNode>();
        statements.forEach(stmt -> {
            JsonNode resource = stmt.path("Resource");
            if (resource.isString() && "CommandEffectTable.Arn".equals(resource.asString())) {
                commandEffectStatements.add(stmt);
            }
        });
        assertEquals(1, commandEffectStatements.size(), "CoordinationRole must grant least-privilege CommandEffectTable access");
        var actions = new java.util.HashSet<String>();
        commandEffectStatements.getFirst().required("Action").forEach(a -> actions.add(a.asText()));
        assertEquals(java.util.Set.of("dynamodb:PutItem", "dynamodb:Query"), actions);

        // Verify the IAM Resource carries the real CloudFormation !GetAtt intrinsic tag (not a bare string).
        try (var input = getClass().getResourceAsStream("/aws-durable-shared-rest.yaml")) {
            assertNotNull(input);
            var nodes = new Yaml().compose(new InputStreamReader(input, StandardCharsets.UTF_8));
            Node policies = navigate(nodes, "Resources", "CoordinationRole", "Properties", "Policies");
            var matchedCommandResources = new java.util.ArrayList<Node>();
            for (Node policy : assertInstanceOf(SequenceNode.class, policies).getValue()) {
                Node stmts = navigate(policy, "PolicyDocument", "Statement");
                for (Node stmt : assertInstanceOf(SequenceNode.class, stmts).getValue()) {
                    if (!(stmt instanceof MappingNode stmtMap)) continue;
                    Node actionNode = findValue(stmtMap, "Action");
                    boolean hasPutItem = actionNode instanceof SequenceNode seq && seq.getValue().stream()
                        .anyMatch(item -> item instanceof ScalarNode s && "dynamodb:PutItem".equals(s.getValue()));
                    Node resourceNode = findValue(stmtMap, "Resource");
                    if (hasPutItem && resourceNode instanceof ScalarNode s && "CommandEffectTable.Arn".equals(s.getValue())) {
                        matchedCommandResources.add(resourceNode);
                    }
                }
            }
            assertEquals(1, matchedCommandResources.size(), "Expected exactly one CommandEffectTable IAM statement");
            assertEquals("!GetAtt", matchedCommandResources.getFirst().getTag().getValue());
            assertEquals("CommandEffectTable.Arn", assertInstanceOf(ScalarNode.class, matchedCommandResources.getFirst()).getValue());
        }

        assertFalse(worker.toString().contains("dynamodb:"),
            "Pinned customer worker template must remain completely free of DynamoDB IAM");
    }

    @Test
    void everyLambdaFunctionOpensJavaLangOnlyOnJava25() throws Exception {
        try (var input = getClass().getResourceAsStream("/aws-durable-shared-rest.yaml")) {
            assertNotNull(input);
            var root = new Yaml().compose(new InputStreamReader(input, StandardCharsets.UTF_8));
            var isJava25 = navigate(root, "Conditions", "IsJava25");
            assertEquals("!Equals", isJava25.getTag().getValue());
            var eqArgs = assertInstanceOf(SequenceNode.class, isJava25).getValue();
            assertEquals("LambdaRuntime", assertInstanceOf(ScalarNode.class, eqArgs.get(0)).getValue());
            assertEquals("java25", assertInstanceOf(ScalarNode.class, eqArgs.get(1)).getValue());

            var resources = assertInstanceOf(MappingNode.class, navigate(root, "Resources"));
            int functionCount = 0;
            for (var entry : resources.getValue()) {
                if (!(entry.getValueNode() instanceof MappingNode resource)) continue;
                var type = findValue(resource, "Type");
                if (!(type instanceof ScalarNode s && "AWS::Lambda::Function".equals(s.getValue()))) continue;
                functionCount++;
                String name = assertInstanceOf(ScalarNode.class, entry.getKeyNode()).getValue();
                var javaToolOptions = navigate(resource, "Properties", "Environment", "Variables", "JAVA_TOOL_OPTIONS");
                assertEquals("!If", javaToolOptions.getTag().getValue(), name);
                var branch = assertInstanceOf(SequenceNode.class, javaToolOptions).getValue();
                assertEquals("IsJava25", assertInstanceOf(ScalarNode.class, branch.get(0)).getValue(), name);
                assertEquals("--add-opens=java.base/java.lang=ALL-UNNAMED",
                    assertInstanceOf(ScalarNode.class, branch.get(1)).getValue(), name);
                assertEquals("!Ref", branch.get(2).getTag().getValue(), name);
                assertEquals("AWS::NoValue", assertInstanceOf(ScalarNode.class, branch.get(2)).getValue(), name);
            }
            assertEquals(10, functionCount);
        }
    }

    @Test
    void everyLambdaFunctionEnablesSnapStartOnPublishedVersionsWithoutNewParameters() throws Exception {
        try (var input = getClass().getResourceAsStream("/aws-durable-shared-rest.yaml")) {
            assertNotNull(input);
            var root = new Yaml().compose(new InputStreamReader(input, StandardCharsets.UTF_8));
            var parameters = assertInstanceOf(MappingNode.class, navigate(root, "Parameters"));
            assertFalse(parameters.getValue().stream().anyMatch(pair ->
                pair.getKeyNode() instanceof ScalarNode scalar
                    && scalar.getValue().toLowerCase(java.util.Locale.ROOT).contains("snapstart")),
                "Must not add new SnapStart CloudFormation Parameters");

            var isSnapStart = navigate(root, "Conditions", "IsJavaSnapStartRuntime");
            assertEquals("!Or", isSnapStart.getTag().getValue());
            var orArgs = assertInstanceOf(SequenceNode.class, isSnapStart).getValue();
            assertEquals(2, orArgs.size());
            var expectedRuntimes = java.util.List.of("java21", "java25");
            for (int i = 0; i < expectedRuntimes.size(); i++) {
                var equalsNode = orArgs.get(i);
                assertEquals("!Equals", equalsNode.getTag().getValue());
                var eqArgs = assertInstanceOf(SequenceNode.class, equalsNode).getValue();
                assertEquals(2, eqArgs.size());
                assertEquals("!Ref", eqArgs.get(0).getTag().getValue());
                assertEquals("LambdaRuntime", assertInstanceOf(ScalarNode.class, eqArgs.get(0)).getValue());
                assertEquals(expectedRuntimes.get(i), assertInstanceOf(ScalarNode.class, eqArgs.get(1)).getValue());
            }

            var resources = assertInstanceOf(MappingNode.class, navigate(root, "Resources"));
            int functionCount = 0;
            for (var entry : resources.getValue()) {
                if (!(entry.getValueNode() instanceof MappingNode resource)) continue;
                var type = findValue(resource, "Type");
                if (!(type instanceof ScalarNode s && "AWS::Lambda::Function".equals(s.getValue()))) continue;
                functionCount++;
                String name = assertInstanceOf(ScalarNode.class, entry.getKeyNode()).getValue();
                var snapStart = navigate(resource, "Properties", "SnapStart");
                assertEquals("!If", snapStart.getTag().getValue(), name);
                var branch = assertInstanceOf(SequenceNode.class, snapStart).getValue();
                assertEquals("IsJavaSnapStartRuntime", assertInstanceOf(ScalarNode.class, branch.get(0)).getValue(), name);
                var enabled = assertInstanceOf(MappingNode.class, branch.get(1));
                assertEquals("PublishedVersions",
                    assertInstanceOf(ScalarNode.class, findValue(enabled, "ApplyOn")).getValue(), name);
                assertEquals("!Ref", branch.get(2).getTag().getValue(), name);
                assertEquals("AWS::NoValue", assertInstanceOf(ScalarNode.class, branch.get(2)).getValue(), name);
            }
            assertEquals(10, functionCount);

            // Confirm aliases and version-qualified triggers continue targeting published versions (never $LATEST).
            assertIntrinsic(root, "!GetAtt", "DurableVersion.Version",
                "Resources", "DurableAliasResource", "Properties", "FunctionVersion");
            assertIntrinsic(root, "!GetAtt", "LifecycleVersion.Version",
                "Resources", "LifecycleAlias", "Properties", "FunctionVersion");
            assertEquals("lifecycle", assertInstanceOf(ScalarNode.class,
                navigate(root, "Resources", "LifecycleUrl", "Properties", "Qualifier")).getValue());
        }
    }

    @Test
    void sharedRestWiresOptionalSharedCircuitTableWithLeastPrivilegeIam() throws Exception {
        JsonNode shared = template("aws-durable-shared-rest.yaml");
        JsonNode param = shared.required("Parameters").required("SharedCircuitTable");
        assertEquals("String", param.required("Type").asText());
        assertEquals("", param.required("Default").asText());
        assertTrue(shared.required("Conditions").has("HasSharedCircuitTable"));

        JsonNode statements = shared.required("Resources").required("CoordinationRole").required("Properties")
            .required("Policies").get(0).required("PolicyDocument").required("Statement");
        var matched = new java.util.ArrayList<JsonNode>();
        statements.forEach(stmt -> {
            if (stmt.isArray() && stmt.size() == 3 && "HasSharedCircuitTable".equals(stmt.get(0).asText())) {
                matched.add(stmt.get(1));
            }
        });
        assertEquals(1, matched.size(), "Expected conditional least-privilege SharedCircuitTable IAM statement");
        var actions = new java.util.HashSet<String>();
        matched.getFirst().required("Action").forEach(a -> actions.add(a.asText()));
        assertEquals(java.util.Set.of(
            "dynamodb:GetItem",
            "dynamodb:PutItem",
            "dynamodb:DeleteItem",
            "dynamodb:ConditionCheckItem"), actions);
        assertFalse(actions.contains("dynamodb:UpdateItem"));
        assertFalse(actions.contains("dynamodb:Scan"));
        assertFalse(actions.contains("dynamodb:TransactWriteItems"));
    }

    private static Node navigate(Node node, String... path) {
        Node current = node;
        for (String key : path) {
            current = findValue(assertInstanceOf(MappingNode.class, current), key);
            assertNotNull(current, "Missing YAML path key: " + key);
        }
        return current;
    }

    private static Node findValue(MappingNode mapping, String key) {
        return mapping.getValue().stream()
            .filter(pair -> pair.getKeyNode() instanceof ScalarNode scalar && key.equals(scalar.getValue()))
            .map(org.yaml.snakeyaml.nodes.NodeTuple::getValueNode)
            .findFirst()
            .orElse(null);
    }

    private static JsonNode template(String name) throws Exception {
        try (var input = AwsDurableSharedRestDeploymentTest.class.getResourceAsStream("/" + name)) {
            assertNotNull(input);
            return tools.jackson.dataformat.yaml.YAMLMapper.builder().build().readTree(input);
        }
    }
}
