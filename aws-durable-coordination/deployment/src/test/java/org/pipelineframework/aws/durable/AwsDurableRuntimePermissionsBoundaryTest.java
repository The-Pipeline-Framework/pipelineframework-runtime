package org.pipelineframework.aws.durable;

import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.dataformat.yaml.YAMLFactory;
import java.util.HashSet;
import java.util.Set;
import java.util.regex.Pattern;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class AwsDurableRuntimePermissionsBoundaryTest {
    private static final Set<String> ROLES = Set.of(
        "DueWorkRole", "DurableRole", "IngressRole", "ActionRole", "HttpRole", "WorkerRole", "WakeupRole");

    private JsonNode template() throws Exception {
        try (var input = getClass().getResourceAsStream("/aws-durable-queue-async.yaml")) {
            return tools.jackson.dataformat.yaml.YAMLMapper.builder().build().readTree(input);
        }
    }

    @Test
    void boundaryIsOptionalExactCustomerPolicyAndDoesNotChangeProfileDefault() throws Exception {
        JsonNode template = template();
        JsonNode parameter = template.path("Parameters").path("RuntimePermissionsBoundaryArn");
        assertEquals(88, template.path("Parameters").size());
        JsonNode sharedCircuitTable = template.path("Parameters").path("SharedCircuitTable");
        assertEquals("String", sharedCircuitTable.path("Type").asText());
        assertEquals("", sharedCircuitTable.path("Default").asText());
        assertEquals("String", parameter.path("Type").asText());
        assertEquals("", parameter.path("Default").asText());
        assertEquals("HARDENED", template.path("Parameters").path("DeploymentProfile").path("Default").asText());
        Pattern pattern = Pattern.compile(parameter.path("AllowedPattern").asText());
        assertTrue(pattern.matcher("").matches());
        assertTrue(pattern.matcher("arn:aws:iam::123456789012:policy/tpf/runtime-boundary").matches());
        for (String invalid : new String[]{"*", "arn:aws:iam::123456789012:role/runtime", "arn:aws:iam::123456789012:policy/*", "arn:aws:iam::aws:policy/AdministratorAccess"}) {
            assertFalse(pattern.matcher(invalid).matches(), invalid);
        }
    }

    @Test
    void everyExplicitRoleUsesSameConditionalBoundaryWithoutChangingRetention() throws Exception {
        JsonNode template = template();
        Set<String> observed = new HashSet<>();
        var fields = template.path("Resources").properties().iterator();
        while (fields.hasNext()) {
            var entry = fields.next();
            JsonNode resource = entry.getValue();
            if (!"AWS::IAM::Role".equals(resource.path("Type").asText())) continue;
            observed.add(entry.getKey());
            JsonNode boundary = resource.path("Properties").path("PermissionsBoundary");
            assertEquals(3, boundary.size(), entry.getKey());
            assertEquals("RuntimePermissionsBoundarySelected", boundary.get(0).asText());
            assertEquals("RuntimePermissionsBoundaryArn", boundary.get(1).asText());
            assertEquals("AWS::NoValue", boundary.get(2).asText());
            assertEquals("Retain", resource.path("DeletionPolicy").asText());
            assertEquals("Retain", resource.path("UpdateReplacePolicy").asText());
        }
        assertEquals(ROLES, observed);
    }

    @Test
    void emptyBoundaryOmitsRolePropertyInCompatibleHardenedGraph() throws Exception {
        JsonNode template = DeploymentProfileTestSupport.hardened(template());
        for (String name : ROLES) {
            assertFalse(template.path("Resources").path(name).path("Properties").has("PermissionsBoundary"), name);
        }
    }

    @Test
    void queueAsyncRolesIncludeConditionalLeastPrivilegeSharedCircuitTablePolicy() throws Exception {
        JsonNode template = template();
        for (String role : Set.of("DueWorkRole", "ActionRole", "HttpRole", "WorkerRole")) {
            JsonNode statements = template.path("Resources").path(role).path("Properties")
                .path("Policies").get(0).path("PolicyDocument").path("Statement");
            var circuitStatements = new java.util.ArrayList<JsonNode>();
            var executionScanStatements = new java.util.ArrayList<JsonNode>();
            statements.forEach(stmt -> {
                if (stmt.isArray() && stmt.size() == 3 && "HasSharedCircuitTable".equals(stmt.get(0).asText())) {
                    JsonNode body = stmt.get(1);
                    String resource = body.path("Resource").asText();
                    if (resource.contains("${SharedCircuitTable}")) {
                        circuitStatements.add(body);
                    } else if (resource.contains("${ExecutionTable}")) {
                        executionScanStatements.add(body);
                    }
                }
            });
            assertEquals(1, circuitStatements.size(), role + " must declare conditional SharedCircuitTable statement");
            var actions = new HashSet<String>();
            circuitStatements.getFirst().path("Action").forEach(action -> actions.add(action.asText()));
            assertEquals(Set.of(
                "dynamodb:GetItem",
                "dynamodb:PutItem",
                "dynamodb:DeleteItem",
                "dynamodb:ConditionCheckItem"), actions, role);
            if ("ActionRole".equals(role) || "HttpRole".equals(role)) {
                assertEquals(1, executionScanStatements.size(),
                    role + " must declare conditional ExecutionTable Scan statement for named circuit drain observation");
                assertEquals("dynamodb:Scan", executionScanStatements.getFirst().path("Action").asText(), role);
            } else {
                assertEquals(0, executionScanStatements.size(),
                    role + " must not grant ExecutionTable Scan");
            }
        }
    }
}
