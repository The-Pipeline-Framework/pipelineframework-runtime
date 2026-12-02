package org.pipelineframework.aws.durable;

import tools.jackson.databind.JsonNode;
import tools.jackson.databind.node.ArrayNode;
import tools.jackson.databind.node.ObjectNode;
import java.util.ArrayList;
import java.util.Set;

/** Resolve only the new profile choices before applying all existing hardened assertions. */
final class DeploymentProfileTestSupport {
    private static final Set<String> TRUE_DEFAULT = Set.of("HardenedProfile", "SecretsManagerSigning", "HardenedFunctionTransition", "TransitionQueues");
    private static final Set<String> FALSE_DEFAULT = Set.of("RestrictedPilotProfile", "RuntimePermissionsBoundarySelected", "RetainedReleaseMode", "HasRetainedWorkerVersions", "HasRetainedActionVersions", "HttpIngressSelected", "RetainedRemoteTransitions", "UnreservedSerialSmoke");

    private DeploymentProfileTestSupport() {}

    static JsonNode hardened(JsonNode node) {
        JsonNode resolved = resolve(node.deepCopy());
        var output = resolved.path("Outputs").path("DeploymentReleaseManifest").path("Value");
        if (output.isArray() && output.size() == 2 && output.get(1).has("SigningManifest")) {
            String signing = output.get(1).path("SigningManifest").get(0).asString("");
            String semanticKeys = output.get(1).path("SemanticKeysManifest").get(0).asString("");
            String manifest = output.get(0).asString("").replace("${SigningManifest}", signing).replace("${SemanticKeysManifest}", semanticKeys);
            for (String optional : Set.of("HttpManifestCode", "HttpManifestVersion", "HttpManifestLogGroup")) {
                manifest = manifest.replace("${" + optional + "}", output.get(1).path(optional).asString(""));
            }
            ((ArrayNode) output).set(0, tools.jackson.databind.node.StringNode.valueOf(manifest));
        }
        return resolved;
    }

    private static JsonNode resolve(JsonNode node) {
        if (node.isArray() && node.size() == 3 && node.get(0).isString()) {
            String condition = node.get(0).asString();
            if (TRUE_DEFAULT.contains(condition)) return resolve(node.get(1));
            if (FALSE_DEFAULT.contains(condition)) return resolve(node.get(2));
        }
        if (node.isObject()) {
            var names = new ArrayList<String>();
            node.propertyNames().forEach(names::add);
            for (String name : names) {
                JsonNode value = resolve(node.get(name));
                if ("TPF_AWS_DURABLE_CONFIGURATION".equals(name) && value.isArray()
                    && value.size() == 2 && value.get(1).has("WorkerRequestUrl")) {
                    value = tools.jackson.databind.node.StringNode.valueOf(value.get(0).asString("")
                        .replace("${WorkerRequestUrl}", "${" + value.get(1).path("WorkerRequestUrl").asString("") + "}")
                        .replace("${WorkerResponseUrl}", "${" + value.get(1).path("WorkerResponseUrl").asString("") + "}"));
                }
                if (value.isString() && "AWS::NoValue".equals(value.asString())) ((ObjectNode) node).remove(name);
                else ((ObjectNode) node).set(name, value);
            }
        } else if (node.isArray()) {
            var values = new ArrayList<JsonNode>();
            for (JsonNode item : node) {
                JsonNode value = resolve(item);
                if (!(value.isString() && "AWS::NoValue".equals(value.asString()))) values.add(value);
            }
            ((ArrayNode) node).removeAll().addAll(values);
        }
        return node;
    }
}
