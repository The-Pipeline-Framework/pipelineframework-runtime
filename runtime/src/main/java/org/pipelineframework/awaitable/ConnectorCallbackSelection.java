package org.pipelineframework.awaitable;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import org.pipelineframework.connector.ConnectorBindingName;
import org.pipelineframework.connector.ConnectorOperationCallbackDescriptor;
import org.pipelineframework.connector.ConnectorOperationIdentity;
import org.pipelineframework.connector.ConnectorOperationKind;

/** Release-owned callback selection. Runtime addresses and credentials are deliberately absent. */
public record ConnectorCallbackSelection(
    ConnectorBindingName binding,
    ConnectorOperationIdentity operation,
    int providerMajorVersion,
    ConnectorOperationCallbackDescriptor callback,
    Optional<String> endpointResolverClass,
    String authenticatorClass
) {
    public ConnectorCallbackSelection(
        ConnectorBindingName binding,
        ConnectorOperationIdentity operation,
        int providerMajorVersion,
        ConnectorOperationCallbackDescriptor callback,
        String endpointResolverClass,
        String authenticatorClass
    ) {
        this(binding, operation, providerMajorVersion, callback,
            Optional.of(requireClass(endpointResolverClass)), authenticatorClass);
    }

    public ConnectorCallbackSelection {
        Objects.requireNonNull(binding, "binding");
        Objects.requireNonNull(operation, "operation");
        Objects.requireNonNull(callback, "callback");
        if (!operation.kind().equals(ConnectorOperationKind.COMMAND) || providerMajorVersion < 1) {
            throw new IllegalArgumentException("callback selection requires a versioned native Command");
        }
        endpointResolverClass = Objects.requireNonNull(endpointResolverClass, "endpointResolverClass")
            .map(ConnectorCallbackSelection::requireClass);
        authenticatorClass = requireClass(authenticatorClass);
    }

    private static String requireClass(String name) {
        Objects.requireNonNull(name, "callback bean class");
        if (name.isBlank()) {
            throw new IllegalArgumentException("callback bean class must not be blank");
        }
        return name;
    }

    public Map<String, Object> contractMetadata() {
        Map<String, Object> metadata = new LinkedHashMap<>();
        metadata.put("binding", binding.value());
        metadata.put("provider", operation.providerId().value());
        metadata.put("providerVersion", providerMajorVersion);
        metadata.put("operation", operation.operationId());
        metadata.put("operationVersion", operation.majorVersion());
        metadata.put("callback", callback.id());
        metadata.put("payloadType", callback.typeContract().inputType());
        endpointResolverClass.ifPresent(resolver -> metadata.put("endpointResolver", resolver));
        metadata.put("authenticator", authenticatorClass);
        metadata.put("required", callback.required());
        return Map.copyOf(metadata);
    }
}
