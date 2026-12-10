package org.pipelineframework.extension;

import java.util.Objects;

import io.quarkus.builder.item.MultiBuildItem;

/**
 * Contributes a recognised durable store implementation class to release runtime capability sealing.
 */
public final class DurableStoreCapabilityBuildItem extends MultiBuildItem {

    /** Store family recognised during capability sealing. */
    public enum Kind {
        COMMAND_EFFECT,
        QUERY_CAPTURE
    }

    private final Kind kind;
    private final String capabilityId;
    private final String provider;
    private final String implementationClassName;

    public DurableStoreCapabilityBuildItem(
        Kind kind,
        String capabilityId,
        String provider,
        String implementationClassName
    ) {
        this.kind = Objects.requireNonNull(kind, "kind must not be null");
        this.capabilityId = Objects.requireNonNull(capabilityId, "capabilityId must not be null");
        this.provider = Objects.requireNonNull(provider, "provider must not be null");
        this.implementationClassName = Objects.requireNonNull(
            implementationClassName, "implementationClassName must not be null");
    }

    public Kind kind() {
        return kind;
    }

    public String capabilityId() {
        return capabilityId;
    }

    public String provider() {
        return provider;
    }

    public String implementationClassName() {
        return implementationClassName;
    }
}
