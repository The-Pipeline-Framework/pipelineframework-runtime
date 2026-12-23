package org.pipelineframework.command;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.Set;

import io.quarkus.arc.properties.IfBuildProperty;
import org.junit.jupiter.api.Test;

class CommandEffectStoreWiringTest {

    @Test
    void builtInBeansUseMutuallyExclusiveProviderValues() {
        IfBuildProperty memory = InMemoryCommandEffectStore.class.getAnnotation(IfBuildProperty.class);
        IfBuildProperty dynamo = DynamoCommandEffectStore.class.getAnnotation(IfBuildProperty.class);
        IfBuildProperty coordinator = RestCommandEffectStore.class.getAnnotation(IfBuildProperty.class);

        assertEquals("pipeline.command.effect-store.provider", memory.name());
        assertEquals("memory", memory.stringValue());
        assertTrue(memory.enableIfMissing());
        assertEquals("pipeline.command.effect-store.provider", dynamo.name());
        assertEquals("dynamo", dynamo.stringValue());
        assertFalse(dynamo.enableIfMissing());
        assertEquals("pipeline.command.effect-store.provider", coordinator.name());
        assertEquals("coordinator", coordinator.stringValue());
        assertFalse(coordinator.enableIfMissing());
    }

    @Test
    void configurationExposesMemoryDynamoCoordinatorAndCustomSelections() {
        assertEquals(
            Set.of("MEMORY", "DYNAMO", "COORDINATOR", "CUSTOM"),
            java.util.Arrays.stream(CommandEffectStoreConfig.Provider.values())
                .map(Enum::name)
                .collect(java.util.stream.Collectors.toSet()));
    }
}
