package org.pipelineframework.config;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.time.Duration;
import java.util.Map;

import io.smallrye.config.PropertiesConfigSource;
import io.smallrye.config.SmallRyeConfig;
import io.smallrye.config.SmallRyeConfigBuilder;
import org.junit.jupiter.api.Test;
import org.pipelineframework.runtime.core.resilience.CircuitScope;

class PipelineResilienceConfigTest {

    @Test
    void bindsMaintenanceHoldDefaultsWithValidIso8601Durations() {
        SmallRyeConfig config = new SmallRyeConfigBuilder()
            .withMapping(PipelineResilienceConfig.class)
            .build();
        PipelineResilienceConfig resilience = config.getConfigMapping(PipelineResilienceConfig.class);

        assertEquals(CircuitScope.LOCAL_PROCESS, resilience.defaultCircuitScope());
        assertEquals(Duration.ofSeconds(1), resilience.shared().maxStateStaleness());
        assertEquals(Duration.ofSeconds(1), resilience.shared().backendRetryDelay());
        assertEquals(Duration.ofSeconds(3), resilience.shared().maintenanceRetryDelay());
        assertEquals(Duration.ofMinutes(5), resilience.shared().maxMaintenanceHoldTtl());
        assertEquals(Duration.ofMillis(500), resilience.shared().drainClockSkewMargin());
    }

    @Test
    void bindsExplicitMaintenanceHoldOverridesThroughSmallRyeConfig() {
        SmallRyeConfig config = new SmallRyeConfigBuilder()
            .withSources(new PropertiesConfigSource(Map.of(
                "pipeline.resilience.default-circuit-scope", "SHARED_DEPENDENCY",
                "pipeline.resilience.shared.dynamo-table", "shared-circuits",
                "pipeline.resilience.shared.max-state-staleness", "PT2S",
                "pipeline.resilience.shared.backend-retry-delay", "PT4S",
                "pipeline.resilience.shared.maintenance-retry-delay", "PT7S",
                "pipeline.resilience.shared.max-maintenance-hold-ttl", "PT10M",
                "pipeline.resilience.shared.drain-clock-skew-margin", "PT1.5S"), "test", 500))
            .withMapping(PipelineResilienceConfig.class)
            .build();
        PipelineResilienceConfig resilience = config.getConfigMapping(PipelineResilienceConfig.class);

        assertEquals(CircuitScope.SHARED_DEPENDENCY, resilience.defaultCircuitScope());
        assertEquals("shared-circuits", resilience.shared().dynamoTable().orElseThrow());
        assertEquals(Duration.ofSeconds(2), resilience.shared().maxStateStaleness());
        assertEquals(Duration.ofSeconds(4), resilience.shared().backendRetryDelay());
        assertEquals(Duration.ofSeconds(7), resilience.shared().maintenanceRetryDelay());
        assertEquals(Duration.ofMinutes(10), resilience.shared().maxMaintenanceHoldTtl());
        assertEquals(Duration.ofMillis(1500), resilience.shared().drainClockSkewMargin());
    }
}
