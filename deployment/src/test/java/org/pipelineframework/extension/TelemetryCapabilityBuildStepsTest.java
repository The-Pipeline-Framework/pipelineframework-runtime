package org.pipelineframework.extension;

import static org.junit.jupiter.api.Assertions.*;

import io.quarkus.deployment.Capabilities;
import io.quarkus.deployment.Capability;
import java.util.Optional;
import java.util.Set;
import org.junit.jupiter.api.Test;

class TelemetryCapabilityBuildStepsTest {
    private final TelemetryCapabilityBuildSteps steps = new TelemetryCapabilityBuildSteps();

    @Test
    void capturesAbsentDisabledAndEnabledBuildSignals() {
        var absent = steps.resolve(new Capabilities(Set.of()), true, Optional.empty(), Optional.empty(), Optional.empty(),
            false, false);
        assertFalse(absent.openTelemetryPresent());
        assertFalse(absent.metricsCapable());
        var capabilities = new Capabilities(Set.of(Capability.OPENTELEMETRY_TRACER,
            Capability.OPENTELEMETRY_METRICS, Capability.OPENTELEMETRY_LOGS));
        var ordinary = steps.resolve(capabilities, true, Optional.empty(), Optional.empty(), Optional.empty(),
            false, true);
        assertTrue(ordinary.tracingCapable());
        assertFalse(ordinary.metricsCapable());
        assertTrue(ordinary.micrometerCapable());
        assertTrue(steps.resolve(capabilities, true, Optional.empty(), Optional.empty(), Optional.empty(),
            true, true).metricsCapable());
        assertFalse(steps.resolve(capabilities, true, Optional.empty(), Optional.of(false), Optional.empty(),
            true, true).metricsCapable());
        assertTrue(steps.resolve(capabilities, true, Optional.empty(), Optional.of(true), Optional.empty(),
            false, false).metricsCapable());
        assertFalse(steps.resolve(capabilities, false, Optional.empty(), Optional.of(true), Optional.empty(),
            true, true).tracingCapable());
        assertFalse(steps.resolve(capabilities, false, Optional.empty(), Optional.of(true), Optional.empty(),
            true, true).metricsCapable());
    }
}
