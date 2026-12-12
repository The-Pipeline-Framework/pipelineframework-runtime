package org.pipelineframework.extension;

import java.util.Optional;
import io.quarkus.arc.deployment.SyntheticBeanBuildItem;
import io.quarkus.deployment.Capabilities;
import io.quarkus.deployment.Capability;
import io.quarkus.deployment.annotations.BuildStep;
import io.quarkus.deployment.annotations.ExecutionTime;
import io.quarkus.deployment.annotations.Record;
import io.quarkus.deployment.pkg.builditem.CurateOutcomeBuildItem;
import jakarta.inject.Singleton;
import org.eclipse.microprofile.config.Config;
import org.eclipse.microprofile.config.ConfigProvider;
import org.pipelineframework.telemetry.TelemetryCapabilities;
import org.pipelineframework.telemetry.TelemetryCapabilitiesRecorder;

/** Captures actual build capabilities independently of framework policy and exporter routing. */
public class TelemetryCapabilityBuildSteps {
    @BuildStep
    @Record(ExecutionTime.STATIC_INIT)
    SyntheticBeanBuildItem capabilities(Capabilities capabilities,
                                       CurateOutcomeBuildItem application, TelemetryCapabilitiesRecorder recorder) {
        boolean bridge = application.getApplicationModel().getDependencies().stream()
            .anyMatch(dependency -> "quarkus-micrometer-opentelemetry".equals(dependency.getArtifactId()));
        boolean micrometer = application.getApplicationModel().getDependencies().stream()
            .anyMatch(dependency -> "quarkus-micrometer".equals(dependency.getArtifactId()));
        Config config = ConfigProvider.getConfig();
        boolean otelEnabled = config.getOptionalValue("quarkus.otel.enabled", Boolean.class).orElse(true);
        Optional<Boolean> tracesEnabled = config.getOptionalValue("quarkus.otel.traces.enabled", Boolean.class);
        Optional<Boolean> metricsEnabled = config.getOptionalValue("quarkus.otel.metrics.enabled", Boolean.class);
        Optional<Boolean> logsEnabled = config.getOptionalValue("quarkus.otel.logs.enabled", Boolean.class);
        TelemetryCapabilities resolved = resolve(capabilities, otelEnabled, tracesEnabled, metricsEnabled, logsEnabled,
            bridge, micrometer);
        return SyntheticBeanBuildItem.configure(TelemetryCapabilities.class).scope(Singleton.class).unremovable()
            .supplier(recorder.capabilities(resolved.openTelemetryPresent(), resolved.tracingCapable(),
                resolved.metricsCapable(), resolved.logsCapable(), resolved.micrometerCapable())).done();
    }

    TelemetryCapabilities resolve(Capabilities capabilities, boolean otelEnabled,
                                  Optional<Boolean> tracesEnabled, Optional<Boolean> metricsEnabled,
                                  Optional<Boolean> logsEnabled, boolean bridge, boolean micrometer) {
        boolean present = capabilities.isCapabilityWithPrefixPresent("io.quarkus.opentelemetry");
        boolean enabled = present && otelEnabled;
        return new TelemetryCapabilities(present,
            enabled && capabilities.isPresent(Capability.OPENTELEMETRY_TRACER) && tracesEnabled.orElse(true),
            enabled && capabilities.isPresent(Capability.OPENTELEMETRY_METRICS) && metricsEnabled.orElse(bridge),
            enabled && capabilities.isPresent(Capability.OPENTELEMETRY_LOGS) && logsEnabled.orElse(bridge),
            micrometer);
    }
}
