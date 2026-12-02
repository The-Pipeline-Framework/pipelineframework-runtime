/*
 * Copyright (c) 2026 Mariano Barcia
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.pipelineframework.telemetry;

/**
 * Optional per-instance telemetry and replay identity for runtime steps where multiple logical
 * pipeline steps share one Java implementation class (such as class-free polyglot foreign-function
 * and connector steps).
 */
public interface TelemetryStepIdentity {

    String POLYGLOT_KEY_PREFIX = "polyglot:";

    /**
     * Returns the stable runtime step key matching {@code runtimeStepClass} in
     * {@code META-INF/pipeline/replay-topology.json}.
     *
     * @return non-blank telemetry step key
     */
    String telemetryStepKey();

    /**
     * Resolves the telemetry/replay step key for a runtime step instance, falling back to its
     * normalized runtime class name when the step does not declare a custom key.
     *
     * @param step runtime step instance
     * @return resolved telemetry step key
     */
    static String resolveKey(Object step) {
        if (step instanceof TelemetryStepIdentity identity) {
            String key = identity.telemetryStepKey();
            if (key != null && !key.isBlank()) {
                return key;
            }
        }
        return step == null ? "" : resolveClassKey(step.getClass());
    }

    /**
     * Resolves the normalized runtime class key for a step class, stripping generated proxy and
     * subclass suffixes consistently with {@code PipelineMetricAttributes}.
     *
     * @param stepClass runtime step class
     * @return normalized runtime class key
     */
    static String resolveClassKey(Class<?> stepClass) {
        String resolved = PipelineMetricAttributes.resolveStepClassName(stepClass);
        return resolved == null ? "" : resolved;
    }

    /**
     * Builds the canonical polyglot telemetry/replay key for a normalized kebab-case step ID.
     *
     * @param stepId normalized polyglot step ID
     * @return prefixed polyglot telemetry key
     */
    static String polyglotKey(String stepId) {
        return POLYGLOT_KEY_PREFIX + stepId;
    }
}
