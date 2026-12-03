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

import java.util.List;
import java.util.Optional;
import org.pipelineframework.branching.BranchVariantIdentity;

import io.smallrye.mutiny.Multi;
import io.smallrye.mutiny.Uni;

/**
 * Internal execution-facing telemetry decorator.
 *
 * <p>It centralises the optional telemetry and replay wiring required by the
 * runtime executor while keeping replay scopes type-safe inside the telemetry package.</p>
 */
public final class PipelineStepTelemetry {

    private static final PipelineStepTelemetry DISABLED = new PipelineStepTelemetry(Optional.empty(), Optional.empty());

    private final Optional<Seam> telemetry;
    private final Optional<Object> runContext;

    private PipelineStepTelemetry(
        Optional<Seam> telemetry,
        Optional<Object> runContext
    ) {
        this.telemetry = telemetry;
        this.runContext = runContext;
    }

    /**
     * Returns a step decorator that performs no telemetry or replay work.
     *
     * @return disabled step telemetry decorator
     */
    public static PipelineStepTelemetry disabled() {
        return DISABLED;
    }

    public static PipelineStepTelemetry of(
        Seam telemetry,
        Object runContext
    ) {
        if (telemetry == null) {
            return DISABLED;
        }
        return new PipelineStepTelemetry(Optional.of(telemetry), Optional.ofNullable(runContext));
    }

    public <T> Uni<T> consume(Class<?> stepClass, Uni<T> input) {
        return telemetry.map(current -> runContext
            .map(context -> current.instrumentItemConsumed(stepClass, context, input))
            .orElseGet(() -> current.instrumentItemConsumed(stepClass, input)))
            .orElse(input);
    }

    public <T> Multi<T> consume(Class<?> stepClass, Multi<T> input) {
        return telemetry.map(current -> runContext
            .map(context -> current.instrumentItemConsumed(stepClass, context, input))
            .orElseGet(() -> current.instrumentItemConsumed(stepClass, input)))
            .orElse(input);
    }

    public <T> Uni<T> produce(Class<?> stepClass, Uni<T> output) {
        return telemetry.map(current -> runContext
            .map(context -> current.instrumentItemProduced(stepClass, context, output))
            .orElseGet(() -> current.instrumentItemProduced(stepClass, output)))
            .orElse(output);
    }

    public <T> Multi<T> produce(Class<?> stepClass, Multi<T> output) {
        return telemetry.map(current -> runContext
            .map(context -> current.instrumentItemProduced(stepClass, context, output))
            .orElseGet(() -> current.instrumentItemProduced(stepClass, output)))
            .orElse(output);
    }

    public ReplayScope beginReplayStep(Class<?> stepClass, boolean perItemOperation, Object inputItem) {
        return new ReplayScope(telemetry.flatMap(current -> runContext.flatMap(context ->
            Optional.ofNullable(current.beginReplayStep(stepClass, context, perItemOperation, inputItem)))));
    }

    public ReplayScope beginReplayStep(
        Class<?> stepClass, String stepKey, boolean perItemOperation, Object inputItem
    ) {
        if (isDefaultStepKey(stepClass, stepKey)) {
            return beginReplayStep(stepClass, perItemOperation, inputItem);
        }
        return new ReplayScope(telemetry.flatMap(current -> runContext.flatMap(context ->
            Optional.ofNullable(current.beginReplayStep(stepClass, stepKey, context, perItemOperation, inputItem)))));
    }

    public ReplayScope beginPendingReplayStep(Class<?> stepClass, boolean perItemOperation) {
        return new ReplayScope(telemetry.flatMap(current -> runContext.flatMap(context ->
            Optional.ofNullable(current.beginPendingReplayStep(stepClass, context, perItemOperation)))));
    }

    public ReplayScope beginPendingReplayStep(Class<?> stepClass, String stepKey, boolean perItemOperation) {
        if (isDefaultStepKey(stepClass, stepKey)) {
            return beginPendingReplayStep(stepClass, perItemOperation);
        }
        return new ReplayScope(telemetry.flatMap(current -> runContext.flatMap(context ->
            Optional.ofNullable(current.beginPendingReplayStep(stepClass, stepKey, context, perItemOperation)))));
    }

    public <T> Uni<T> recordInput(ReplayScope scope, Uni<T> input) {
        return scope.value.isPresent() ? input.onItem().invoke(item -> recordInput(scope, item)) : input;
    }

    public <T> Multi<T> recordInput(ReplayScope scope, Multi<T> input) {
        return scope.value.isPresent() ? input.onItem().invoke(item -> recordInput(scope, item)) : input;
    }

    public void recordInput(ReplayScope scope, Object inputItem) {
        telemetry.ifPresent(current -> scope.value.ifPresent(replayScope ->
            current.recordReplayInput(replayScope, inputItem)));
    }

    public void recordOutput(ReplayScope scope, Object outputItem) {
        telemetry.ifPresent(current -> scope.value.ifPresent(replayScope ->
            current.recordReplayOutput(replayScope, outputItem)));
    }

    public void recordCacheHit(ReplayScope scope) {
        telemetry.ifPresent(current -> scope.value.ifPresent(current::recordReplayCacheHit));
    }

    public void recordSkip(Class<?> stepClass, Object inputItem, List<String> acceptedTypes) {
        recordSkip(stepClass, inputItem, acceptedTypes, Optional.empty());
    }

    public void recordSkip(
        Class<?> stepClass,
        Object inputItem,
        List<String> acceptedTypes,
        Optional<BranchVariantIdentity> variantIdentity
    ) {
        telemetry.ifPresent(current -> runContext.ifPresent(context ->
            current.recordReplaySkip(stepClass, context, inputItem, acceptedTypes, variantIdentity)));
    }

    public void recordSkip(
        Class<?> stepClass,
        String stepKey,
        Object inputItem,
        List<String> acceptedTypes,
        Optional<BranchVariantIdentity> variantIdentity
    ) {
        if (isDefaultStepKey(stepClass, stepKey)) {
            recordSkip(stepClass, inputItem, acceptedTypes, variantIdentity);
            return;
        }
        telemetry.ifPresent(current -> runContext.ifPresent(context ->
            current.recordReplaySkip(stepClass, stepKey, context, inputItem, acceptedTypes, variantIdentity)));
    }

    public <T> Uni<T> instrument(Class<?> stepClass, Uni<T> result, boolean perItemOperation, ReplayScope scope) {
        if (telemetry.isEmpty() || runContext.isEmpty()) {
            return result;
        }
        Seam current = telemetry.orElseThrow();
        Object context = runContext.orElseThrow();
        return scope.value
            .map(replayScope -> current.instrumentStepUni(stepClass, result, context, perItemOperation, replayScope))
            .orElseGet(() -> current.instrumentStepUni(stepClass, result, context, perItemOperation));
    }

    public <T> Uni<T> instrument(
        Class<?> stepClass, String stepKey, Uni<T> result, boolean perItemOperation, ReplayScope scope
    ) {
        if (isDefaultStepKey(stepClass, stepKey)) {
            return instrument(stepClass, result, perItemOperation, scope);
        }
        if (telemetry.isEmpty() || runContext.isEmpty()) {
            return result;
        }
        Seam current = telemetry.orElseThrow();
        Object context = runContext.orElseThrow();
        return scope.value
            .map(replayScope -> current.instrumentStepUni(stepClass, stepKey, result, context, perItemOperation, replayScope))
            .orElseGet(() -> current.instrumentStepUni(stepClass, stepKey, result, context, perItemOperation));
    }

    public <T> Multi<T> instrument(Class<?> stepClass, Multi<T> result, boolean perItemOperation, ReplayScope scope) {
        if (telemetry.isEmpty() || runContext.isEmpty()) {
            return result;
        }
        Seam current = telemetry.orElseThrow();
        Object context = runContext.orElseThrow();
        return scope.value
            .map(replayScope -> current.instrumentStepMulti(stepClass, result, context, perItemOperation, replayScope))
            .orElseGet(() -> current.instrumentStepMulti(stepClass, result, context, perItemOperation));
    }

    public <T> Multi<T> instrument(
        Class<?> stepClass, String stepKey, Multi<T> result, boolean perItemOperation, ReplayScope scope
    ) {
        if (isDefaultStepKey(stepClass, stepKey)) {
            return instrument(stepClass, result, perItemOperation, scope);
        }
        if (telemetry.isEmpty() || runContext.isEmpty()) {
            return result;
        }
        Seam current = telemetry.orElseThrow();
        Object context = runContext.orElseThrow();
        return scope.value
            .map(replayScope -> current.instrumentStepMulti(stepClass, stepKey, result, context, perItemOperation, replayScope))
            .orElseGet(() -> current.instrumentStepMulti(stepClass, stepKey, result, context, perItemOperation));
    }

    private static boolean isDefaultStepKey(Class<?> stepClass, String stepKey) {
        if (stepKey == null || stepKey.isBlank()) {
            return true;
        }
        return stepKey.equals(TelemetryStepIdentity.resolveClassKey(stepClass));
    }

    public static final class ReplayScope {
        private final Optional<ExecutionReplayTracker.StepExecutionScope> value;

        private ReplayScope(Optional<ExecutionReplayTracker.StepExecutionScope> value) {
            this.value = value;
        }
    }

    /** Focused execution seam; the compatibility facade is merely one implementation. */
    public interface Seam {
        <T> Uni<T> instrumentItemConsumed(Class<?> stepClass, Object context, Uni<T> input);
        <T> Multi<T> instrumentItemConsumed(Class<?> stepClass, Object context, Multi<T> input);
        <T> Uni<T> instrumentItemConsumed(Class<?> stepClass, Uni<T> input);
        <T> Multi<T> instrumentItemConsumed(Class<?> stepClass, Multi<T> input);
        <T> Uni<T> instrumentItemProduced(Class<?> stepClass, Object context, Uni<T> output);
        <T> Multi<T> instrumentItemProduced(Class<?> stepClass, Object context, Multi<T> output);
        <T> Uni<T> instrumentItemProduced(Class<?> stepClass, Uni<T> output);
        <T> Multi<T> instrumentItemProduced(Class<?> stepClass, Multi<T> output);
        ExecutionReplayTracker.StepExecutionScope beginReplayStep(
            Class<?> stepClass, Object context, boolean perItemOperation, Object inputItem);
        default ExecutionReplayTracker.StepExecutionScope beginReplayStep(
            Class<?> stepClass, String stepKey, Object context, boolean perItemOperation, Object inputItem) {
            return beginReplayStep(stepClass, context, perItemOperation, inputItem);
        }
        ExecutionReplayTracker.StepExecutionScope beginPendingReplayStep(
            Class<?> stepClass, Object context, boolean perItemOperation);
        default ExecutionReplayTracker.StepExecutionScope beginPendingReplayStep(
            Class<?> stepClass, String stepKey, Object context, boolean perItemOperation) {
            return beginPendingReplayStep(stepClass, context, perItemOperation);
        }
        void recordReplayInput(ExecutionReplayTracker.StepExecutionScope scope, Object inputItem);
        void recordReplayOutput(ExecutionReplayTracker.StepExecutionScope scope, Object outputItem);
        void recordReplayCacheHit(Object scope);
        void recordReplaySkip(Class<?> stepClass, Object context, Object inputItem,
                              List<String> acceptedTypes, Optional<BranchVariantIdentity> variantIdentity);
        default void recordReplaySkip(Class<?> stepClass, String stepKey, Object context, Object inputItem,
                                      List<String> acceptedTypes, Optional<BranchVariantIdentity> variantIdentity) {
            recordReplaySkip(stepClass, context, inputItem, acceptedTypes, variantIdentity);
        }
        <T> Uni<T> instrumentStepUni(Class<?> stepClass, Uni<T> result, Object context,
                                     boolean perItemOperation, ExecutionReplayTracker.StepExecutionScope scope);
        default <T> Uni<T> instrumentStepUni(Class<?> stepClass, String stepKey, Uni<T> result, Object context,
                                             boolean perItemOperation, ExecutionReplayTracker.StepExecutionScope scope) {
            return instrumentStepUni(stepClass, result, context, perItemOperation, scope);
        }
        <T> Uni<T> instrumentStepUni(Class<?> stepClass, Uni<T> result, Object context,
                                     boolean perItemOperation);
        default <T> Uni<T> instrumentStepUni(Class<?> stepClass, String stepKey, Uni<T> result, Object context,
                                             boolean perItemOperation) {
            return instrumentStepUni(stepClass, result, context, perItemOperation);
        }
        <T> Multi<T> instrumentStepMulti(Class<?> stepClass, Multi<T> result, Object context,
                                         boolean perItemOperation, ExecutionReplayTracker.StepExecutionScope scope);
        default <T> Multi<T> instrumentStepMulti(Class<?> stepClass, String stepKey, Multi<T> result, Object context,
                                                 boolean perItemOperation, ExecutionReplayTracker.StepExecutionScope scope) {
            return instrumentStepMulti(stepClass, result, context, perItemOperation, scope);
        }
        <T> Multi<T> instrumentStepMulti(Class<?> stepClass, Multi<T> result, Object context,
                                         boolean perItemOperation);
        default <T> Multi<T> instrumentStepMulti(Class<?> stepClass, String stepKey, Multi<T> result, Object context,
                                                 boolean perItemOperation) {
            return instrumentStepMulti(stepClass, result, context, perItemOperation);
        }
    }
}
