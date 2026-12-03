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

package org.pipelineframework.orchestrator;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.node.ObjectNode;
import io.smallrye.mutiny.Uni;
import io.smallrye.mutiny.subscription.Cancellable;
import org.pipelineframework.config.parallel.ParallelForkJoinContract;
import org.pipelineframework.runtime.parallel.ParallelJoinSupport;
import org.pipelineframework.step.ConfigurableStep;
import org.pipelineframework.step.StepOneToOne;
import org.pipelineframework.type.CanonicalTypeCatalogue;

/**
 * Class-free in-engine {@link StepOneToOne} executing a structured {@code .par} fork-join step
 * concurrently via {@link ParallelJoinSupport#combineAll} and assembling a validated canonical
 * join record payload (ADR-0098).
 */
public final class CanonicalParallelJoinStep extends ConfigurableStep
    implements StepOneToOne<TypedDurablePayload, TypedDurablePayload> {

    private static final ObjectMapper EXACT_JSON = CanonicalTypeCatalogue.exactJsonMapper();

    /**
     * Ordered chain of unary steps executed sequentially inside a single parallel arm.
     *
     * @param armName unique arm name matching the join record field name
     * @param steps ordered unary steps in this arm
     */
    public record BoundArm(
        String armName,
        List<StepOneToOne<TypedDurablePayload, TypedDurablePayload>> steps
    ) {
        public BoundArm {
            CanonicalFunctionHostSupport.requireNonBlank(armName, "armName");
            Objects.requireNonNull(steps, "steps must not be null");
            if (steps.isEmpty()) {
                throw new IllegalArgumentException("Parallel arm '" + armName + "' must contain at least one step");
            }
            steps = List.copyOf(steps);
        }
    }

    /**
     * Immutable binding for one class-free parallel fork-join step.
     */
    public record Spec(
        String stepId,
        int stepIndex,
        ParallelForkJoinContract contract,
        String inputDefinitionFingerprint,
        String outputDefinitionFingerprint,
        String catalogFingerprint,
        CanonicalTypeCatalogue catalogue,
        List<BoundArm> arms
    ) {
        public Spec {
            CanonicalFunctionHostSupport.requireNonBlank(stepId, "stepId");
            if (stepIndex < 0) {
                throw new IllegalArgumentException("stepIndex must be non-negative");
            }
            Objects.requireNonNull(contract, "contract must not be null");
            CanonicalFunctionHostSupport.requireNonBlank(inputDefinitionFingerprint, "inputDefinitionFingerprint");
            CanonicalFunctionHostSupport.requireNonBlank(outputDefinitionFingerprint, "outputDefinitionFingerprint");
            CanonicalFunctionHostSupport.requireNonBlank(catalogFingerprint, "catalogFingerprint");
            Objects.requireNonNull(catalogue, "catalogue must not be null");
            Objects.requireNonNull(arms, "arms must not be null");
            if (arms.size() < 2) {
                throw new IllegalArgumentException("Parallel fork-join '" + stepId + "' requires at least 2 bound arms");
            }
            arms = List.copyOf(arms);
        }
    }

    private final Spec spec;

    public CanonicalParallelJoinStep(Spec spec) {
        this.spec = Objects.requireNonNull(spec, "spec must not be null");
    }

    public Spec spec() {
        return spec;
    }

    @Override
    public boolean shouldRetry(Throwable failure) {
        if (failure == null || CanonicalFunctionHostSupport.isNonRetryableOrUnknown(failure)) {
            return false;
        }
        return super.shouldRetry(failure);
    }

    @Override
    public Uni<TypedDurablePayload> applyOneToOne(TypedDurablePayload input) {
        return Uni.createFrom().deferred(() -> {
            try {
                String normalizedInput = CanonicalFunctionHostSupport.validateCanonicalInput(
                    input,
                    spec.stepId(),
                    spec.stepIndex(),
                    Optional.empty(),
                    spec.contract().inputTypeName(),
                    spec.inputDefinitionFingerprint(),
                    spec.catalogFingerprint(),
                    spec.catalogue());
                TypedDurablePayload canonicalInput = new TypedDurablePayload(
                    spec.contract().inputTypeName(),
                    spec.inputDefinitionFingerprint(),
                    spec.catalogFingerprint(),
                    JsonDurablePayloadCodec.ENCODING,
                    JsonDurablePayloadCodec.ENCODING_VERSION,
                    normalizedInput.getBytes(StandardCharsets.UTF_8));

                List<ParallelJoinSupport.ParallelArm<TypedDurablePayload, ?>> parallelArms =
                    new ArrayList<>(spec.arms().size());
                for (BoundArm arm : spec.arms()) {
                    parallelArms.add(new ParallelJoinSupport.ParallelArm<>(
                        arm.armName(),
                        armInput -> executeArmChain(arm, armInput)));
                }

                return ParallelJoinSupport.combineAll(
                    spec.stepId(),
                    canonicalInput,
                    parallelArms,
                    results -> {
                        try {
                            ObjectNode joined = EXACT_JSON.createObjectNode();
                            for (BoundArm arm : spec.arms()) {
                                TypedDurablePayload armPayload = (TypedDurablePayload) results.get(arm.armName());
                                if (armPayload == null) {
                                    throw new IllegalStateException(
                                        "Missing parallel arm output for '" + arm.armName() + "'");
                                }
                                JsonNode armNode = EXACT_JSON.readTree(armPayload.payload());
                                joined.set(arm.armName(), armNode);
                            }
                            String canonicalOutput = spec.catalogue().validateAndCanonicalize(
                                spec.contract().joinTypeName(),
                                EXACT_JSON.writeValueAsString(joined));
                            return new TypedDurablePayload(
                                spec.contract().joinTypeName(),
                                spec.outputDefinitionFingerprint(),
                                spec.catalogFingerprint(),
                                JsonDurablePayloadCodec.ENCODING,
                                JsonDurablePayloadCodec.ENCODING_VERSION,
                                canonicalOutput.getBytes(StandardCharsets.UTF_8));
                        } catch (RuntimeException failure) {
                            throw failure;
                        } catch (Exception failure) {
                            throw new IllegalStateException(
                                "Failed encoding parallel join output for step '" + spec.stepId() + "'", failure);
                        }
                    });
            } catch (Throwable failure) {
                return Uni.createFrom().failure(failure);
            }
        });
    }

    private static Uni<TypedDurablePayload> executeArmChain(BoundArm arm, TypedDurablePayload input) {
        // Capture the arm-scoped context installed by ParallelJoinSupport so subsequent steps
        // in a multi-step arm keep the exact arm scope through both invocation and initial
        // subscription even after asynchronous thread hops.
        ParallelJoinSupport.RuntimeContextSnapshot armSnapshot = ParallelJoinSupport.RuntimeContextSnapshot.capture();
        Uni<TypedDurablePayload> flow = Uni.createFrom().item(input);
        for (StepOneToOne<TypedDurablePayload, TypedDurablePayload> step : arm.steps()) {
            flow = flow.onItem().transformToUni(value -> runStepWithArmSnapshot(step, value, armSnapshot));
        }
        return flow;
    }

    private static Uni<TypedDurablePayload> runStepWithArmSnapshot(
        StepOneToOne<TypedDurablePayload, TypedDurablePayload> step,
        TypedDurablePayload value,
        ParallelJoinSupport.RuntimeContextSnapshot armSnapshot
    ) {
        return Uni.createFrom().emitter(emitter -> {
            AtomicBoolean terminated = new AtomicBoolean(false);
            AtomicReference<Cancellable> subscription = new AtomicReference<>();
            emitter.onTermination(() -> {
                terminated.set(true);
                Cancellable active = subscription.getAndSet(null);
                if (active != null) {
                    active.cancel();
                }
            });
            ParallelJoinSupport.RuntimeContextSnapshot previous = armSnapshot.install();
            try {
                Uni<TypedDurablePayload> produced = Objects.requireNonNull(
                    step.applyOneToOne(value),
                    () -> "Parallel arm step returned null Uni");
                Cancellable cancellable = produced.subscribe().with(
                    emitter::complete,
                    emitter::fail);
                if (terminated.get()) {
                    cancellable.cancel();
                } else {
                    subscription.set(cancellable);
                    if (terminated.get()) {
                        Cancellable late = subscription.getAndSet(null);
                        if (late != null) {
                            late.cancel();
                        }
                    }
                }
            } catch (Throwable failure) {
                emitter.fail(failure);
            } finally {
                previous.restore();
            }
        });
    }
}
