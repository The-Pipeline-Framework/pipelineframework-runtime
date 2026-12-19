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
import java.util.Map;
import java.util.Objects;
import java.util.Optional;

import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;
import io.smallrye.mutiny.Uni;
import org.pipelineframework.config.expression.InlineRejectSpec;
import org.pipelineframework.config.expression.InlineStepContract;
import org.pipelineframework.config.expression.InlineStepKind;
import org.pipelineframework.step.ConfigurableStep;
import org.pipelineframework.step.NonRetryableException;
import org.pipelineframework.step.StepOneToOne;
import org.pipelineframework.type.CanonicalTypeCatalogue;

/**
 * Class-free in-engine {@link StepOneToOne} executing a pure {@link InlineStepContract}
 * ({@code .project}, {@code .route}, or {@code .guard}) directly over canonical
 * {@link TypedDurablePayload} JSON with zero foreign HTTP hop (ADR-0097).
 */
public final class CanonicalInlineExpressionStep extends ConfigurableStep
    implements StepOneToOne<TypedDurablePayload, TypedDurablePayload> {

    private static final ObjectMapper EXACT_JSON = CanonicalTypeCatalogue.exactJsonMapper();

    /**
     * Immutable binding for one class-free in-engine inline expression step.
     */
    public record Spec(
        String stepId,
        int stepIndex,
        InlineStepContract contract,
        String inputDefinitionFingerprint,
        String outputDefinitionFingerprint,
        String catalogFingerprint,
        CanonicalTypeCatalogue catalogue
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
        }
    }

    private final Spec spec;

    public CanonicalInlineExpressionStep(Spec spec) {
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
                String normalizedInputJson = CanonicalFunctionHostSupport.validateCanonicalInput(
                    input,
                    spec.stepId(),
                    spec.stepIndex(),
                    Optional.empty(),
                    spec.contract().inputTypeName(),
                    spec.inputDefinitionFingerprint(),
                    spec.catalogFingerprint(),
                    spec.catalogue());
                JsonNode inputNode = EXACT_JSON.readTree(normalizedInputJson);
                Map<String, CanonicalInlineExpressionEvaluator.EvalValue> env = Map.of(
                    spec.contract().inputParam(),
                    CanonicalInlineExpressionEvaluator.fromJson(inputNode));

                if (spec.contract().kind() == InlineStepKind.GUARD) {
                    boolean passed = CanonicalInlineExpressionEvaluator.evaluateBoolean(spec.contract().body(), env);
                    if (!passed) {
                        InlineRejectSpec reject = spec.contract().rejectSpec().orElseThrow();
                        String reason = CanonicalInlineExpressionEvaluator.evaluateString(reject.reason(), env);
                        return Uni.createFrom().failure(
                            new NonRetryableException(reject.code() + ": " + reason));
                    }
                    return Uni.createFrom().item(new TypedDurablePayload(
                        spec.contract().outputTypeName(),
                        spec.outputDefinitionFingerprint(),
                        spec.catalogFingerprint(),
                        JsonDurablePayloadCodec.ENCODING,
                        JsonDurablePayloadCodec.ENCODING_VERSION,
                        normalizedInputJson.getBytes(StandardCharsets.UTF_8)));
                }

                JsonNode outNode = CanonicalInlineExpressionEvaluator.evaluateJson(spec.contract().body(), env);
                String canonicalOutput = spec.catalogue().validateAndCanonicalize(
                    spec.contract().outputTypeName(),
                    EXACT_JSON.writeValueAsString(outNode));
                return Uni.createFrom().item(new TypedDurablePayload(
                    spec.contract().outputTypeName(),
                    spec.outputDefinitionFingerprint(),
                    spec.catalogFingerprint(),
                    JsonDurablePayloadCodec.ENCODING,
                    JsonDurablePayloadCodec.ENCODING_VERSION,
                    canonicalOutput.getBytes(StandardCharsets.UTF_8)));
            } catch (Throwable failure) {
                return Uni.createFrom().failure(failure);
            }
        });
    }
}
