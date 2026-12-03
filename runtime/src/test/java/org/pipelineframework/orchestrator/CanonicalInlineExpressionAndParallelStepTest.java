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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.Test;
import org.pipelineframework.config.expression.InlineRejectSpec;
import org.pipelineframework.config.expression.InlineStepContract;
import org.pipelineframework.config.expression.InlineStepKind;
import org.pipelineframework.config.expression.PureExpr;
import org.pipelineframework.config.expression.PureExprCanonicalizer;
import org.pipelineframework.config.parallel.ParallelArmContract;
import org.pipelineframework.config.parallel.ParallelForkJoinContract;
import org.pipelineframework.step.NonRetryableException;
import org.pipelineframework.type.CanonicalTypeCatalogue;

/**
 * Verifies class-free in-engine execution of {@link CanonicalInlineExpressionStep} (ADR-0097)
 * and {@link CanonicalParallelJoinStep} (ADR-0098) with exact decimal/int64 precision and
 * ADR-0016 tri-state semantics.
 */
class CanonicalInlineExpressionAndParallelStepTest {

    private static final ObjectMapper EXACT_JSON = CanonicalTypeCatalogue.exactJsonMapper();

    @Test
    void evaluatesExactDecimalInt64TriStateUnionRouteAndGuardWithoutHttpHop() throws Exception {
        Map<String, Map<String, Object>> canonicalTypes = sampleCanonicalTypes();
        CanonicalTypeCatalogue catalogue = CanonicalTypeCatalogue.fromCanonicalTypes(canonicalTypes);
        String catalogFp = "cat-fp-1";

        // 1. Guard step: it.total > 0.00 && it.qty > 0
        InlineStepContract guardContract = InlineStepContract.of(
            InlineStepKind.GUARD,
            "it",
            "OrderIn",
            "OrderIn",
            new PureExpr.BinaryOp(
                PureExpr.BinaryOperator.AND,
                new PureExpr.BinaryOp(
                    PureExpr.BinaryOperator.GT,
                    new PureExpr.FieldAccess(new PureExpr.VarRef("it"), "total"),
                    new PureExpr.DecimalLit(new BigDecimal("0.00"))),
                new PureExpr.BinaryOp(
                    PureExpr.BinaryOperator.GT,
                    new PureExpr.FieldAccess(new PureExpr.VarRef("it"), "qty"),
                    new PureExpr.IntLit(0L))),
            Optional.of(new InlineRejectSpec(
                "BAD_ORDER",
                new PureExpr.BuiltinCall(PureExpr.Builtin.CONCAT, List.of(
                    new PureExpr.StringLit("invalid "),
                    new PureExpr.FieldAccess(new PureExpr.VarRef("it"), "orderId"))))));

        CanonicalInlineExpressionStep guardStep = new CanonicalInlineExpressionStep(
            new CanonicalInlineExpressionStep.Spec(
                "validate-order", 0, guardContract, "fp-OrderIn", "fp-OrderIn", catalogFp, catalogue));

        TypedDurablePayload badOrder = payload("OrderIn", "fp-OrderIn", catalogFp,
            "{\"orderId\":\"ORD-0\",\"total\":0.00,\"qty\":2,\"bigId\":9007199254740993,\"nullableRef\":null}");
        NonRetryableException rejected = assertThrows(NonRetryableException.class, () ->
            guardStep.applyOneToOne(badOrder).await().atMost(Duration.ofSeconds(2)));
        assertEquals("BAD_ORDER: invalid ORD-0", rejected.getMessage());
        assertFalse(guardStep.shouldRetry(rejected), "Guard rejections must never retry");

        // 2. Project step: exact decimal division (HALF_UP), exact int64 (> 2^53), and ADR-0016 tri-state checks
        Map<String, PureExpr> projectFields = new LinkedHashMap<>();
        projectFields.put("orderId", new PureExpr.FieldAccess(new PureExpr.VarRef("it"), "orderId"));
        projectFields.put("unitPrice", new PureExpr.DecimalDivide(
            new PureExpr.FieldAccess(new PureExpr.VarRef("it"), "total"),
            new PureExpr.FieldAccess(new PureExpr.VarRef("it"), "qty"),
            2,
            RoundingMode.HALF_UP));
        projectFields.put("nextBigId", new PureExpr.BinaryOp(
            PureExpr.BinaryOperator.ADD,
            new PureExpr.FieldAccess(new PureExpr.VarRef("it"), "bigId"),
            new PureExpr.IntLit(2L)));
        projectFields.put("noteAbsent", new PureExpr.PresenceCheck(
            new PureExpr.FieldAccess(new PureExpr.VarRef("it"), "note"), PureExpr.CheckKind.ABSENT));
        projectFields.put("refIsNull", new PureExpr.PresenceCheck(
            new PureExpr.FieldAccess(new PureExpr.VarRef("it"), "nullableRef"), PureExpr.CheckKind.IS_NULL));
        projectFields.put("noteLabel", new PureExpr.Coalesce(
            new PureExpr.FieldAccess(new PureExpr.VarRef("it"), "note"),
            new PureExpr.StringLit("none")));
        projectFields.put("optionalMemo", new PureExpr.AbsentLit());
        projectFields.put("nullableAudit", new PureExpr.NullLit());

        InlineStepContract projectContract = InlineStepContract.of(
            InlineStepKind.PROJECT,
            "it",
            "OrderIn",
            "OrderCalc",
            new PureExpr.RecordConstruct("OrderCalc", projectFields),
            Optional.empty());

        CanonicalInlineExpressionStep projectStep = new CanonicalInlineExpressionStep(
            new CanonicalInlineExpressionStep.Spec(
                "calc-order", 1, projectContract, "fp-OrderIn", "fp-OrderCalc", catalogFp, catalogue));

        TypedDurablePayload validOrder = payload("OrderIn", "fp-OrderIn", catalogFp,
            "{\"orderId\":\"ORD-1\",\"total\":10.00,\"qty\":3,\"bigId\":9007199254740993,\"nullableRef\":null}");
        TypedDurablePayload guarded = guardStep.applyOneToOne(validOrder).await().atMost(Duration.ofSeconds(2));
        TypedDurablePayload projected = projectStep.applyOneToOne(guarded).await().atMost(Duration.ofSeconds(2));

        JsonNode out = EXACT_JSON.readTree(projected.payload());
        assertEquals("ORD-1", out.get("orderId").textValue());
        assertEquals(new BigDecimal("3.33"), out.get("unitPrice").decimalValue());
        assertEquals(9007199254740995L, out.get("nextBigId").longValue(),
            "int64 above 2^53 must preserve full 64-bit precision");
        assertTrue(out.get("noteAbsent").booleanValue());
        assertTrue(out.get("refIsNull").booleanValue());
        assertEquals("none", out.get("noteLabel").textValue());
        assertFalse(out.has("optionalMemo"), "AbsentLit must omit key from JSON object (ADR-0016)");
        assertTrue(out.has("nullableAudit") && out.get("nullableAudit").isNull(),
            "NullLit must emit explicit JSON null (ADR-0016)");

        // 3. Route step producing a canonical union
        InlineStepContract routeContract = InlineStepContract.of(
            InlineStepKind.ROUTE,
            "it",
            "OrderCalc",
            "OrderDecision",
            new PureExpr.WhenExpr(
                List.of(new PureExpr.WhenBranch(
                    new PureExpr.BinaryOp(
                        PureExpr.BinaryOperator.GTE,
                        new PureExpr.FieldAccess(new PureExpr.VarRef("it"), "unitPrice"),
                        new PureExpr.DecimalLit(new BigDecimal("3.00"))),
                    new PureExpr.UnionConstruct(
                        "OrderDecision",
                        "approved",
                        new PureExpr.RecordConstruct("Approved", Map.of(
                            "orderId", new PureExpr.FieldAccess(new PureExpr.VarRef("it"), "orderId")))))),
                new PureExpr.UnionConstruct(
                    "OrderDecision",
                    "rejected",
                    new PureExpr.RecordConstruct("Rejected", Map.of(
                        "orderId", new PureExpr.FieldAccess(new PureExpr.VarRef("it"), "orderId"),
                        "reason", new PureExpr.StringLit("too cheap"))))),
            Optional.empty());

        CanonicalInlineExpressionStep routeStep = new CanonicalInlineExpressionStep(
            new CanonicalInlineExpressionStep.Spec(
                "route-order", 2, routeContract, "fp-OrderCalc", "fp-OrderDecision", catalogFp, catalogue));
        TypedDurablePayload routed = routeStep.applyOneToOne(projected).await().atMost(Duration.ofSeconds(2));
        JsonNode unionOut = EXACT_JSON.readTree(routed.payload());
        assertEquals("approved", unionOut.get("discriminator").textValue());
        assertEquals("ORD-1", unionOut.get("value").get("orderId").textValue());
    }

    @Test
    void parallelJoinStepExecutesArmsConcurrentlyAndValidatesCanonicalJoinPayload() throws Exception {
        Map<String, Map<String, Object>> canonicalTypes = sampleCanonicalTypes();
        CanonicalTypeCatalogue catalogue = CanonicalTypeCatalogue.fromCanonicalTypes(canonicalTypes);

        InlineStepContract leftArmExpr = InlineStepContract.of(
            InlineStepKind.PROJECT, "it", "OrderIn", "Approved",
            new PureExpr.RecordConstruct("Approved", Map.of(
                "orderId", new PureExpr.FieldAccess(new PureExpr.VarRef("it"), "orderId"))),
            Optional.empty());
        InlineStepContract rightArmExpr = InlineStepContract.of(
            InlineStepKind.PROJECT, "it", "OrderIn", "Rejected",
            new PureExpr.RecordConstruct("Rejected", Map.of(
                "orderId", new PureExpr.FieldAccess(new PureExpr.VarRef("it"), "orderId"),
                "reason", new PureExpr.BuiltinCall(PureExpr.Builtin.UPPER, List.of(
                    new PureExpr.FieldAccess(new PureExpr.VarRef("it"), "orderId"))))),
            Optional.empty());

        ParallelForkJoinContract parContract = ParallelForkJoinContract.of(
            "GatherViews",
            "OrderIn",
            "ParallelOrderViews",
            false,
            List.of(
                new ParallelArmContract("left", "gather-views.par.left", "OrderIn", "Approved", List.of(Map.of(
                    "name", "LeftProj",
                    "kind", "expression",
                    "input", "OrderIn",
                    "output", "Approved",
                    "cardinality", "ONE_TO_ONE",
                    "inlineExpression", PureExprCanonicalizer.toMap(leftArmExpr)))),
                new ParallelArmContract("right", "gather-views.par.right", "OrderIn", "Rejected", List.of(Map.of(
                    "name", "RightProj",
                    "kind", "expression",
                    "input", "OrderIn",
                    "output", "Rejected",
                    "cardinality", "ONE_TO_ONE",
                    "inlineExpression", PureExprCanonicalizer.toMap(rightArmExpr))))));

        CanonicalInlineExpressionStep leftStep = new CanonicalInlineExpressionStep(
            new CanonicalInlineExpressionStep.Spec(
                "left-proj", 0, leftArmExpr, "fp-OrderIn", "fp-Approved", "cat-fp-1", catalogue));
        CanonicalInlineExpressionStep rightStep = new CanonicalInlineExpressionStep(
            new CanonicalInlineExpressionStep.Spec(
                "right-proj", 0, rightArmExpr, "fp-OrderIn", "fp-Rejected", "cat-fp-1", catalogue));

        CanonicalParallelJoinStep parStep = new CanonicalParallelJoinStep(
            new CanonicalParallelJoinStep.Spec(
                "gather-views", 0, parContract, "fp-OrderIn", "fp-ParallelOrderViews", "cat-fp-1", catalogue,
                List.of(
                    new CanonicalParallelJoinStep.BoundArm("left", List.of(leftStep)),
                    new CanonicalParallelJoinStep.BoundArm("right", List.of(rightStep)))));

        TypedDurablePayload input = payload("OrderIn", "fp-OrderIn", "cat-fp-1",
            "{\"orderId\":\"ord-7\",\"total\":12.50,\"qty\":5,\"bigId\":42,\"nullableRef\":null}");
        TypedDurablePayload joined = parStep.applyOneToOne(input).await().atMost(Duration.ofSeconds(5));

        assertEquals("ParallelOrderViews", joined.canonicalTypeId());
        JsonNode root = EXACT_JSON.readTree(joined.payload());
        assertEquals("ord-7", root.get("left").get("orderId").textValue());
        assertEquals("ORD-7", root.get("right").get("reason").textValue());
    }

    @Test
    void preservesArmScopeThroughAsyncThreadHopAndDeferredSecondStepSubscription() throws Exception {
        Map<String, Map<String, Object>> canonicalTypes = sampleCanonicalTypes();
        CanonicalTypeCatalogue catalogue = CanonicalTypeCatalogue.fromCanonicalTypes(canonicalTypes);

        ParallelForkJoinContract parContract = ParallelForkJoinContract.of(
            "GatherAsync",
            "OrderIn",
            "ParallelOrderViews",
            false,
            List.of(
                new ParallelArmContract("left", "gather-async.par.left", "OrderIn", "Approved",
                    List.of(Map.of("name", "AsyncLeft"))),
                new ParallelArmContract("right", "gather-async.par.right", "OrderIn", "Rejected",
                    List.of(Map.of("name", "SyncRight")))));

        java.util.concurrent.atomic.AtomicReference<Optional<String>> observedArmScopeOnDeferredStep2 =
            new java.util.concurrent.atomic.AtomicReference<>(Optional.empty());
        java.util.concurrent.atomic.AtomicReference<Optional<org.pipelineframework.execution.PipelineExecutionContext>> observedExecOnDeferredStep2 =
            new java.util.concurrent.atomic.AtomicReference<>(Optional.empty());

        java.util.concurrent.ExecutorService asyncExecutor = java.util.concurrent.Executors.newSingleThreadExecutor(
            runnable -> new Thread(runnable, "tpf-test-async-arm"));
        org.pipelineframework.step.StepOneToOne<TypedDurablePayload, TypedDurablePayload> asyncStep1 = stepOf(value ->
            io.smallrye.mutiny.Uni.createFrom().completionStage(
                java.util.concurrent.CompletableFuture.supplyAsync(() -> {
                    // Simulate completing on a separate thread with no TPF thread-local context installed,
                    // avoiding ForkJoinPool.commonPool() whose workers can retain Quarkus test TCCLs.
                    org.pipelineframework.runtime.parallel.ParallelArmScopeHolder.clear();
                    org.pipelineframework.execution.PipelineExecutionContextHolder.clear();
                    return value;
                }, asyncExecutor)));
        org.pipelineframework.step.StepOneToOne<TypedDurablePayload, TypedDurablePayload> deferredStep2 = stepOf(value ->
            io.smallrye.mutiny.Uni.createFrom().deferred(() -> {
                observedArmScopeOnDeferredStep2.set(org.pipelineframework.runtime.parallel.ParallelArmScopeHolder.get());
                observedExecOnDeferredStep2.set(org.pipelineframework.execution.PipelineExecutionContextHolder.get());
                return io.smallrye.mutiny.Uni.createFrom().item(
                    payload("Approved", "fp-Approved", "cat-fp-1", "{\"orderId\":\"ord-async\"}"));
            }));
        org.pipelineframework.step.StepOneToOne<TypedDurablePayload, TypedDurablePayload> rightStep = stepOf(value ->
            io.smallrye.mutiny.Uni.createFrom().item(
                payload("Rejected", "fp-Rejected", "cat-fp-1", "{\"orderId\":\"ord-async\",\"reason\":\"ok\"}")));

        CanonicalParallelJoinStep parStep = new CanonicalParallelJoinStep(
            new CanonicalParallelJoinStep.Spec(
                "gather-async", 0, parContract, "fp-OrderIn", "fp-ParallelOrderViews", "cat-fp-1", catalogue,
                List.of(
                    new CanonicalParallelJoinStep.BoundArm("left", List.of(asyncStep1, deferredStep2)),
                    new CanonicalParallelJoinStep.BoundArm("right", List.of(rightStep)))));

        org.pipelineframework.execution.PipelineExecutionContext execCtx =
            new org.pipelineframework.execution.PipelineExecutionContext("tenant-async", "exec-async", 3);
        org.pipelineframework.execution.PipelineExecutionContextHolder.set(execCtx);
        try {
            TypedDurablePayload input = payload("OrderIn", "fp-OrderIn", "cat-fp-1",
                "{\"orderId\":\"ord-async\",\"total\":12.50,\"qty\":5,\"bigId\":42,\"nullableRef\":null}");
            TypedDurablePayload joined = parStep.applyOneToOne(input).await().atMost(Duration.ofSeconds(5));
            assertEquals("ParallelOrderViews", joined.canonicalTypeId());
            assertEquals(Optional.of("gather-async.par.left"), observedArmScopeOnDeferredStep2.get(),
                "Deferred step 2 must observe arm scope even after step 1 completes on an unrelated thread");
            assertEquals(Optional.of(execCtx), observedExecOnDeferredStep2.get(),
                "Deferred step 2 must observe execution context even after step 1 completes on an unrelated thread");
        } finally {
            asyncExecutor.shutdownNow();
            org.pipelineframework.execution.PipelineExecutionContextHolder.clear();
            org.pipelineframework.runtime.parallel.ParallelArmScopeHolder.clear();
        }
    }

    private static org.pipelineframework.step.StepOneToOne<TypedDurablePayload, TypedDurablePayload> stepOf(
        java.util.function.Function<TypedDurablePayload, io.smallrye.mutiny.Uni<TypedDurablePayload>> fn
    ) {
        class LambdaStep extends org.pipelineframework.step.ConfigurableStep
            implements org.pipelineframework.step.StepOneToOne<TypedDurablePayload, TypedDurablePayload> {
            @Override
            public io.smallrye.mutiny.Uni<TypedDurablePayload> applyOneToOne(TypedDurablePayload in) {
                return fn.apply(in);
            }
        }
        return new LambdaStep();
    }

    private static TypedDurablePayload payload(String typeId, String fp, String catalogFp, String json) {
        return new TypedDurablePayload(
            typeId, fp, catalogFp,
            JsonDurablePayloadCodec.ENCODING, JsonDurablePayloadCodec.ENCODING_VERSION,
            json.getBytes(StandardCharsets.UTF_8));
    }

    private static Map<String, Map<String, Object>> sampleCanonicalTypes() {
        Map<String, Map<String, Object>> types = new LinkedHashMap<>();
        types.put("OrderIn", Map.of(
            "definitionFingerprint", "fp-OrderIn",
            "definition", Map.of(
                "kind", "record", "id", "OrderIn",
                "fields", List.of(
                    scalarField("orderId", "string", "REQUIRED", "NON_NULL"),
                    scalarField("total", "decimal", "REQUIRED", "NON_NULL"),
                    scalarField("qty", "int64", "REQUIRED", "NON_NULL"),
                    scalarField("bigId", "int64", "REQUIRED", "NON_NULL"),
                    scalarField("note", "string", "OPTIONAL", "NON_NULL"),
                    scalarField("nullableRef", "string", "REQUIRED", "NULLABLE")))));
        types.put("OrderCalc", Map.of(
            "definitionFingerprint", "fp-OrderCalc",
            "definition", Map.of(
                "kind", "record", "id", "OrderCalc",
                "fields", List.of(
                    scalarField("orderId", "string", "REQUIRED", "NON_NULL"),
                    scalarField("unitPrice", "decimal", "REQUIRED", "NON_NULL"),
                    scalarField("nextBigId", "int64", "REQUIRED", "NON_NULL"),
                    scalarField("noteAbsent", "bool", "REQUIRED", "NON_NULL"),
                    scalarField("refIsNull", "bool", "REQUIRED", "NON_NULL"),
                    scalarField("noteLabel", "string", "REQUIRED", "NON_NULL"),
                    scalarField("optionalMemo", "string", "OPTIONAL", "NON_NULL"),
                    scalarField("nullableAudit", "string", "REQUIRED", "NULLABLE")))));
        types.put("Approved", Map.of(
            "definitionFingerprint", "fp-Approved",
            "definition", Map.of(
                "kind", "record", "id", "Approved",
                "fields", List.of(scalarField("orderId", "string", "REQUIRED", "NON_NULL")))));
        types.put("Rejected", Map.of(
            "definitionFingerprint", "fp-Rejected",
            "definition", Map.of(
                "kind", "record", "id", "Rejected",
                "fields", List.of(
                    scalarField("orderId", "string", "REQUIRED", "NON_NULL"),
                    scalarField("reason", "string", "REQUIRED", "NON_NULL")))));
        types.put("OrderDecision", Map.of(
            "definitionFingerprint", "fp-OrderDecision",
            "definition", Map.of(
                "kind", "union", "id", "OrderDecision",
                "variants", List.of(
                    Map.of("discriminator", "approved", "payload", Map.of("kind", "named", "id", "Approved")),
                    Map.of("discriminator", "rejected", "payload", Map.of("kind", "named", "id", "Rejected"))))));
        types.put("ParallelOrderViews", Map.of(
            "definitionFingerprint", "fp-ParallelOrderViews",
            "definition", Map.of(
                "kind", "record", "id", "ParallelOrderViews",
                "fields", List.of(
                    namedField("left", "Approved"),
                    namedField("right", "Rejected")))));
        return types;
    }

    private static Map<String, Object> scalarField(String name, String scalar, String presence, String nullability) {
        return Map.of(
            "name", name,
            "type", Map.of("kind", "scalar", "id", scalar),
            "presence", presence,
            "nullability", nullability,
            "repeated", false);
    }

    private static Map<String, Object> namedField(String name, String target) {
        return Map.of(
            "name", name,
            "type", Map.of("kind", "named", "id", target),
            "presence", "REQUIRED",
            "nullability", "NON_NULL",
            "repeated", false);
    }
}
