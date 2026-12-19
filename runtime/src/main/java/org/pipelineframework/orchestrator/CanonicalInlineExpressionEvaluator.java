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

import java.math.BigDecimal;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;

import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.node.JsonNodeFactory;
import tools.jackson.databind.node.ObjectNode;
import org.pipelineframework.config.expression.PureExpr;
import org.pipelineframework.step.NonRetryableException;
import org.pipelineframework.type.CanonicalTypeCatalogue;

/**
 * Total, deterministic in-engine evaluator for {@link PureExpr} over canonical Jackson 3
 * {@link JsonNode} values (ADR-0097).
 *
 * <p>Preserves ADR-0016 tri-state field semantics (absent key vs explicit JSON {@code null} vs
 * concrete value), exact 64-bit signed integer arithmetic, and arbitrary-precision
 * {@link BigDecimal} arithmetic without floating-point coercion.</p>
 */
public final class CanonicalInlineExpressionEvaluator {

    private static final ObjectMapper EXACT_JSON = CanonicalTypeCatalogue.exactJsonMapper();
    private static final JsonNodeFactory NODES = EXACT_JSON.getNodeFactory();

    private CanonicalInlineExpressionEvaluator() {
    }

    /**
     * Tri-state evaluation result mirroring ADR-0016 presence and nullability distinctions.
     */
    public sealed interface EvalValue permits EvalValue.Absent, EvalValue.NullVal, EvalValue.JsonVal {
        record Absent() implements EvalValue {}
        record NullVal() implements EvalValue {}
        record JsonVal(JsonNode node) implements EvalValue {
            public JsonVal {
                Objects.requireNonNull(node, "node must not be null");
                if (node.isNull() || node.isMissingNode()) {
                    throw new IllegalArgumentException("JsonVal must wrap a concrete non-null JsonNode");
                }
            }
        }
    }

    /**
     * Wraps a root JSON value into an {@link EvalValue}.
     *
     * @param node root JSON node
     * @return wrapped evaluation value
     */
    public static EvalValue fromJson(JsonNode node) {
        if (node == null || node.isMissingNode()) {
            return new EvalValue.Absent();
        }
        if (node.isNull()) {
            return new EvalValue.NullVal();
        }
        return new EvalValue.JsonVal(node);
    }

    /**
     * Evaluates a {@link PureExpr} and returns its tri-state {@link EvalValue}.
     *
     * @param expr pure expression AST
     * @param env bound immutable variable environment
     * @return tri-state result
     */
    public static EvalValue evaluate(PureExpr expr, Map<String, EvalValue> env) {
        Objects.requireNonNull(expr, "expr must not be null");
        Objects.requireNonNull(env, "env must not be null");

        return switch (expr) {
            case PureExpr.VarRef varRef -> {
                EvalValue bound = env.get(varRef.name());
                if (bound == null) {
                    throw new NonRetryableException("Unbound inline expression variable '" + varRef.name() + "'");
                }
                yield bound;
            }
            case PureExpr.FieldAccess fa -> evalFieldAccess(fa, env);
            case PureExpr.StringLit lit -> new EvalValue.JsonVal(EXACT_JSON.valueToTree(lit.value()));
            case PureExpr.IntLit lit -> new EvalValue.JsonVal(NODES.numberNode(lit.value()));
            case PureExpr.DecimalLit lit -> new EvalValue.JsonVal(NODES.numberNode(lit.value()));
            case PureExpr.BoolLit lit -> new EvalValue.JsonVal(NODES.booleanNode(lit.value()));
            case PureExpr.NullLit ignored -> new EvalValue.NullVal();
            case PureExpr.AbsentLit ignored -> new EvalValue.Absent();
            case PureExpr.PresenceCheck check -> evalPresenceCheck(check, env);
            case PureExpr.Coalesce coalesce -> {
                EvalValue primary = evaluate(coalesce.primary(), env);
                yield primary instanceof EvalValue.JsonVal ? primary : evaluate(coalesce.fallback(), env);
            }
            case PureExpr.UnaryOp unary -> evalUnary(unary, env);
            case PureExpr.BinaryOp binary -> evalBinary(binary, env);
            case PureExpr.DecimalDivide div -> evalDecimalDivide(div, env);
            case PureExpr.RecordConstruct rec -> evalRecord(rec, env);
            case PureExpr.UnionConstruct union -> evalUnion(union, env);
            case PureExpr.WrapperConstruct wrapper -> evaluate(wrapper.value(), env);
            case PureExpr.WhenExpr when -> evalWhen(when, env);
            case PureExpr.BuiltinCall call -> evalBuiltin(call, env);
        };
    }

    /**
     * Evaluates an expression expected to produce a concrete JSON node.
     *
     * @param expr pure expression AST
     * @param env bound variable environment
     * @return concrete JSON node
     */
    public static JsonNode evaluateJson(PureExpr expr, Map<String, EvalValue> env) {
        EvalValue value = evaluate(expr, env);
        return switch (value) {
            case EvalValue.JsonVal jv -> jv.node();
            case EvalValue.NullVal ignored -> NODES.nullNode();
            case EvalValue.Absent ignored ->
                throw new NonRetryableException("Inline expression evaluated to absent where a value is required");
        };
    }

    /**
     * Evaluates an expression expected to produce a boolean predicate.
     *
     * @param expr boolean expression
     * @param env bound variable environment
     * @return boolean result
     */
    public static boolean evaluateBoolean(PureExpr expr, Map<String, EvalValue> env) {
        return asBoolean(evaluate(expr, env));
    }

    /**
     * Evaluates an expression expected to produce a string value.
     *
     * @param expr string expression
     * @param env bound variable environment
     * @return string result
     */
    public static String evaluateString(PureExpr expr, Map<String, EvalValue> env) {
        return asString(evaluate(expr, env));
    }

    private static EvalValue evalFieldAccess(PureExpr.FieldAccess fa, Map<String, EvalValue> env) {
        EvalValue target = evaluate(fa.target(), env);
        if (target instanceof EvalValue.Absent || target instanceof EvalValue.NullVal) {
            return new EvalValue.Absent();
        }
        JsonNode node = ((EvalValue.JsonVal) target).node();
        if (node.isObject()) {
            if (!node.has(fa.field())) {
                return new EvalValue.Absent();
            }
            JsonNode child = node.get(fa.field());
            if (child == null || child.isNull()) {
                return new EvalValue.NullVal();
            }
            return new EvalValue.JsonVal(child);
        }
        if ("value".equals(fa.field())) {
            return target;
        }
        throw new NonRetryableException(
            "Cannot access field '" + fa.field() + "' on non-object JSON node of type " + node.getNodeType());
    }

    private static EvalValue evalPresenceCheck(PureExpr.PresenceCheck check, Map<String, EvalValue> env) {
        EvalValue target = evaluate(check.target(), env);
        boolean result = switch (check.kind()) {
            case PRESENT -> target instanceof EvalValue.JsonVal;
            case ABSENT -> target instanceof EvalValue.Absent;
            case IS_NULL -> target instanceof EvalValue.NullVal;
        };
        return new EvalValue.JsonVal(NODES.booleanNode(result));
    }

    private static EvalValue evalUnary(PureExpr.UnaryOp unary, Map<String, EvalValue> env) {
        EvalValue operand = evaluate(unary.operand(), env);
        return switch (unary.op()) {
            case NOT -> new EvalValue.JsonVal(NODES.booleanNode(!asBoolean(operand)));
            case NEGATE -> {
                JsonNode node = requireJson(operand, "unary negate");
                if (node.isIntegralNumber() && node.canConvertToLong()) {
                    try {
                        yield new EvalValue.JsonVal(NODES.numberNode(Math.negateExact(node.longValue())));
                    } catch (ArithmeticException overflow) {
                        throw new NonRetryableException("Integer overflow negating " + node.longValue(), overflow);
                    }
                }
                yield new EvalValue.JsonVal(NODES.numberNode(asDecimal(operand).negate()));
            }
        };
    }

    private static EvalValue evalBinary(PureExpr.BinaryOp binary, Map<String, EvalValue> env) {
        // Short-circuit logical operators first to honor OB-4 presence narrowing.
        if (binary.op() == PureExpr.BinaryOperator.AND) {
            boolean left = asBoolean(evaluate(binary.left(), env));
            return new EvalValue.JsonVal(NODES.booleanNode(left && asBoolean(evaluate(binary.right(), env))));
        }
        if (binary.op() == PureExpr.BinaryOperator.OR) {
            boolean left = asBoolean(evaluate(binary.left(), env));
            return new EvalValue.JsonVal(NODES.booleanNode(left || asBoolean(evaluate(binary.right(), env))));
        }

        EvalValue left = evaluate(binary.left(), env);
        EvalValue right = evaluate(binary.right(), env);
        return switch (binary.op()) {
            case EQ -> new EvalValue.JsonVal(NODES.booleanNode(valuesEqual(left, right)));
            case NEQ -> new EvalValue.JsonVal(NODES.booleanNode(!valuesEqual(left, right)));
            case LT -> new EvalValue.JsonVal(NODES.booleanNode(compareValues(left, right) < 0));
            case LTE -> new EvalValue.JsonVal(NODES.booleanNode(compareValues(left, right) <= 0));
            case GT -> new EvalValue.JsonVal(NODES.booleanNode(compareValues(left, right) > 0));
            case GTE -> new EvalValue.JsonVal(NODES.booleanNode(compareValues(left, right) >= 0));
            case ADD -> evalArithmetic(left, right, PureExpr.BinaryOperator.ADD);
            case SUB -> evalArithmetic(left, right, PureExpr.BinaryOperator.SUB);
            case MUL -> evalArithmetic(left, right, PureExpr.BinaryOperator.MUL);
            case AND, OR -> throw new IllegalStateException("Handled above");
        };
    }

    private static EvalValue evalArithmetic(EvalValue left, EvalValue right, PureExpr.BinaryOperator op) {
        JsonNode ln = requireJson(left, op.name());
        JsonNode rn = requireJson(right, op.name());
        if (ln.isIntegralNumber() && rn.isIntegralNumber() && ln.canConvertToLong() && rn.canConvertToLong()) {
            long l = ln.longValue();
            long r = rn.longValue();
            try {
                long result = switch (op) {
                    case ADD -> Math.addExact(l, r);
                    case SUB -> Math.subtractExact(l, r);
                    case MUL -> Math.multiplyExact(l, r);
                    default -> throw new IllegalStateException("Unexpected arithmetic op " + op);
                };
                return new EvalValue.JsonVal(NODES.numberNode(result));
            } catch (ArithmeticException overflow) {
                throw new NonRetryableException("Integer overflow in " + op + "(" + l + ", " + r + ")", overflow);
            }
        }
        BigDecimal ld = asDecimal(left);
        BigDecimal rd = asDecimal(right);
        BigDecimal result = switch (op) {
            case ADD -> ld.add(rd);
            case SUB -> ld.subtract(rd);
            case MUL -> ld.multiply(rd);
            default -> throw new IllegalStateException("Unexpected arithmetic op " + op);
        };
        return new EvalValue.JsonVal(NODES.numberNode(result));
    }

    private static EvalValue evalDecimalDivide(PureExpr.DecimalDivide div, Map<String, EvalValue> env) {
        BigDecimal num = asDecimal(evaluate(div.numerator(), env));
        BigDecimal den = asDecimal(evaluate(div.denominator(), env));
        if (den.compareTo(BigDecimal.ZERO) == 0) {
            throw new NonRetryableException("Division by zero in inline decimal expression");
        }
        return new EvalValue.JsonVal(NODES.numberNode(num.divide(den, div.scale(), div.roundingMode())));
    }

    private static EvalValue evalRecord(PureExpr.RecordConstruct rec, Map<String, EvalValue> env) {
        ObjectNode out = EXACT_JSON.createObjectNode();
        for (Map.Entry<String, PureExpr> entry : rec.fields().entrySet()) {
            EvalValue fieldVal = evaluate(entry.getValue(), env);
            switch (fieldVal) {
                case EvalValue.Absent ignored -> {
                    // Omit key to preserve ADR-0016 absent state.
                }
                case EvalValue.NullVal ignored -> out.putNull(entry.getKey());
                case EvalValue.JsonVal jv -> out.set(entry.getKey(), jv.node());
            }
        }
        return new EvalValue.JsonVal(out);
    }

    private static EvalValue evalUnion(PureExpr.UnionConstruct union, Map<String, EvalValue> env) {
        EvalValue payload = evaluate(union.value(), env);
        JsonNode payloadNode = requireJson(payload, "union '" + union.unionTypeName() + "." + union.discriminator() + "'");
        ObjectNode out = EXACT_JSON.createObjectNode();
        out.put("discriminator", union.discriminator());
        out.set("value", payloadNode);
        return new EvalValue.JsonVal(out);
    }

    private static EvalValue evalWhen(PureExpr.WhenExpr when, Map<String, EvalValue> env) {
        for (PureExpr.WhenBranch branch : when.branches()) {
            if (asBoolean(evaluate(branch.condition(), env))) {
                return evaluate(branch.result(), env);
            }
        }
        return evaluate(when.otherwise(), env);
    }

    private static EvalValue evalBuiltin(PureExpr.BuiltinCall call, Map<String, EvalValue> env) {
        return switch (call.builtin()) {
            case LEN -> {
                JsonNode arg = requireJson(evaluate(call.args().get(0), env), "len");
                long length = arg.isTextual()
                    ? arg.textValue().length()
                    : arg.isArray()
                        ? arg.size()
                        : failBuiltin("len expects string or list, got " + arg.getNodeType());
                yield new EvalValue.JsonVal(NODES.numberNode(length));
            }
            case IS_EMPTY -> {
                JsonNode arg = requireJson(evaluate(call.args().get(0), env), "isEmpty");
                boolean empty = arg.isTextual()
                    ? arg.textValue().isEmpty()
                    : arg.isArray()
                        ? arg.isEmpty()
                        : failBuiltin("isEmpty expects string or list, got " + arg.getNodeType());
                yield new EvalValue.JsonVal(NODES.booleanNode(empty));
            }
            case CONCAT -> {
                StringBuilder sb = new StringBuilder();
                for (PureExpr argExpr : call.args()) {
                    sb.append(stringify(evaluate(argExpr, env)));
                }
                yield new EvalValue.JsonVal(EXACT_JSON.valueToTree(sb.toString()));
            }
            case CONTAINS -> {
                JsonNode container = requireJson(evaluate(call.args().get(0), env), "contains");
                EvalValue needle = evaluate(call.args().get(1), env);
                boolean found;
                if (container.isTextual()) {
                    found = container.textValue().contains(asString(needle));
                } else if (container.isArray()) {
                    found = false;
                    for (JsonNode elem : container) {
                        if (valuesEqual(fromJson(elem), needle)) {
                            found = true;
                            break;
                        }
                    }
                } else {
                    throw new NonRetryableException("contains expects string or list, got " + container.getNodeType());
                }
                yield new EvalValue.JsonVal(NODES.booleanNode(found));
            }
            case TRIM -> new EvalValue.JsonVal(EXACT_JSON.valueToTree(asString(evaluate(call.args().get(0), env)).trim()));
            case LOWER -> new EvalValue.JsonVal(
                EXACT_JSON.valueToTree(asString(evaluate(call.args().get(0), env)).toLowerCase(Locale.ROOT)));
            case UPPER -> new EvalValue.JsonVal(
                EXACT_JSON.valueToTree(asString(evaluate(call.args().get(0), env)).toUpperCase(Locale.ROOT)));
            case ABS -> {
                EvalValue arg = evaluate(call.args().get(0), env);
                JsonNode node = requireJson(arg, "abs");
                if (node.isIntegralNumber() && node.canConvertToLong()) {
                    try {
                        yield new EvalValue.JsonVal(NODES.numberNode(Math.absExact(node.longValue())));
                    } catch (ArithmeticException overflow) {
                        throw new NonRetryableException("Integer overflow in abs(" + node.longValue() + ")", overflow);
                    }
                }
                yield new EvalValue.JsonVal(NODES.numberNode(asDecimal(arg).abs()));
            }
            case MIN -> {
                EvalValue a = evaluate(call.args().get(0), env);
                EvalValue b = evaluate(call.args().get(1), env);
                yield compareValues(a, b) <= 0 ? a : b;
            }
            case MAX -> {
                EvalValue a = evaluate(call.args().get(0), env);
                EvalValue b = evaluate(call.args().get(1), env);
                yield compareValues(a, b) >= 0 ? a : b;
            }
            case TO_STRING -> new EvalValue.JsonVal(EXACT_JSON.valueToTree(stringify(evaluate(call.args().get(0), env))));
        };
    }

    private static boolean valuesEqual(EvalValue left, EvalValue right) {
        if (left instanceof EvalValue.Absent && right instanceof EvalValue.Absent) {
            return true;
        }
        if (left instanceof EvalValue.NullVal && right instanceof EvalValue.NullVal) {
            return true;
        }
        if (!(left instanceof EvalValue.JsonVal lv) || !(right instanceof EvalValue.JsonVal rv)) {
            return false;
        }
        JsonNode ln = lv.node();
        JsonNode rn = rv.node();
        if (ln.isNumber() && rn.isNumber()) {
            if (ln.isIntegralNumber() && rn.isIntegralNumber() && ln.canConvertToLong() && rn.canConvertToLong()) {
                return ln.longValue() == rn.longValue();
            }
            return asDecimal(left).compareTo(asDecimal(right)) == 0;
        }
        if (ln.isTextual() && rn.isTextual()) {
            return ln.textValue().equals(rn.textValue());
        }
        if (ln.isBoolean() && rn.isBoolean()) {
            return ln.booleanValue() == rn.booleanValue();
        }
        return ln.equals(rn);
    }

    private static int compareValues(EvalValue left, EvalValue right) {
        JsonNode ln = requireJson(left, "comparison");
        JsonNode rn = requireJson(right, "comparison");
        if (ln.isTextual() && rn.isTextual()) {
            return ln.textValue().compareTo(rn.textValue());
        }
        if (ln.isNumber() && rn.isNumber()) {
            if (ln.isIntegralNumber() && rn.isIntegralNumber() && ln.canConvertToLong() && rn.canConvertToLong()) {
                return Long.compare(ln.longValue(), rn.longValue());
            }
            return asDecimal(left).compareTo(asDecimal(right));
        }
        throw new NonRetryableException(
            "Cannot compare JSON values of types " + ln.getNodeType() + " and " + rn.getNodeType());
    }

    private static boolean asBoolean(EvalValue value) {
        JsonNode node = requireJson(value, "boolean");
        if (!node.isBoolean()) {
            throw new NonRetryableException("Expected boolean value, got " + node.getNodeType());
        }
        return node.booleanValue();
    }

    private static String asString(EvalValue value) {
        JsonNode node = requireJson(value, "string");
        if (!node.isTextual()) {
            throw new NonRetryableException("Expected string value, got " + node.getNodeType());
        }
        return node.textValue();
    }

    private static BigDecimal asDecimal(EvalValue value) {
        JsonNode node = requireJson(value, "numeric");
        if (!node.isNumber()) {
            throw new NonRetryableException("Expected numeric value, got " + node.getNodeType());
        }
        if (node.isBigDecimal()) {
            return node.decimalValue();
        }
        if (node.isIntegralNumber() && node.canConvertToLong()) {
            return BigDecimal.valueOf(node.longValue());
        }
        return new BigDecimal(node.asText());
    }

    private static String stringify(EvalValue value) {
        return switch (value) {
            case EvalValue.Absent ignored -> "";
            case EvalValue.NullVal ignored -> "null";
            case EvalValue.JsonVal jv -> {
                JsonNode n = jv.node();
                if (n.isTextual()) {
                    yield n.textValue();
                }
                if (n.isBigDecimal()) {
                    yield n.decimalValue().toPlainString();
                }
                if (n.isIntegralNumber() && n.canConvertToLong()) {
                    yield Long.toString(n.longValue());
                }
                if (n.isBoolean()) {
                    yield Boolean.toString(n.booleanValue());
                }
                yield n.toString();
            }
        };
    }

    private static JsonNode requireJson(EvalValue value, String context) {
        if (value instanceof EvalValue.JsonVal jv) {
            return jv.node();
        }
        throw new NonRetryableException("Unexpected " + value.getClass().getSimpleName() + " in " + context);
    }

    private static <T> T failBuiltin(String message) {
        throw new NonRetryableException(message);
    }
}
