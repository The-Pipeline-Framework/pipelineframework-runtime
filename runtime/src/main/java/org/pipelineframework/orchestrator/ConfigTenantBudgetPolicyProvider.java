package org.pipelineframework.orchestrator;

import java.time.Duration;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.OptionalLong;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;

import io.smallrye.mutiny.Uni;

/**
 * Default {@link TenantBudgetPolicyProvider} backed by {@link PipelineOrchestratorBudgetsConfig}.
 * Combines regional defaults/hard ceilings with optional declarative per-tenant overrides.
 */
@ApplicationScoped
public class ConfigTenantBudgetPolicyProvider implements TenantBudgetPolicyProvider {

    @Inject
    PipelineOrchestratorBudgetsConfig budgetsConfig;

    public ConfigTenantBudgetPolicyProvider() {
    }

    public ConfigTenantBudgetPolicyProvider(PipelineOrchestratorBudgetsConfig budgetsConfig) {
        this.budgetsConfig = budgetsConfig;
    }

    @Override
    public String providerName() {
        return "config";
    }

    @Override
    public int priority() {
        return -100;
    }

    @Override
    public Uni<TenantBudgetPolicy> resolve(String tenantId, Optional<String> scopeId) {
        Objects.requireNonNull(tenantId, "tenantId must not be null");
        Optional<String> effectiveScope = Objects.requireNonNull(scopeId, "scopeId must not be null");
        return Uni.createFrom().item(() -> resolveSync(tenantId, effectiveScope));
    }

    TenantBudgetPolicy resolveSync(String tenantId, Optional<String> scopeId) {
        PipelineOrchestratorBudgetsConfig budgets = budgetsConfig;
        if (budgets == null) {
            return TenantBudgetPolicy.builder(tenantId).scopeId(scopeId).build();
        }
        Map<String, PipelineOrchestratorBudgetsConfig.TenantBudgetOverrideConfig> overrides = budgets.tenants();
        PipelineOrchestratorBudgetsConfig.TenantBudgetOverrideConfig override =
            overrides == null ? null : overrides.get(tenantId);

        TenantAdmissionState admissionState = override != null && override.admissionState() != null
            ? override.admissionState()
            : TenantAdmissionState.ACTIVE;
        Optional<String> resolvedScope = override != null && override.scopeId() != null && override.scopeId().isPresent()
            ? override.scopeId()
            : (scopeId.isPresent() ? scopeId : safeOptional(budgets.scopeId()));

        OptionalLong maxWallMs = mergeLong(budgets.maxWindowWorkerWallMs(),
            override == null ? null : override.maxWindowWorkerWallMs());
        OptionalLong maxMbMs = mergeLong(budgets.maxWindowWorkerMbMs(),
            override == null ? null : override.maxWindowWorkerMbMs());
        OptionalLong maxItems = mergeLong(budgets.maxWindowFinishedItems(),
            override == null ? null : override.maxWindowFinishedItems());
        OptionalLong maxTransitions = mergeLong(budgets.maxWindowTransitions(),
            override == null ? null : override.maxWindowTransitions());
        OptionalInt maxSteps = mergePositiveInt(budgets.maxStepsPerExecution(),
            override == null ? null : override.maxStepsPerExecution());
        OptionalInt maxRetries = mergeNonNegativeInt(budgets.maxRetriesPerStep(),
            override == null ? null : override.maxRetriesPerStep());
        OptionalInt maxConsecutiveFailures = mergePositiveInt(budgets.maxConsecutiveFailures(),
            override == null ? null : override.maxConsecutiveFailures());
        Optional<Duration> tenantPause = override == null || override.consecutiveFailurePauseDuration() == null
            ? Optional.empty()
            : override.consecutiveFailurePauseDuration().filter(d -> !d.isZero() && !d.isNegative());
        Optional<Duration> pauseDuration = tenantPause.isPresent()
            ? tenantPause
            : Optional.ofNullable(budgets.consecutiveFailurePauseDuration())
                .filter(d -> !d.isZero() && !d.isNegative());
        OptionalInt maxInFlight = override == null
            ? OptionalInt.empty()
            : positiveInt(override.maxInFlightTransitions());
        Optional<Duration> maxStepTimeout = override == null || override.maxStepTimeout() == null
            ? Optional.empty()
            : override.maxStepTimeout().filter(d -> !d.isZero() && !d.isNegative());

        int regionalPayloadCap = budgets.maxTransitionPayloadBytes();
        OptionalInt regionalCapOpt = regionalPayloadCap > 0 ? OptionalInt.of(regionalPayloadCap) : OptionalInt.empty();
        OptionalInt tenantCapOpt = override == null ? OptionalInt.empty() : positiveInt(override.maxTransitionPayloadBytes());
        OptionalInt effectivePayloadCap = clampPositiveInt(regionalCapOpt, tenantCapOpt);

        int regionalMem = budgets.defaultWorkerMemoryMb();
        OptionalInt defaultMem = override != null && override.defaultWorkerMemoryMb() != null
            && override.defaultWorkerMemoryMb().isPresent() && override.defaultWorkerMemoryMb().get() > 0
            ? OptionalInt.of(override.defaultWorkerMemoryMb().get())
            : (regionalMem > 0 ? OptionalInt.of(regionalMem) : OptionalInt.empty());

        return new TenantBudgetPolicy(
            tenantId,
            resolvedScope,
            admissionState,
            maxWallMs,
            maxMbMs,
            maxItems,
            maxTransitions,
            maxSteps,
            maxRetries,
            maxConsecutiveFailures,
            pauseDuration,
            maxInFlight,
            maxStepTimeout,
            effectivePayloadCap,
            defaultMem);
    }

    private static Optional<String> safeOptional(Optional<String> value) {
        return value == null ? Optional.empty() : value;
    }

    private static OptionalLong mergeLong(Optional<Long> regional, Optional<Long> tenant) {
        OptionalLong reg = positiveLong(regional);
        OptionalLong ten = positiveLong(tenant);
        if (reg.isPresent() && ten.isPresent()) {
            return OptionalLong.of(Math.min(reg.getAsLong(), ten.getAsLong()));
        }
        return ten.isPresent() ? ten : reg;
    }

    private static OptionalInt mergePositiveInt(Optional<Integer> regional, Optional<Integer> tenant) {
        return clampPositiveInt(positiveInt(regional), positiveInt(tenant));
    }

    private static OptionalInt clampPositiveInt(OptionalInt regional, OptionalInt tenant) {
        if (regional.isPresent() && tenant.isPresent()) {
            return OptionalInt.of(Math.min(regional.getAsInt(), tenant.getAsInt()));
        }
        return tenant.isPresent() ? tenant : regional;
    }

    private static OptionalInt mergeNonNegativeInt(Optional<Integer> regional, Optional<Integer> tenant) {
        OptionalInt reg = nonNegativeInt(regional);
        OptionalInt ten = nonNegativeInt(tenant);
        if (reg.isPresent() && ten.isPresent()) {
            return OptionalInt.of(Math.min(reg.getAsInt(), ten.getAsInt()));
        }
        return ten.isPresent() ? ten : reg;
    }

    private static OptionalLong positiveLong(Optional<Long> value) {
        if (value == null || value.isEmpty() || value.get() <= 0L) {
            return OptionalLong.empty();
        }
        return OptionalLong.of(value.get());
    }

    private static OptionalInt positiveInt(Optional<Integer> value) {
        if (value == null || value.isEmpty() || value.get() <= 0) {
            return OptionalInt.empty();
        }
        return OptionalInt.of(value.get());
    }

    private static OptionalInt nonNegativeInt(Optional<Integer> value) {
        if (value == null || value.isEmpty() || value.get() < 0) {
            return OptionalInt.empty();
        }
        return OptionalInt.of(value.get());
    }
}
