package org.pipelineframework.orchestrator;

import java.time.Duration;
import java.util.Map;
import java.util.Optional;

import io.quarkus.arc.Unremovable;
import io.smallrye.config.ConfigMapping;
import io.smallrye.config.WithDefault;
import io.smallrye.config.WithName;

/**
 * Multi-tenant execution budget, runaway safety, payload cap, and step usage telemetry settings.
 */
@ConfigMapping(prefix = "pipeline.orchestrator.budgets")
@Unremovable
public interface PipelineOrchestratorBudgetsConfig {

    /**
     * Tenant usage store provider name ({@code in-memory} or {@code dynamo}).
     *
     * @return usage store provider name
     */
    @WithName("usage-store")
    @WithDefault("in-memory")
    String usageStore();

    /**
     * Tenant budget policy provider name ({@code config} or custom CDI provider).
     *
     * @return policy provider name
     */
    @WithName("policy-provider")
    @WithDefault("config")
    String policyProvider();

    /**
     * Step usage sink provider name ({@code noop}, {@code structured}, or custom CDI provider).
     *
     * @return usage sink provider name
     */
    @WithName("usage-sink")
    @WithDefault("noop")
    String usageSink();

    /**
     * Optional deployment/environment scope identifier stamped onto {@link StepUsageRecord#scopeId()}.
     *
     * @return optional scope id
     */
    @WithName("scope-id")
    Optional<String> scopeId();

    /**
     * Enables DynamoDB {@code TransactWriteItems} per-step immutable ledger items alongside the monthly
     * summary rollup (4 WCU/step). Default {@code false} uses the lean 1 WCU/step rollup-only path while
     * {@link StepUsageSink} emits the immutable {@link StepUsageRecord}.
     *
     * @return true to write immutable STEP# items to DynamoDB
     */
    @WithName("dynamo-step-ledger-enabled")
    @WithDefault("false")
    boolean dynamoStepLedgerEnabled();

    /**
     * Retention TTL in days for DynamoDB tenant usage items.
     *
     * @return TTL days
     */
    @WithName("usage-ttl-days")
    @WithDefault("90")
    int usageTtlDays();

    /**
     * Default deployment-owned worker memory attribution in MB when target metadata does not specify it.
     *
     * @return default worker memory in MB
     */
    @WithName("default-worker-memory-mb")
    @WithDefault("512")
    int defaultWorkerMemoryMb();

    /**
     * Regional default maximum windowed worker wall milliseconds per tenant (empty = unbounded).
     *
     * @return optional max worker wall ms
     */
    @WithName("max-window-worker-wall-ms")
    Optional<Long> maxWindowWorkerWallMs();

    /**
     * Regional default maximum windowed worker compute in exact MB-ms per tenant (empty = unbounded).
     *
     * @return optional max worker MB-ms
     */
    @WithName("max-window-worker-mb-ms")
    Optional<Long> maxWindowWorkerMbMs();

    /**
     * Regional default maximum windowed finished items per tenant (empty = unbounded).
     *
     * @return optional max finished items
     */
    @WithName("max-window-finished-items")
    Optional<Long> maxWindowFinishedItems();

    /**
     * Regional default maximum windowed transitions per tenant (empty = unbounded).
     *
     * @return optional max transitions
     */
    @WithName("max-window-transitions")
    Optional<Long> maxWindowTransitions();

    /**
     * Regional default maximum executed step transitions per single execution (empty = unbounded).
     *
     * @return optional max steps per execution
     */
    @WithName("max-steps-per-execution")
    Optional<Integer> maxStepsPerExecution();

    /**
     * Regional default maximum retries per step (empty = fallback to {@code pipeline.orchestrator.max-retries}).
     *
     * @return optional max retries per step
     */
    @WithName("max-retries-per-step")
    Optional<Integer> maxRetriesPerStep();

    /**
     * Regional default consecutive-failure threshold that triggers tenant auto-pause (empty = disabled).
     *
     * @return optional consecutive-failure threshold
     */
    @WithName("max-consecutive-failures")
    Optional<Integer> maxConsecutiveFailures();

    /**
     * Duration for which consecutive-failure auto-pause remains active unless cleared by an operator.
     *
     * @return auto-pause duration
     */
    @WithName("consecutive-failure-pause-duration")
    @WithDefault("PT15M")
    Duration consecutiveFailurePauseDuration();

    /**
     * Hard maximum UTF-8 byte size for transition payloads at ingress, dispatch, and step return.
     * Defaults to 64 KiB ({@code 65536} bytes). Zero disables the cap.
     *
     * @return max transition payload bytes
     */
    @WithName("max-transition-payload-bytes")
    @WithDefault("65536")
    int maxTransitionPayloadBytes();

    /**
     * Optional per-tenant declarative budget overrides keyed by tenant id.
     *
     * @return per-tenant override map
     */
    @WithName("tenants")
    Map<String, TenantBudgetOverrideConfig> tenants();

    /**
     * Declarative per-tenant budget override configuration.
     */
    interface TenantBudgetOverrideConfig {

        /**
         * Administrative execution admission state for this tenant.
         *
         * @return tenant admission state
         */
        @WithName("admission-state")
        @WithDefault("ACTIVE")
        TenantAdmissionState admissionState();

        /**
         * Optional scope identifier stamped onto step usage records for this tenant.
         *
         * @return optional scope id
         */
        @WithName("scope-id")
        Optional<String> scopeId();

        /**
         * Optional per-tenant maximum windowed worker wall milliseconds.
         *
         * @return optional max wall ms
         */
        @WithName("max-window-worker-wall-ms")
        Optional<Long> maxWindowWorkerWallMs();

        /**
         * Optional per-tenant maximum windowed worker compute in exact megabyte-milliseconds.
         *
         * @return optional max worker MB-ms
         */
        @WithName("max-window-worker-mb-ms")
        Optional<Long> maxWindowWorkerMbMs();

        /**
         * Optional per-tenant maximum windowed finished items.
         *
         * @return optional max finished items
         */
        @WithName("max-window-finished-items")
        Optional<Long> maxWindowFinishedItems();

        /**
         * Optional per-tenant maximum windowed transitions.
         *
         * @return optional max transitions
         */
        @WithName("max-window-transitions")
        Optional<Long> maxWindowTransitions();

        /**
         * Optional per-tenant maximum executed step transitions per single execution.
         *
         * @return optional max steps per execution
         */
        @WithName("max-steps-per-execution")
        Optional<Integer> maxStepsPerExecution();

        /**
         * Optional per-tenant maximum retries per step.
         *
         * @return optional max retries per step
         */
        @WithName("max-retries-per-step")
        Optional<Integer> maxRetriesPerStep();

        /**
         * Optional per-tenant consecutive-failure threshold that triggers auto-pause.
         *
         * @return optional consecutive-failure threshold
         */
        @WithName("max-consecutive-failures")
        Optional<Integer> maxConsecutiveFailures();

        /**
         * Optional per-tenant consecutive-failure auto-pause duration.
         *
         * @return optional pause duration
         */
        @WithName("consecutive-failure-pause-duration")
        Optional<Duration> consecutiveFailurePauseDuration();

        /**
         * Optional per-tenant maximum in-flight transitions override.
         *
         * @return optional max in-flight transitions
         */
        @WithName("max-in-flight-transitions")
        Optional<Integer> maxInFlightTransitions();

        /**
         * Optional per-tenant maximum step timeout override.
         *
         * @return optional max step timeout
         */
        @WithName("max-step-timeout")
        Optional<Duration> maxStepTimeout();

        /**
         * Optional per-tenant transition payload byte cap override.
         *
         * @return optional max transition payload bytes
         */
        @WithName("max-transition-payload-bytes")
        Optional<Integer> maxTransitionPayloadBytes();

        /**
         * Optional per-tenant default worker memory attribution in MB.
         *
         * @return optional default worker memory in MB
         */
        @WithName("default-worker-memory-mb")
        Optional<Integer> defaultWorkerMemoryMb();
    }
}
