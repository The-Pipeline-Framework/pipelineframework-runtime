package org.pipelineframework.orchestrator;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import java.util.function.Consumer;
import jakarta.enterprise.context.ApplicationScoped;

import io.smallrye.mutiny.Uni;
import org.jboss.logging.Logger;
import org.pipelineframework.config.pipeline.PipelineJson;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.ObjectMapper;

/**
 * Structured JSON {@link StepUsageSink} emitting one self-contained usage event per
 * Coordinator step observation ({@code schema = "tpf.step-usage.v1"}) for downstream
 * log-subscription or telemetry ingestion without duplicating telemetry paths.
 */
@ApplicationScoped
public class StructuredStepUsageSink implements StepUsageSink {

    private static final Logger LOG = Logger.getLogger("org.pipelineframework.telemetry.stepusage");
    private static final ObjectMapper JSON = PipelineJson.mapper();

    private final Consumer<String> lineSink;

    public StructuredStepUsageSink() {
        this(LOG::info);
    }

    StructuredStepUsageSink(Consumer<String> lineSink) {
        this.lineSink = Objects.requireNonNull(lineSink, "lineSink must not be null");
    }

    @Override
    public String providerName() {
        return "structured";
    }

    @Override
    public int priority() {
        return -50;
    }

    @Override
    public Uni<Void> publish(StepUsageRecord record) {
        Objects.requireNonNull(record, "record must not be null");
        return Uni.createFrom().voidItem().invoke(() -> lineSink.accept(formatJson(record)));
    }

    static String formatJson(StepUsageRecord record) {
        Map<String, Object> payload = new LinkedHashMap<>();
        payload.put("schema", "tpf.step-usage.v1");
        payload.put("idempotencyKey", record.idempotencyKey());
        payload.put("tenantId", record.tenantId());
        record.scopeId().ifPresent(scope -> payload.put("scopeId", scope));
        payload.put("pipelineId", record.pipelineId());
        payload.put("contractVersion", record.contractVersion());
        payload.put("releaseVersion", record.releaseVersion());
        payload.put("executionId", record.executionId());
        payload.put("stepIndex", record.stepIndex());
        record.stepId().ifPresent(step -> payload.put("stepId", step));
        payload.put("attempt", record.attempt());
        payload.put("transitionKey", record.transitionKey());
        payload.put("transitions", record.transitions());
        payload.put("workerWallMs", record.workerWallMs());
        if (record.workerMemoryMb().isPresent()) {
            payload.put("workerMemoryMb", record.workerMemoryMb().getAsInt());
        }
        payload.put("workerMbMs", record.workerMbMs());
        payload.put("requestPayloadBytes", record.requestPayloadBytes());
        payload.put("responsePayloadBytes", record.responsePayloadBytes());
        payload.put("payloadBytes", record.totalPayloadBytes());
        payload.put("status", record.status().name());
        payload.put("finishedItemDelta", record.finishedItemDelta());
        payload.put("usageWindowKey", record.usageWindowKey());
        payload.put("timestampEpochMs", record.timestampEpochMs());
        try {
            return JSON.writeValueAsString(payload);
        } catch (JacksonException failure) {
            throw new IllegalStateException("Failed to serialize StepUsageRecord", failure);
        }
    }
}
