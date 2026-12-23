package org.pipelineframework.command;

import static org.junit.jupiter.api.Assertions.*;

import java.util.List;
import java.util.Optional;
import java.util.Set;

import org.junit.jupiter.api.Test;
import org.pipelineframework.config.pipeline.PipelineJson;
import org.pipelineframework.connector.CommandMachineConfirmation;
import org.pipelineframework.connector.CommandRecoveryBinding;
import org.pipelineframework.connector.CommandRecoveryTarget;
import org.pipelineframework.connector.CommandReference;
import org.pipelineframework.connector.CommandReferencePurpose;
import org.pipelineframework.connector.ConnectorBindingName;
import org.pipelineframework.connector.ConnectorConfigurationSnapshot;
import org.pipelineframework.connector.ConnectorOperationIdentity;
import org.pipelineframework.connector.ConnectorOperationKind;
import org.pipelineframework.connector.ConnectorProviderId;
import tools.jackson.core.StreamReadFeature;
import tools.jackson.databind.DeserializationFeature;

/**
 * Verifies exact Jackson JSON wire serialization and deserialization round-trips for every
 * {@link RestCommandEffectProtocol} request, response, and error DTO using the shared
 * {@link PipelineJson} mapper (since {@code runtime-protocol} enforces a Jackson-free boundary).
 */
class RestCommandEffectProtocolJsonTest {
    private static final String SHA = "a".repeat(64);

    @Test
    void roundTripsAllProtocolDtosIncludingBoundRequestsAbsentOptionalsAndEscapedStrings() throws Exception {
        var opId = new ConnectorOperationIdentity(
            new ConnectorProviderId("pay.provider"), "charge", ConnectorOperationKind.COMMAND, 1);
        var cfg = new ConnectorConfigurationSnapshot("pay.cfg", 1, SHA, List.of());
        var binding = new CommandRecoveryBinding(
            "tenant-a", "cmd-1", "occ-1", "att-1", "exec-1", "pipe-a", "contract-1", "1.0.0", "PayStep",
            opId, 1, new ConnectorBindingName("pay"), "com.example.In", "com.example.Out", SHA, cfg,
            new CommandRecoveryTarget("pay.target", cfg));
        var outcome = new CommandOutcomeSnapshot(
            opId, 1, cfg, CommandEffectStatus.SUCCEEDED, "ok", Set.of("f1"),
            CommandMachineConfirmation.PROVIDER_ACKNOWLEDGED, false,
            List.of(new CommandReference("provider.tx", "tx-1", CommandReferencePurpose.RECONCILIATION)));
        var receipt = new CommandReconciliationReceipt(
            new CommandReference("provider.tx", "tx-1", CommandReferencePurpose.RECONCILIATION), SHA, 1234L);

        // Escaped quotes, backslashes, newlines, and leading/trailing spaces inside jsonValue must round-trip verbatim.
        String trickyJson = "{\"note\":\"line1\\nline2 \\\"quoted\\\" \\\\ path\",\"pad\":\"  spaced  \"}";
        var typedVal = new CommandEffectTypedValue("com.example.In", "json", trickyJson);

        assertRoundTrip(new CommandEffectFindRequest("wrk-1", "entry-1", Optional.of("tenant-a"), "cmd-1"),
            CommandEffectFindRequest.class);
        assertRoundTrip(new CommandEffectFindRequest("wrk-1", "entry-1", Optional.empty(), "cmd-1"),
            CommandEffectFindRequest.class);

        assertRoundTrip(new CommandEffectCreatePendingRequest(
            "wrk-1", "entry-1", Optional.of("tenant-a"), "exec-1", "PayStep", "native-binding:pay/charge",
            "cmd-1", "occ-1", "att-1", "com.example.In", "com.example.Out",
            Optional.of(typedVal), Optional.of(binding), 1_000L), CommandEffectCreatePendingRequest.class);
        assertRoundTrip(new CommandEffectCreatePendingRequest(
            "wrk-1", "entry-1", Optional.empty(), "exec-1", "PayStep", "legacy.cmd",
            "cmd-2", "occ-2", "att-2", "com.example.In", "com.example.Out",
            Optional.empty(), Optional.empty(), 1_001L), CommandEffectCreatePendingRequest.class);

        assertRoundTrip(new CommandEffectCreateAttemptRequest(
            "wrk-1", "entry-1", Optional.of("tenant-a"), "exec-2", "PayStep", "native-binding:pay/charge",
            "cmd-1", "occ-2", "att-2", "com.example.In", "com.example.Out",
            CommandAttemptAdmission.reissue("operator approved: \"yes\""), Optional.of(binding), 1_100L),
            CommandEffectCreateAttemptRequest.class);

        assertRoundTrip(new CommandEffectClaimDispatchRequest("wrk-1", "entry-1", binding, 1_200L),
            CommandEffectClaimDispatchRequest.class);

        assertRoundTrip(new CommandEffectReconcileSucceededRequest(
            "wrk-1", "entry-1", binding, CommandEffectStatus.AMBIGUOUS, typedVal, outcome, receipt, 1_300L),
            CommandEffectReconcileSucceededRequest.class);

        assertRoundTrip(new CommandEffectMarkDispatchingRequest(
            "wrk-1", "entry-1", Optional.of("tenant-a"), "cmd-1", Optional.of("att-1"), 1_400L),
            CommandEffectMarkDispatchingRequest.class);
        assertRoundTrip(new CommandEffectMarkDispatchingRequest(
            "wrk-1", "entry-1", Optional.empty(), "cmd-1", Optional.empty(), 1_401L),
            CommandEffectMarkDispatchingRequest.class);

        assertRoundTrip(new CommandEffectMarkSucceededRequest(
            "wrk-1", "entry-1", Optional.of("tenant-a"), "cmd-1", Optional.of("att-1"),
            Optional.of(typedVal), Optional.of(outcome), 1_500L), CommandEffectMarkSucceededRequest.class);
        assertRoundTrip(new CommandEffectMarkSucceededRequest(
            "wrk-1", "entry-1", Optional.empty(), "cmd-1", Optional.empty(),
            Optional.empty(), Optional.empty(), 1_501L), CommandEffectMarkSucceededRequest.class);

        assertRoundTrip(new CommandEffectMarkOutcomeRequest(
            "wrk-1", "entry-1", Optional.of("tenant-a"), "cmd-1", Optional.of("att-1"),
            CommandEffectStatus.FAILED_RETRYABLE, Optional.of("java.io.IOException"),
            Optional.of("  spaced error with \"quotes\" and \\ slash  "), Optional.of(outcome), 1_600L),
            CommandEffectMarkOutcomeRequest.class);
        assertRoundTrip(new CommandEffectMarkOutcomeRequest(
            "wrk-1", "entry-1", Optional.empty(), "cmd-1", Optional.empty(),
            CommandEffectStatus.DLQ, Optional.empty(), Optional.empty(), Optional.empty(), 1_601L),
            CommandEffectMarkOutcomeRequest.class);

        assertRoundTrip(CommandEffectResponse.empty(), CommandEffectResponse.class);
        assertRoundTrip(CommandEffectResponse.of(trickyJson), CommandEffectResponse.class);
        assertRoundTrip(new CommandEffectErrorResponse(
            CommandEffectErrorResponse.CODE_NOT_FOUND, "  record \"missing\"  "), CommandEffectErrorResponse.class);
    }

    private static <T> void assertRoundTrip(T original, Class<T> type) throws Exception {
        byte[] bytes = PipelineJson.mapper().writeValueAsBytes(original);
        T decoded = PipelineJson.mapper().readerFor(type)
            .with(DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
            .with(StreamReadFeature.STRICT_DUPLICATE_DETECTION)
            .readValue(bytes);
        assertEquals(original, decoded, () -> "Round-trip mismatch for " + type.getSimpleName());
    }
}
