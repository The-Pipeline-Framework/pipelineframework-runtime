package org.pipelineframework.aws.durable;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import org.pipelineframework.orchestrator.AwaitItemContinuationCommand;
import org.pipelineframework.orchestrator.AwaitSemanticSelection;
import org.pipelineframework.config.pipeline.PipelineJson;
import org.pipelineframework.awaitable.AwaitInteractionCursor;

import tools.jackson.databind.ObjectMapper;
import io.smallrye.mutiny.Uni;
import org.junit.jupiter.api.Test;
import org.pipelineframework.awaitable.AwaitInteractionStatus;
import org.pipelineframework.aws.durable.model.AwsDurableActionRequest;
import org.pipelineframework.aws.durable.model.AwsDurableDriverCheckpoint;
import org.pipelineframework.aws.durable.model.AwsDurableExecutionCheckpoint;
import org.pipelineframework.aws.durable.model.AwsDurableOperation;
import org.pipelineframework.aws.durable.model.AwsDurableRecoveryLocator;
import org.pipelineframework.orchestrator.AwaitSemanticCheckpoint;
import org.pipelineframework.orchestrator.ExecutionSemanticCheckpoint;
import org.pipelineframework.orchestrator.ExecutionStatus;
import org.pipelineframework.orchestrator.JsonTransitionPayloadCodec;
import org.pipelineframework.orchestrator.PipelineControlPlane;
import org.pipelineframework.orchestrator.SerializedTransitionPayload;
import org.pipelineframework.orchestrator.PipelineRuntimeIdentityObservation;

class AwsDurableControlPlaneActionsTest {

    @Test
    void identityReportsActualRuntimeOnlyForTheExactRequestedRelease() throws Exception {
        var controlPlane = mock(PipelineControlPlane.class);
        var actual = new PipelineRuntimeIdentityObservation("pipeline-1", "contract-1", "release-1", true, 3, null,
            "dynamo", true, "command-effects", "dynamo", "query-captures");
        when(controlPlane.runtimeIdentity("tenant-1")).thenReturn(Uni.createFrom().item(actual));
        var actions = actions(controlPlane);
        var response = actions.invoke(identityRequest("release-1"));
        var parsed = new ObjectMapper().readValue(response.resultJson().orElseThrow(), PipelineRuntimeIdentityObservation.class);
        assertThat(parsed).isEqualTo(actual);
        assertThatThrownBy(() -> actions.invoke(identityRequest("foreign-release")))
            .isInstanceOf(IllegalStateException.class)
            .hasMessageContaining("requested Release")
            .hasMessageContaining("pipelineId=pipeline-1, contractVersion=contract-1, releaseVersion=release-1");
        assertThatThrownBy(() -> actions.invoke(identityRequest(null)))
            .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("releaseVersion");
    }

    @Test
    void dueContinuationRequiresTheLocallyLoadedReleaseBeforeRunning() throws Exception {
        var controlPlane = mock(PipelineControlPlane.class);
        var checkpoint = new AwsDurableExecutionCheckpoint("tenant-1", "execution-1", "pipeline-1", "contract-1", "release-1");
        var command = new AwaitItemContinuationCommand("tenant-1", "execution-1", "unit-1", "interaction-1", 0, 1, 1);
        var request = AwsDurableActionRequest.itemContinuation(checkpoint, PipelineJson.mapper().writeValueAsString(command));
        when(controlPlane.getExecutionSemanticCheckpoint("tenant-1", "execution-1")).thenReturn(Uni.createFrom().item(
            new ExecutionSemanticCheckpoint("tenant-1", "execution-1", "pipeline-1", "contract-1", "release-1",
                ExecutionStatus.WAITING_EXTERNAL)));
        when(controlPlane.runtimeIdentity("tenant-1")).thenReturn(Uni.createFrom().item(
            new PipelineRuntimeIdentityObservation("pipeline-1", "contract-1", "release-2", true, 3, null,
                "dynamo", true, "command-effects", "dynamo", "query-captures")));

        assertThatThrownBy(() -> actions(controlPlane).invoke(request))
            .isInstanceOf(IllegalStateException.class).hasMessageContaining("Runtime identity differs");
        verify(controlPlane, never()).processAwaitItemContinuation(org.mockito.ArgumentMatchers.any());

        when(controlPlane.runtimeIdentity("tenant-1")).thenReturn(Uni.createFrom().item(
            new PipelineRuntimeIdentityObservation("pipeline-1", "contract-1", "release-1", true, 3, null,
                "dynamo", true, "command-effects", "dynamo", "query-captures")));
        when(controlPlane.processAwaitItemContinuation(org.mockito.ArgumentMatchers.any()))
            .thenAnswer(call -> Uni.createFrom().item(org.pipelineframework.orchestrator.AwaitItemContinuationResult
                .completed(call.getArgument(0))));
        var result = PipelineJson.mapper().readValue(actions(controlPlane).invoke(request).resultJson().orElseThrow(),
            org.pipelineframework.orchestrator.AwaitItemContinuationResult.class);
        assertThat(result.command().interactionId()).isEqualTo(command.interactionId());
        assertThat(result.disposition()).isEqualTo(org.pipelineframework.orchestrator.AwaitItemContinuationDisposition.COMPLETED);
    }

    private static AwsDurableActionRequest identityRequest(String release) {
        return new AwsDurableActionRequest(AwsDurableOperation.READ_RUNTIME_IDENTITY, "tenant-1",
            Optional.empty(), Optional.empty(), Optional.of("pipeline-1"), Optional.of("contract-1"),
            Optional.ofNullable(release), Optional.empty(), Optional.empty(), Optional.empty(), Optional.empty(),
            Optional.empty(), Optional.empty(), Optional.empty(), 1);
    }

    @Test
    void currentAwaitUsesSemanticLocatorInsteadOfHistoricalOrdering() {
        PipelineControlPlane controlPlane = mock(PipelineControlPlane.class);
        when(controlPlane.getCurrentAwaitSemanticCheckpoint("tenant-1", "execution-1", Optional.empty()))
            .thenReturn(Uni.createFrom().item(new AwaitSemanticSelection(Optional.of(checkpoint("waiting", AwaitInteractionStatus.WAITING)), Optional.empty())));

        var response = actions(controlPlane).invoke(AwsDurableActionRequest.pendingAwait(driverCheckpoint()));

        assertThat(response.awaitIdentity()).hasValueSatisfying(identity -> {
            assertThat(identity.executionId()).isEqualTo("execution-1");
            assertThat(identity.interactionId()).isEqualTo("waiting");
        });
        verify(controlPlane).getCurrentAwaitSemanticCheckpoint("tenant-1", "execution-1", Optional.empty());
        verify(controlPlane, never()).getAwaitSemanticCheckpoints("tenant-1", "execution-1", 100);
        verify(controlPlane, never()).queryPendingAwaitInteractions("tenant-1", "", "", "", 100);
    }

    @Test
    void pendingAwaitReturnsEmptyWhenExecutionHasNoPendingInteraction() {
        PipelineControlPlane controlPlane = mock(PipelineControlPlane.class);
        when(controlPlane.getCurrentAwaitSemanticCheckpoint("tenant-1", "execution-1", Optional.empty()))
            .thenReturn(Uni.createFrom().item(new AwaitSemanticSelection(Optional.empty(), Optional.empty())));

        assertThat(actions(controlPlane).invoke(AwsDurableActionRequest.pendingAwait(driverCheckpoint()))
            .awaitIdentity()).isEmpty();
    }

    @Test
    void completionBeforeRegistrationStillReturnsCurrentAwaitIdentity() {
        PipelineControlPlane controlPlane = mock(PipelineControlPlane.class);
        when(controlPlane.getCurrentAwaitSemanticCheckpoint("tenant-1", "execution-1", Optional.empty()))
            .thenReturn(Uni.createFrom().item(new AwaitSemanticSelection(Optional.of(checkpoint("completed", AwaitInteractionStatus.COMPLETED)), Optional.empty())));
        assertThat(actions(controlPlane).invoke(AwsDurableActionRequest.pendingAwait(driverCheckpoint()))
            .awaitIdentity()).hasValueSatisfying(identity -> assertThat(identity.interactionId()).isEqualTo("completed"));
    }

    @Test
    void emptyPageContinuationIsPassedWithoutDecodingOrHistoryLookup() {
        PipelineControlPlane controlPlane = mock(PipelineControlPlane.class);
        var cursor = new AwaitInteractionCursor("tenant-1", "unit-1", "opaque-position");
        when(controlPlane.getCurrentAwaitSemanticCheckpoint("tenant-1", "execution-1", Optional.empty()))
            .thenReturn(Uni.createFrom().item(new AwaitSemanticSelection(Optional.empty(), Optional.of(cursor))));
        when(controlPlane.getCurrentAwaitSemanticCheckpoint("tenant-1", "execution-1", Optional.of(cursor)))
            .thenReturn(Uni.createFrom().item(new AwaitSemanticSelection(
                Optional.of(checkpoint("beyond-page-one", AwaitInteractionStatus.DISPATCHED)), Optional.empty())));
        var first = actions(controlPlane).invoke(AwsDurableActionRequest.pendingAwait(driverCheckpoint()));
        assertThat(first.awaitIdentity()).isEmpty();
        assertThat(first.awaitSelectionCursor()).contains(cursor);
        var second = actions(controlPlane).invoke(AwsDurableActionRequest.pendingAwait(driverCheckpoint())
            .withAwaitSelectionCursor(first.awaitSelectionCursor()));
        assertThat(second.awaitIdentity()).hasValueSatisfying(identity ->
            assertThat(identity.interactionId()).isEqualTo("beyond-page-one"));
        assertThat(second.awaitSelectionCursor()).isEmpty();
        verify(controlPlane, never()).getAwaitSemanticCheckpoints("tenant-1", "execution-1", 100);
    }

    @Test
    void nativeTypedResultPreservesOpaquePayloadAndExistingRawResult() throws Exception {
        PipelineControlPlane cp = mock(PipelineControlPlane.class);
        var payload = new org.pipelineframework.orchestrator.TypedDurablePayload("app.Result", "type-sha", "catalog-sha",
            "application/tpf-canonical+json", 1, "{\"answer\":42}".getBytes(java.nio.charset.StandardCharsets.UTF_8));
        when(cp.getExecutionResultPayload("tenant-1", "execution-1")).thenReturn(Uni.createFrom().item(payload));
        var typed = request(AwsDurableOperation.TYPED_RESULT);
        var encoded = new SerializedTransitionPayload("app.Result", "application/tpf-canonical+json", "{\"answer\":42}");
        var tree = new ObjectMapper().readTree(pinnedActions(cp, encoded).invoke(typed).resultJson().orElseThrow());
        assertThat(tree.get("payloadTypeId").asText()).isEqualTo("app.Result");
        assertThat(tree.get("payloadEncoding").asText()).isEqualTo("application/tpf-canonical+json");
        assertThat(tree.get("payload").asText()).isEqualTo("{\"answer\":42}");
        assertThat(tree.size()).isEqualTo(3);
        assertThat(new ObjectMapper().readTree(actions(cp).invoke(AwsDurableActionRequest.result(driverCheckpoint()))
            .resultJson().orElseThrow()).has("canonicalTypeId")).isTrue();
    }

    @Test
    void nativeTypedResultUsesExistingCollectionCodecWithoutLosingElementTypes() throws Exception {
        PipelineControlPlane cp = mock(PipelineControlPlane.class);
        var payload = new JsonTransitionPayloadCodec().encode(new String[]{"one", "two"});
        String result = pinnedActions(cp, payload).invoke(request(AwsDurableOperation.TYPED_RESULT)).resultJson().orElseThrow();
        var encoded = org.pipelineframework.config.pipeline.PipelineJson.mapper().readValue(result,
            org.pipelineframework.orchestrator.SerializedTransitionPayload.class);
        assertThat(new org.pipelineframework.orchestrator.JsonTransitionPayloadCodec().decode(encoded)).isEqualTo(List.of("one", "two"));
    }

    @Test
    void nativeIdentityDelegatesToRuntimeObservationAndPropagatesUnknown() throws Exception {
        PipelineControlPlane cp = mock(PipelineControlPlane.class);
        when(cp.runtimeIdentity("tenant-1")).thenReturn(Uni.createFrom().item(new org.pipelineframework.orchestrator.PipelineRuntimeIdentityObservation(
            "pipeline-1", "contract-1", "release-1", true, 2, null)));
        var result = new ObjectMapper().readTree(actions(cp).invoke(request(org.pipelineframework.aws.durable.model.AwsDurableOperation.READ_RUNTIME_IDENTITY))
            .resultJson().orElseThrow());
        assertThat(result.get("pipelineId").asText()).isEqualTo("pipeline-1");
        assertThat(result.get("contractVersion").asText()).isEqualTo("contract-1");
        assertThat(result.get("releaseVersion").asText()).isEqualTo("release-1");
        assertThat(result.get("ready").asBoolean()).isTrue();
        when(cp.runtimeIdentity("tenant-1")).thenReturn(Uni.createFrom().failure(new UnsupportedOperationException("unknown")));
        org.assertj.core.api.Assertions.assertThatThrownBy(() -> actions(cp).invoke(request(org.pipelineframework.aws.durable.model.AwsDurableOperation.READ_RUNTIME_IDENTITY)))
            .isInstanceOf(UnsupportedOperationException.class);
    }

    @Test
    void executionLocatorRejectsSupersededGenerationAndExposesCurrentExactRegistration() throws Exception {
        PipelineControlPlane cp = mock(PipelineControlPlane.class);
        var repository = mock(AwsDurableCallbackBindingRepository.class);
        var locator = recoveryLocator();
        when(cp.getExecutionSemanticCheckpoint("tenant-1", "execution-1")).thenReturn(Uni.createFrom().item(semanticCheckpoint()));
        when(repository.findCurrentRecovery(driverCheckpoint())).thenReturn(Optional.empty(), Optional.of(locator));
        var actions = new AwsDurableControlPlaneActions(cp, repository, input -> input, new ObjectMapper(), Duration.ofSeconds(5), Duration.ofDays(1));
        var request = request(org.pipelineframework.aws.durable.model.AwsDurableOperation.READ_EXECUTION_LOCATOR);
        assertThat(actions.invoke(request).resultJson()).contains("null");
        var result = new ObjectMapper().readTree(actions.invoke(request).resultJson().orElseThrow());
        assertThat(result.get("checkpoint").get("generation").asInt()).isEqualTo(7);
        assertThat(result.get("providerExecutionName").asText()).isEqualTo("original-name");
    }

    @Test
    void cancelVerifiesSemanticPinBeforeCancellingAndSerializesResult() throws Exception {
        PipelineControlPlane controlPlane = mock(PipelineControlPlane.class);
        var pin = new AwsDurableExecutionCheckpoint("tenant-1", "execution-1", "pipeline-1", "contract-1", "release-1");
        when(controlPlane.getExecutionSemanticCheckpoint("tenant-1", "execution-1"))
            .thenReturn(Uni.createFrom().item(new ExecutionSemanticCheckpoint(
                "tenant-1", "execution-1", "pipeline-1", "contract-1", "release-1", ExecutionStatus.WAITING_EXTERNAL)));
        var cancelResult = new org.pipelineframework.orchestrator.ExecutionCancelResult(
            "tenant-1", "execution-1", ExecutionStatus.WAITING_EXTERNAL, ExecutionStatus.CANCELLED,
            4L, false, 2, "operator cancel");
        when(controlPlane.cancelExecution("tenant-1", "execution-1", 3L, "operator cancel"))
            .thenReturn(Uni.createFrom().item(cancelResult));

        var response = actions(controlPlane).invoke(AwsDurableActionRequest.cancel(pin, 3L, "operator cancel"));
        var parsed = new ObjectMapper().readValue(
            response.resultJson().orElseThrow(),
            org.pipelineframework.orchestrator.ExecutionCancelResult.class);
        assertThat(parsed).isEqualTo(cancelResult);
        verify(controlPlane).cancelExecution("tenant-1", "execution-1", 3L, "operator cancel");

        var wrongReleasePin = new AwsDurableExecutionCheckpoint(
            "tenant-1", "execution-1", "pipeline-1", "contract-1", "foreign-release");
        assertThatThrownBy(() -> actions(controlPlane).invoke(
            AwsDurableActionRequest.cancel(wrongReleasePin, 3L, "wrong-pin-cancel")))
            .isInstanceOf(IllegalStateException.class)
            .hasMessageContaining("Release pin");
        verify(controlPlane, never()).cancelExecution("tenant-1", "execution-1", 3L, "wrong-pin-cancel");
    }

    @Test
    void redriveVerifiesSemanticPinWhenPresentAndRemainsBackwardCompatibleWhenAbsent() {
        PipelineControlPlane controlPlane = mock(PipelineControlPlane.class);
        when(controlPlane.getExecutionSemanticCheckpoint("tenant-1", "execution-1"))
            .thenReturn(Uni.createFrom().item(new ExecutionSemanticCheckpoint(
                "tenant-1", "execution-1", "pipeline-1", "contract-1", "release-1", ExecutionStatus.DLQ)));
        var redriven = new org.pipelineframework.orchestrator.ExecutionRedriveResult(
            "tenant-1", "execution-1", ExecutionStatus.DLQ, ExecutionStatus.QUEUED, 5L, 0, 2,
            "pipeline-1", "contract-1", "release-1", 1_700_000_000_000L);
        when(controlPlane.redriveExecution("tenant-1", "execution-1", 4L, true, "retry reason"))
            .thenReturn(Uni.createFrom().item(redriven));

        var wrongPin = new AwsDurableDriverCheckpoint(new AwsDurableExecutionCheckpoint(
            "tenant-1", "execution-1", "pipeline-1", "contract-1", "wrong-release"), 1);
        assertThatThrownBy(() -> actions(controlPlane).invoke(
            AwsDurableActionRequest.redrive(wrongPin, 4L, "retry reason")))
            .isInstanceOf(IllegalStateException.class)
            .hasMessageContaining("Release pin");
        verify(controlPlane, never()).redriveExecution("tenant-1", "execution-1", 4L, true, "retry reason");

        var matchingPin = new AwsDurableDriverCheckpoint(new AwsDurableExecutionCheckpoint(
            "tenant-1", "execution-1", "pipeline-1", "contract-1", "release-1"), 1);
        var pinnedResponse = actions(controlPlane).invoke(
            AwsDurableActionRequest.redrive(matchingPin, 4L, "retry reason"));
        assertThat(pinnedResponse.executionStatus()).contains("QUEUED");

        var legacyRequest = new AwsDurableActionRequest(
            AwsDurableOperation.REDRIVE, "tenant-1", Optional.of("execution-1"),
            Optional.empty(), Optional.empty(), Optional.empty(), Optional.empty(),
            Optional.empty(), Optional.empty(), Optional.empty(), Optional.empty(), Optional.empty(),
            Optional.of(4L), Optional.of("retry reason"), 1);
        PipelineControlPlane legacyControlPlane = mock(PipelineControlPlane.class);
        when(legacyControlPlane.redriveExecution("tenant-1", "execution-1", 4L, true, "retry reason"))
            .thenReturn(Uni.createFrom().item(redriven));
        assertThat(actions(legacyControlPlane).invoke(legacyRequest).executionStatus()).contains("QUEUED");
        verify(legacyControlPlane, never()).getExecutionSemanticCheckpoint("tenant-1", "execution-1");
    }

    @Test
    void maintenanceHoldActionsRoundTripWireContractsAndEnforceTenantIsolation() throws Exception {
        PipelineControlPlane controlPlane = mock(PipelineControlPlane.class);
        ObjectMapper json = new ObjectMapper();
        Instant heldAt = Instant.parse("2026-12-30T15:00:00Z");
        Instant expiresAt = heldAt.plusSeconds(60);
        Instant observedAt = heldAt.plusSeconds(2);
        var heldObservation = new org.pipelineframework.orchestrator.MaintenanceHoldObservation(
            "execution:tenant-1:orders",
            org.pipelineframework.runtime.core.resilience.SharedCircuitStatus.HELD,
            Optional.of(new org.pipelineframework.runtime.core.resilience.SharedCircuitHold(
                "hold-1", "cutover-bot", "pg-upgrade", heldAt, expiresAt)),
            observedAt,
            Optional.of(heldAt.plusMillis(1500)),
            true,
            0,
            0,
            true);
        var closedObservation = new org.pipelineframework.orchestrator.MaintenanceHoldObservation(
            "execution:tenant-1:orders",
            org.pipelineframework.runtime.core.resilience.SharedCircuitStatus.CLOSED,
            Optional.empty(),
            observedAt.plusSeconds(20),
            Optional.empty(),
            false,
            0,
            0,
            false);

        var busyObservation = new org.pipelineframework.orchestrator.MaintenanceHoldObservation(
            "execution:tenant-1:orders",
            org.pipelineframework.runtime.core.resilience.SharedCircuitStatus.HELD,
            Optional.of(new org.pipelineframework.runtime.core.resilience.SharedCircuitHold(
                "hold-1", "cutover-bot", "pg-upgrade", heldAt, expiresAt)),
            heldAt.plusMillis(200),
            Optional.of(heldAt.plusMillis(1500)),
            false,
            3,
            2,
            false);

        when(controlPlane.placeMaintenanceHold(any())).thenReturn(Uni.createFrom().item(busyObservation));
        when(controlPlane.observeMaintenanceHold(any())).thenReturn(Uni.createFrom().item(heldObservation));
        when(controlPlane.releaseMaintenanceHold(any())).thenReturn(Uni.createFrom().item(closedObservation));

        var wireRequest = new org.pipelineframework.aws.durable.model.AwsDurableMaintenanceHoldRequest(
            Optional.empty(), "hold-1", "cutover-bot", "pg-upgrade", 60L);
        var placeReq = AwsDurableActionRequest.placeMaintenanceHold(
            "tenant-1", Optional.of("orders"), json.writeValueAsString(wireRequest));
        // Full wire round-trip of AwsDurableActionRequest -> AwsDurableControlPlaneActions -> AwsDurableActionResponse
        var deserializedPlaceReq = json.readValue(json.writeValueAsString(placeReq), AwsDurableActionRequest.class);
        var placeResp = actions(controlPlane).invoke(deserializedPlaceReq);
        var placeView = json.readValue(
            placeResp.resultJson().orElseThrow(),
            org.pipelineframework.aws.durable.model.AwsDurableMaintenanceHoldView.class);
        assertThat(placeView.circuitIdentity()).isEqualTo("execution:tenant-1:orders");
        assertThat(placeView.status()).isEqualTo("HELD");
        assertThat(placeView.holdId()).contains("hold-1");
        assertThat(placeView.heldAt()).contains(heldAt);
        assertThat(placeView.expiresAt()).contains(expiresAt);
        assertThat(placeView.cacheFenceExpiresAt()).contains(heldAt.plusMillis(1500));
        assertThat(placeView.cacheFenceSatisfied()).isFalse();
        assertThat(placeView.activeInFlightExecutions()).isEqualTo(3);
        assertThat(placeView.expiredLeaseExecutions()).isEqualTo(2);
        assertThat(placeView.drained()).isFalse();

        var readResp = actions(controlPlane).invoke(
            AwsDurableActionRequest.readMaintenanceHold("tenant-1", Optional.of("orders"), Optional.empty()));
        var readView = json.readValue(
            readResp.resultJson().orElseThrow(),
            org.pipelineframework.aws.durable.model.AwsDurableMaintenanceHoldView.class);
        assertThat(readView.heldAt()).contains(heldAt);
        assertThat(readView.expiresAt()).contains(expiresAt);
        assertThat(readView.cacheFenceExpiresAt()).contains(heldAt.plusMillis(1500));
        assertThat(readView.cacheFenceSatisfied()).isTrue();
        assertThat(readView.activeInFlightExecutions()).isZero();
        assertThat(readView.expiredLeaseExecutions()).isZero();
        assertThat(readView.drained()).isTrue();

        var queryWire = new org.pipelineframework.aws.durable.model.AwsDurableMaintenanceHoldQueryRequest(
            Optional.of("execution:tenant-1:orders"));
        var readByIdResp = actions(controlPlane).invoke(AwsDurableActionRequest.readMaintenanceHold(
            "tenant-1", Optional.empty(), Optional.of(json.writeValueAsString(queryWire))));
        var readByIdView = json.readValue(
            readByIdResp.resultJson().orElseThrow(),
            org.pipelineframework.aws.durable.model.AwsDurableMaintenanceHoldView.class);
        assertThat(readByIdView.circuitIdentity()).isEqualTo("execution:tenant-1:orders");
        assertThat(readByIdView.drained()).isTrue();

        var releaseWire = new org.pipelineframework.aws.durable.model.AwsDurableMaintenanceHoldReleaseRequest(
            Optional.empty(), Optional.of("hold-1"));
        var releaseResp = actions(controlPlane).invoke(AwsDurableActionRequest.releaseMaintenanceHold(
            "tenant-1", Optional.of("orders"), Optional.of(json.writeValueAsString(releaseWire))));
        var releaseView = json.readValue(
            releaseResp.resultJson().orElseThrow(),
            org.pipelineframework.aws.durable.model.AwsDurableMaintenanceHoldView.class);
        assertThat(releaseView.status()).isEqualTo("CLOSED");
        assertThat(releaseView.drained()).isFalse();

        // Verify exact request mapping passed to PipelineControlPlane (not only response serialisation).
        var placeCaptor = org.mockito.ArgumentCaptor.forClass(org.pipelineframework.orchestrator.MaintenanceHoldCommand.class);
        verify(controlPlane).placeMaintenanceHold(placeCaptor.capture());
        assertThat(placeCaptor.getValue().targetCircuitIdentity().value()).isEqualTo("execution:tenant-1:orders");
        assertThat(placeCaptor.getValue().holdId()).isEqualTo("hold-1");
        assertThat(placeCaptor.getValue().owner()).isEqualTo("cutover-bot");
        assertThat(placeCaptor.getValue().reason()).isEqualTo("pg-upgrade");
        assertThat(placeCaptor.getValue().ttl()).isEqualTo(Duration.ofSeconds(60));

        var queryCaptor = org.mockito.ArgumentCaptor.forClass(org.pipelineframework.orchestrator.MaintenanceHoldQuery.class);
        verify(controlPlane, org.mockito.Mockito.times(2)).observeMaintenanceHold(queryCaptor.capture());
        assertThat(queryCaptor.getAllValues())
            .extracting(query -> query.targetCircuitIdentity().value())
            .containsExactly("execution:tenant-1:orders", "execution:tenant-1:orders");

        var releaseCaptor = org.mockito.ArgumentCaptor.forClass(
            org.pipelineframework.orchestrator.MaintenanceHoldReleaseCommand.class);
        verify(controlPlane).releaseMaintenanceHold(releaseCaptor.capture());
        assertThat(releaseCaptor.getValue().targetCircuitIdentity().value()).isEqualTo("execution:tenant-1:orders");
        assertThat(releaseCaptor.getValue().expectedHoldId()).contains("hold-1");

        // Malformed JSON on READ_MAINTENANCE_HOLD fails closed.
        assertThatThrownBy(() -> actions(controlPlane).invoke(AwsDurableActionRequest.readMaintenanceHold(
            "tenant-1", Optional.empty(), Optional.of("not-json"))))
            .isInstanceOf(IllegalArgumentException.class)
            .hasMessageContaining("Invalid maintenance hold query request");

        // Cross-tenant execution scope tampering must fail closed.
        var tamperedRequest = new org.pipelineframework.aws.durable.model.AwsDurableMaintenanceHoldRequest(
            Optional.of("execution:tenant-2:orders"), "hold-x", "attacker", "tamper", 30L);
        assertThatThrownBy(() -> actions(controlPlane).invoke(AwsDurableActionRequest.placeMaintenanceHold(
            "tenant-1", Optional.empty(), json.writeValueAsString(tamperedRequest))))
            .isInstanceOf(IllegalArgumentException.class)
            .hasMessageContaining("does not match tenantId");
    }

    private static AwsDurableControlPlaneActions pinnedActions(PipelineControlPlane controlPlane, SerializedTransitionPayload payload) {
        var semantic = semanticCheckpoint();
        var repository = mock(AwsDurableCallbackBindingRepository.class);
        when(controlPlane.getExecutionSemanticCheckpoint("tenant-1", "execution-1")).thenReturn(Uni.createFrom().item(semantic));
        when(controlPlane.getExecutionTypedResult(semantic)).thenReturn(Uni.createFrom().item(payload));
        when(repository.findCurrentRecovery(driverCheckpoint())).thenReturn(Optional.of(recoveryLocator()));
        return new AwsDurableControlPlaneActions(controlPlane, repository, input -> input, new ObjectMapper(),
            Duration.ofSeconds(5), Duration.ofDays(1));
    }

    private static ExecutionSemanticCheckpoint semanticCheckpoint() {
        return new ExecutionSemanticCheckpoint("tenant-1", "execution-1", "pipeline-1", "contract-1", "release-1",
            ExecutionStatus.SUCCEEDED);
    }

    private static AwsDurableRecoveryLocator recoveryLocator() {
        return new AwsDurableRecoveryLocator(driverCheckpoint(), "original-name",
            "arn:aws:lambda:us-east-2:123456789012:function:coordinator:7/durable-execution/execution");
    }

    private static AwsDurableActionRequest request(org.pipelineframework.aws.durable.model.AwsDurableOperation op) {
        var r = AwsDurableActionRequest.result(driverCheckpoint());
        return new AwsDurableActionRequest(op, r.tenantId(), r.executionId(), r.idempotencyKey(), r.pipelineId(), r.contractVersion(),
            r.releaseVersion(), r.inputJson(), r.awaitIdentity(), r.providerExecutionName(), r.providerExecutionArn(), r.providerCallbackId(),
            r.expectedVersion(), r.reason(), r.generation());
    }

    private static AwsDurableControlPlaneActions actions(PipelineControlPlane controlPlane) {
        return new AwsDurableControlPlaneActions(
            controlPlane,
            mock(AwsDurableCallbackBindingRepository.class),
            input -> input,
            new ObjectMapper(),
            Duration.ofSeconds(5),
            Duration.ofDays(1));
    }

    private static AwsDurableDriverCheckpoint driverCheckpoint() {
        return new AwsDurableDriverCheckpoint(new AwsDurableExecutionCheckpoint(
            "tenant-1", "execution-1", "pipeline-1", "contract-1", "release-1"), 7);
    }

    private static AwaitSemanticCheckpoint checkpoint(
        String interactionId,
        AwaitInteractionStatus status
    ) {
        return new AwaitSemanticCheckpoint(
            "tenant-1", "execution-1", interactionId, "correlation-" + interactionId,
            "unit-1", "step-1", status, "pipeline-1", "contract-1", "release-1");
    }
}
