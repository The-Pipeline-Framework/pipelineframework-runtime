package org.pipelineframework.aws.durable;

import java.time.Duration;
import java.util.Optional;
import java.util.stream.Collectors;

import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.pipelineframework.aws.durable.model.AwsDurableAwaitCheckpoint;
import org.pipelineframework.orchestrator.PipelineControlPlane;
import org.pipelineframework.awaitable.store.DynamoAwaitInteractionKeyDecoder;
import software.amazon.awssdk.services.dynamodb.DynamoDbClient;
import software.amazon.awssdk.services.lambda.LambdaClient;

/** Application composition root for generated AWS Durable Lambda handlers. */
@ApplicationScoped
public final class AwsDurableHostServices {
    @Inject
    PipelineControlPlane controlPlane;

    @Inject
    AwsDurableInputDecoder inputDecoder;

    @Inject
    ObjectMapper mapper;

    @Inject
    DynamoDbClient dynamo;

    @Inject
    LambdaClient lambda;

    @Inject
    AwsDurableReleaseRouter releases;

    public AwsDurableControlPlaneActions actions() {
        org.pipelineframework.orchestrator.AwaitItemContinuationDispatcher dispatcher =
            releases != null && releases.dueEnabled() ? releases::dispatchDue : null;
        return new AwsDurableControlPlaneActions(
            controlPlane,
            bindings(),
            inputDecoder,
            mapper,
            duration("TPF_AWS_DURABLE_ACTION_TIMEOUT_SECONDS", 30),
            duration("TPF_AWS_DURABLE_CALLBACK_RETENTION_SECONDS", 7_776_000), dispatcher);
    }

    public AwsDurableAwaitStreamProcessor streamProcessor() {
        return AwsDurableAwaitStreamProcessor.withSemanticObservation(bindings(), actions(), wakeups(),
            requiredEnvironment("TPF_AWS_DURABLE_AWAIT_STREAM_ARN"),
            requiredEnvironment("TPF_AWS_DURABLE_BINDING_STREAM_ARN"), this::observeAwaitStreamOutcome,
            terminalCallbacks()::settle, this::terminalWithoutRegistration);
    }

    boolean terminalWithoutRegistration(AwsDurableAwaitCheckpoint checkpoint) {
        var execution = controlPlane.getExecutionSemanticCheckpoint(checkpoint.tenantId(), checkpoint.executionId())
            .await().atMost(duration("TPF_AWS_DURABLE_ACTION_TIMEOUT_SECONDS", 30));
        if (!checkpoint.tenantId().equals(execution.tenantId())
            || !checkpoint.executionId().equals(execution.executionId())
            || !checkpoint.pipelineId().equals(execution.pipelineId())
            || !checkpoint.contractVersion().equals(execution.contractVersion())
            || !checkpoint.releaseVersion().equals(execution.releaseVersion())) {
            throw new IllegalStateException("semantic execution observation does not match the Await checkpoint");
        }
        return java.util.Set.of("SUCCEEDED", "FAILED", "DLQ", "REMOTE_OUTCOME_UNKNOWN", "CANCELLED")
            .contains(execution.status().name());
    }

    Optional<AwsDurableAwaitCheckpoint> observeAwaitStream(
        com.amazonaws.services.lambda.runtime.events.DynamodbEvent.DynamodbStreamRecord record
    ) {
        return observeAwaitStreamOutcome(record) instanceof AwsDurableAwaitStreamProcessor.SemanticObservation.Observed(
            AwsDurableAwaitCheckpoint checkpoint)
            ? Optional.of(checkpoint)
            : Optional.empty();
    }

    AwsDurableAwaitStreamProcessor.SemanticObservation observeAwaitStreamOutcome(
        com.amazonaws.services.lambda.runtime.events.DynamodbEvent.DynamodbStreamRecord record
    ) {
        var keys = Optional.ofNullable(record.getDynamodb())
            .map(com.amazonaws.services.lambda.runtime.events.models.dynamodb.StreamRecord::getKeys)
            .orElseThrow(() -> new IllegalArgumentException("DynamoDB Stream keys are unavailable"));
        var locator = new DynamoAwaitInteractionKeyDecoder().decode(keys.entrySet().stream()
            .collect(Collectors.toMap(java.util.Map.Entry::getKey,
                entry -> Optional.ofNullable(entry.getValue().getS())
                    .orElseThrow(() -> new IllegalArgumentException("DynamoDB key must be a string")))));
        Optional<AwsDurableAwaitCheckpoint> observed = checkpointReader().read(locator.tenantId(), locator.interactionId());
        if (observed.isEmpty()) {
            // DynamoDB Streams emits INSERT/MODIFY only after the write commits, and the semantic
            // control plane performs strongly consistent primary-key reads. An empty observation
            // therefore means the interaction or its parent execution is already TTL-expired or
            // deleted (for example, duework retiring an expired deadline index projection).
            return new AwsDurableAwaitStreamProcessor.SemanticObservation.Absent();
        }
        AwsDurableAwaitCheckpoint checkpoint = observed.orElseThrow();
        if (!locator.tenantId().equals(checkpoint.tenantId())
            || !locator.interactionId().equals(checkpoint.interactionId())) {
            return new AwsDurableAwaitStreamProcessor.SemanticObservation.Unresolved();
        }
        return new AwsDurableAwaitStreamProcessor.SemanticObservation.Observed(checkpoint);
    }

    public AwsDurableTerminalCallbackSettler terminalCallbacks() {
        return new AwsDurableTerminalCallbackSettler(controlPlane, bindings(),
            new AwsDurableCallbackClient(lambda, mapper), duration("TPF_AWS_DURABLE_ACTION_TIMEOUT_SECONDS", 30));
    }

    public AwsDurableTerminalReconciler terminalReconciler() {
        return new AwsDurableTerminalReconciler(
            bindings(), controlPlane, new AwsDurableExecutionStarter(lambda, mapper,
                requiredEnvironment("TPF_AWS_DURABLE_FUNCTION"), requiredEnvironment("TPF_AWS_DURABLE_QUALIFIER")),
            new LambdaAwsDurableProviderExecutionInspector(lambda), duration("TPF_AWS_DURABLE_ACTION_TIMEOUT_SECONDS", 30));
    }

    private AwsDurableWakeupService wakeups() {
        return new AwsDurableWakeupService(checkpointReader(), bindings(),
            new AwsDurableCallbackClient(lambda, mapper), replacementService());
    }

    private AwsDurableReplacementService replacementService() {
        return new AwsDurableReplacementService(checkpointReader(), new AwsDurableExecutionStarter(
            lambda, mapper, requiredEnvironment("TPF_AWS_DURABLE_FUNCTION"),
            requiredEnvironment("TPF_AWS_DURABLE_QUALIFIER")), bindings());
    }

    private AwsDurableAwaitCheckpointReader checkpointReader() {
        return (tenantId, interactionId) -> controlPlane.getAwaitSemanticCheckpoint(tenantId, interactionId)
            .await().atMost(duration("TPF_AWS_DURABLE_ACTION_TIMEOUT_SECONDS", 30))
            .map(checkpoint -> new AwsDurableAwaitCheckpoint(
                checkpoint.tenantId(), checkpoint.executionId(), checkpoint.interactionId(),
                checkpoint.correlationId(), checkpoint.unitId(), checkpoint.stepId(), checkpoint.status().name(),
                checkpoint.pipelineId(), checkpoint.contractVersion(), checkpoint.releaseVersion()));
    }

    private AwsDurableCallbackBindingRepository bindings() {
        return new AwsDurableCallbackBindingRepository(
            dynamo, requiredEnvironment("TPF_AWS_DURABLE_BINDING_TABLE"));
    }

    private static Duration duration(String name, long defaultSeconds) {
        String configured = System.getenv(name);
        return Duration.ofSeconds(configured == null || configured.isBlank()
            ? defaultSeconds
            : Long.parseLong(configured));
    }

    private static String requiredEnvironment(String name) {
        String value = System.getenv(name);
        if (value == null || value.isBlank()) {
            throw new IllegalStateException(name + " is required");
        }
        return value;
    }
}
