package org.pipelineframework.aws.durable;

import tools.jackson.core.JacksonException;
import tools.jackson.databind.DeserializationFeature;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.cfg.DateTimeFeature;
import tools.jackson.databind.json.JsonMapper;
import java.time.Duration;
import java.util.Objects;
import org.pipelineframework.aws.durable.model.AwsDurableAwaitIdentity;

import org.pipelineframework.aws.durable.model.AwsDurableActionRequest;
import org.pipelineframework.aws.durable.model.AwsDurableActionResponse;
import org.pipelineframework.aws.durable.model.AwsDurableCallbackSignal;
import org.pipelineframework.aws.durable.model.AwsDurableDriverCheckpoint;
import org.pipelineframework.aws.durable.model.AwsDurableExecutionCheckpoint;
import org.pipelineframework.aws.durable.model.AwsDurableExecutionInput;
import org.pipelineframework.aws.durable.model.AwsDurableExecutionNames;
import org.pipelineframework.aws.durable.model.AwsDurableExecutionOutput;
import org.pipelineframework.aws.durable.model.AwsDurableExecutionStatusPoll;
import software.amazon.lambda.durable.DurableContext;
import software.amazon.lambda.durable.DurableConfig;
import software.amazon.lambda.durable.DurableHandler;
import software.amazon.lambda.durable.TypeToken;
import software.amazon.lambda.durable.exception.SerDesException;
import software.amazon.lambda.durable.model.WaitForConditionResult;
import software.amazon.lambda.durable.serde.SerDes;
import software.amazon.awssdk.core.client.config.ClientOverrideConfiguration;
import software.amazon.awssdk.http.apache.ApacheHttpClient;
import software.amazon.awssdk.services.lambda.LambdaClient;

/**
 * AWS Durable coordination driver. Every side effect crosses a bounded TPF action boundary.
 */
public final class AwsDurableCoordinatorHandler
    extends DurableHandler<AwsDurableExecutionInput, AwsDurableExecutionOutput> {

    private static final String ACTION_FUNCTION_ENV = "TPF_AWS_DURABLE_ACTION_FUNCTION";
    private final AwsDurableActionInvoker actions;

    public AwsDurableCoordinatorHandler() {
        this(new LambdaAwsDurableActionInvoker(
            LambdaClient.builder()
                .httpClientBuilder(ApacheHttpClient.builder().socketTimeout(Duration.ofSeconds(90)))
                .overrideConfiguration(ClientOverrideConfiguration.builder()
                    .apiCallAttemptTimeout(Duration.ofSeconds(90))
                    .build())
                .build(),
            requiredEnvironment(ACTION_FUNCTION_ENV)));
    }

    AwsDurableCoordinatorHandler(AwsDurableActionInvoker actions) {
        this.actions = Objects.requireNonNull(actions, "actions");
    }

    @Override
    protected DurableConfig createConfiguration() {
        ObjectMapper objectMapper = JsonMapper.builder()
            .disable(DateTimeFeature.WRITE_DATES_AS_TIMESTAMPS)
            .disable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES)
            .build();
        return DurableConfig.builder()
            .withSerDes(new SerDes() {
                @Override
                public String serialize(Object value) {
                    if (value == null) {
                        return null;
                    }
                    try {
                        return objectMapper.writeValueAsString(value);
                    } catch (JacksonException e) {
                        throw new SerDesException("Serialization failed for type: " + value.getClass().getName(), e);
                    }
                }

                @Override
                public <T> T deserialize(String data, TypeToken<T> typeToken) {
                    if (data == null) {
                        return null;
                    }
                    try {
                        return objectMapper.readValue(data, objectMapper.constructType(typeToken.getType()));
                    } catch (JacksonException e) {
                        throw new SerDesException("Deserialization failed for type: " + typeToken.getType().getTypeName(), e);
                    }
                }
            })
            .build();
    }

    @Override
    public AwsDurableExecutionOutput handleRequest(AwsDurableExecutionInput input, DurableContext context) {
        Objects.requireNonNull(input, "input");
        Objects.requireNonNull(context, "context");

        String providerName = AwsDurableExecutionNames.durableExecutionName(input);
        context.step("register-admission-recovery", Boolean.class, ignored ->
            actions.invoke(AwsDurableActionRequest.registerAdmission(input, providerName, context.getExecutionArn())).bindingCreated());

        AwsDurableDriverCheckpoint checkpoint = input.resumeExecutionId()
            .map(executionId -> context.step(
                "resume-tpf-execution",
                AwsDurableDriverCheckpoint.class,
                ignored -> new AwsDurableDriverCheckpoint(
                    new AwsDurableExecutionCheckpoint(
                        input.tenantId(),
                        executionId,
                        input.pipelineId(),
                        input.contractVersion(),
                        input.releaseVersion()),
                    input.generation())))
            .orElseGet(() -> context.step(
                "submit-tpf-execution",
                AwsDurableDriverCheckpoint.class,
                ignored -> new AwsDurableDriverCheckpoint(
                    requiredCheckpoint(actions.invoke(AwsDurableActionRequest.submit(input))),
                    input.generation())));

        context.step("register-execution-recovery", Boolean.class, ignored ->
            actions.invoke(AwsDurableActionRequest.registerExecution(checkpoint, providerName, context.getExecutionArn())).bindingCreated());

        int awaitIndex = 0;
        AwsDurableExecutionStatusPoll terminal = waitForBlockedOrTerminal(checkpoint, context, awaitIndex);
        while (!terminal.terminal()) {
            if (!"WAITING_EXTERNAL".equals(terminal.status())) {
                throw new IllegalStateException("TPF execution cannot be resumed from status " + terminal.status());
            }
            AwsDurableAwaitIdentity observed = terminal.awaitIdentity().orElseThrow();
            AwsDurableAwaitIdentity identity = new AwsDurableAwaitIdentity(observed.tenantId(), observed.executionId(),
                observed.interactionId(), observed.correlationId(), checkpoint.generation(), (long) awaitIndex + 1);
            waitForAwaitWakeup(input, checkpoint, identity, context, awaitIndex);
            awaitIndex++;
            terminal = waitForBlockedOrTerminal(checkpoint, context, awaitIndex);
        }
        if (!terminal.succeeded()) {
            throw new IllegalStateException("TPF execution ended with status " + terminal.status());
        }

        String resultJson = context.step(
            "read-tpf-result",
            String.class,
            ignored -> actions.invoke(AwsDurableActionRequest.result(checkpoint)).resultJson()
                .orElseThrow(() -> new IllegalStateException("TPF result action returned no payload")));

        return new AwsDurableExecutionOutput(
            checkpoint.tenantId(),
            checkpoint.executionId(),
            checkpoint.pipelineId(),
            checkpoint.contractVersion(),
            checkpoint.releaseVersion(),
            checkpoint.generation(),
            resultJson);
    }

    private void waitForAwaitWakeup(
        AwsDurableExecutionInput input,
        AwsDurableDriverCheckpoint checkpoint,
        AwsDurableAwaitIdentity identity,
        DurableContext context,
        int awaitIndex
    ) {
        String providerExecutionName = AwsDurableExecutionNames.durableExecutionName(input);
        AwsDurableCallbackSignal signal = context.waitForCallback(
            "await-completion-" + awaitIndex,
            AwsDurableCallbackSignal.class,
            (callbackId, ignored) -> actions.invoke(AwsDurableActionRequest.register(
                checkpoint, identity, providerExecutionName, context.getExecutionArn(), callbackId)));
        verifySignal(identity, signal);
        context.step("record-await-first-resumed-action-" + awaitIndex, Boolean.class, ignored -> {
            try {
                actions.invoke(AwsDurableActionRequest.awaitResumed(identity, checkpoint, context.getExecutionArn()));
            } catch (RuntimeException unavailable) {
                // This bounded timing observation must never block semantic Await resume.
            }
            return true;
        });
    }

    private AwsDurableExecutionStatusPoll waitForBlockedOrTerminal(
        AwsDurableDriverCheckpoint checkpoint,
        DurableContext context,
        int awaitIndex
    ) {
        return context.waitForCondition(
            "wait-for-tpf-state-" + awaitIndex,
            AwsDurableExecutionStatusPoll.class,
            (previous, ignored) -> {
                actions.invoke(AwsDurableActionRequest.sweep(checkpoint));
                AwsDurableActionResponse current = actions.invoke(AwsDurableActionRequest.status(checkpoint)
                    .withAwaitSelectionCursor(java.util.Optional.ofNullable(previous)
                        .flatMap(AwsDurableExecutionStatusPoll::awaitSelectionCursor)));
                AwsDurableExecutionStatusPoll poll = new AwsDurableExecutionStatusPoll(
                    current.executionStatus().orElseThrow(() ->
                        new IllegalStateException("TPF status action returned no status")),
                    current.awaitCheckpoint().map(semantic -> new AwsDurableAwaitIdentity(semantic.tenantId(),
                        semantic.executionId(), semantic.interactionId(), semantic.correlationId(), checkpoint.generation())),
                    current.awaitSelectionCursor());
                return poll.terminal() || ("WAITING_EXTERNAL".equals(poll.status()) && poll.awaitIdentity().isPresent())
                    ? WaitForConditionResult.stopPolling(poll)
                    : WaitForConditionResult.continuePolling(poll);
            });
    }

    private static AwsDurableExecutionCheckpoint requiredCheckpoint(AwsDurableActionResponse response) {
        return response.checkpoint()
            .orElseThrow(() -> new IllegalStateException("TPF submit action returned no checkpoint"));
    }

    private static void verifySignal(AwsDurableAwaitIdentity expected, AwsDurableCallbackSignal actual) {
        if (!expected.tenantId().equals(actual.tenantId())
            || !expected.executionId().equals(actual.executionId())
            || expected.generation() != actual.generation()
            || expected.occurrence() != actual.occurrence()
            || !expected.interactionId().equals(actual.interactionId())
            || !expected.correlationId().equals(actual.correlationId())
            || !"COMPLETED".equals(actual.admittedStatus())) {
            throw new IllegalStateException("provider callback identity does not match the TPF execution checkpoint");
        }
    }

    private static String requiredEnvironment(String name) {
        String value = System.getenv(name);
        if (value == null || value.isBlank()) {
            throw new IllegalStateException(name + " is required");
        }
        return value;
    }
}
