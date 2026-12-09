package org.pipelineframework;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;

import org.junit.jupiter.api.Test;

class AwsQueueAsyncArchitectureFitnessTest {

    @Test
    void sqsMessageActionsStayBoundedAndSubscriptionFree() throws IOException {
        for (Path action : List.of(
            sourceRoot().resolve("org/pipelineframework/orchestrator/SqsWorkItemAction.java"),
            sourceRoot().resolve("org/pipelineframework/awaitable/sqs/SqsAwaitCompletionAction.java"),
            sourceRoot().resolve("org/pipelineframework/orchestrator/SqsTransitionWorkerAction.java"))) {
            String code = stripComments(Files.readString(action));
            assertFalse(code.contains(".subscribe("), action + " must not subscribe manually");
            assertFalse(code.contains("receiveMessage("), action + " must not receive from SQS");
            assertFalse(code.contains("deleteMessage("), action + " must not acknowledge SQS messages");
            assertFalse(code.contains("Thread.sleep("), action + " must not host backoff delays");
            assertFalse(code.contains("scheduleAtFixedRate("), action + " must not host loops");
        }

        assertTrue(Files.readString(sourceRoot().resolve(
            "org/pipelineframework/orchestrator/SqsWorkPoller.java")).contains("workItemAction.handle("));
        assertTrue(Files.readString(sourceRoot().resolve(
            "org/pipelineframework/awaitable/sqs/SqsAwaitCompletionPoller.java")).contains("completionAction.handle("));
        assertTrue(Files.readString(sourceRoot().resolve(
            "org/pipelineframework/orchestrator/SqsTransitionWorkerPoller.java")).contains("transitionWorkerAction.handle("));
    }

    private static Path sourceRoot() {
        Path fromModuleRoot = Path.of("src/main/java");
        if (Files.exists(fromModuleRoot)) {
            return fromModuleRoot;
        }
        Path fromRepoRoot = Path.of("runtime-aws/src/main/java");
        if (Files.exists(fromRepoRoot)) {
            return fromRepoRoot;
        }
        throw new IllegalStateException("Cannot locate runtime-aws source root from " + Path.of("").toAbsolutePath());
    }

    private static String stripComments(String code) {
        return code
            .replaceAll("(?s)/\\*.*?\\*/", "")
            .replaceAll("(?m)//.*$", "");
    }
}
