package org.pipelineframework.orchestrator;

import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import io.smallrye.mutiny.CompositeException;
import org.pipelineframework.command.CommandRetryableEffectException;
import org.pipelineframework.step.NonRetryableException;

/** Runtime-local mapping between portable failure data and executable exceptions. */
final class TransitionFailureRuntimeAdapter {
    private TransitionFailureRuntimeAdapter() {
    }

    static TransitionFailureEnvelope from(Throwable failure, int failedStepIndex) {
        Objects.requireNonNull(failure, "failure");
        Throwable classifiedFailure = findRemoteUnknown(failure)
            .<Throwable>map(unknown -> unknown)
            .or(() -> findNonRetryable(failure).<Throwable>map(nonRetryable -> nonRetryable))
            .or(() -> findIllegalArgument(failure).<Throwable>map(illegalArgument -> illegalArgument))
            .orElse(failure);
        Optional<TransitionWorkerFailureException> workerFailure = findWorkerFailure(failure);
        int resolvedStepIndex = failedStepIndex >= 0
            ? failedStepIndex
            : workerFailure.map(TransitionWorkerFailureException::failedStepIndex).orElse(-1);
        Optional<String> resolvedCommandId = CommandRetryableEffectException.find(failure)
            .map(CommandRetryableEffectException::commandId)
            .or(() -> workerFailure.flatMap(TransitionWorkerFailureException::failedCommandId));
        String failureClass = classifiedFailure instanceof IllegalArgumentException
            ? IllegalArgumentException.class.getName()
            : classifiedFailure.getClass().getName();
        String message = Optional.ofNullable(classifiedFailure.getMessage()).orElse("");
        return new TransitionFailureEnvelope(
            failureClass,
            message,
            resolvedStepIndex,
            resolvedCommandId);
    }

    private static Optional<TransitionWorkerFailureException> findWorkerFailure(Throwable failure) {
        Set<Throwable> seen = Collections.newSetFromMap(new IdentityHashMap<>());
        for (Throwable current = failure; current != null && seen.add(current); current = current.getCause()) {
            if (current instanceof TransitionWorkerFailureException workerFailure) {
                return Optional.of(workerFailure);
            }
        }
        return Optional.empty();
    }

    private static Optional<RemoteTransitionOutcomeUnknownException> findRemoteUnknown(Throwable failure) {
        Set<Throwable> seen = Collections.newSetFromMap(new IdentityHashMap<>());
        for (Throwable current = failure; current != null && seen.add(current); current = current.getCause()) {
            if (current instanceof RemoteTransitionOutcomeUnknownException unknown) return Optional.of(unknown);
        }
        return Optional.empty();
    }

    private static Optional<NonRetryableException> findNonRetryable(Throwable failure) {
        Set<Throwable> seen = Collections.newSetFromMap(new IdentityHashMap<>());
        Throwable current = failure;
        while (current != null && seen.add(current)) {
            if (current instanceof NonRetryableException nonRetryable) {
                return Optional.of(nonRetryable);
            }
            current = current.getCause();
        }
        return Optional.empty();
    }

    private static Optional<IllegalArgumentException> findIllegalArgument(Throwable failure) {
        return findThrowable(failure, IllegalArgumentException.class);
    }

    private static <T extends Throwable> Optional<T> findThrowable(Throwable failure, Class<T> targetType) {
        java.util.ArrayDeque<Throwable> queue = new java.util.ArrayDeque<>();
        Set<Throwable> seen = Collections.newSetFromMap(new IdentityHashMap<>());
        queue.add(failure);
        while (!queue.isEmpty()) {
            Throwable current = queue.removeFirst();
            if (!seen.add(current)) {
                continue;
            }
            if (targetType.isInstance(current)) {
                return Optional.of(targetType.cast(current));
            }
            Throwable cause = current.getCause();
            if (cause != null && cause != current) {
                queue.add(cause);
            }
            for (Throwable suppressed : current.getSuppressed()) {
                if (suppressed != null && suppressed != current) {
                    queue.add(suppressed);
                }
            }
            if (current instanceof CompositeException composite) {
                for (Throwable causeItem : composite.getCauses()) {
                    if (causeItem != null && causeItem != current) {
                        queue.add(causeItem);
                    }
                }
            }
        }
        return Optional.empty();
    }

    static RuntimeException toException(TransitionFailureEnvelope failure) {
        Objects.requireNonNull(failure, "failure");
        if (RemoteTransitionOutcomeUnknownException.class.getName().equals(failure.failureClass())) {
            // This portable failure preserves disposition, not transport measurements.
            return new RemoteTransitionOutcomeUnknownException("worker-reported", "pinned-worker", -1, -1,
                new IllegalStateException(failure.message()));
        }
        if (isNonRetryableFailureClass(failure.failureClass())) {
            String message = failure.message() == null || failure.message().isBlank()
                ? failure.failureClass()
                : failure.message();
            if (failure.failedStepIndex() >= 0 || failure.failedCommandId().isPresent()) {
                return new NonRetryableException(
                    message,
                    new TransitionWorkerFailureException(
                        message, failure.failedStepIndex(), failure.failedCommandId()));
            }
            return new NonRetryableException(message);
        }
        String suffix = failure.message() == null || failure.message().isBlank()
            ? ""
            : ": " + failure.message();
        return new TransitionWorkerFailureException(
            failure.failureClass() + suffix,
            failure.failedStepIndex(),
            failure.failedCommandId());
    }

    private static boolean isNonRetryableFailureClass(String failureClass) {
        if (NonRetryableException.class.getName().equals(failureClass)
            || IllegalArgumentException.class.getName().equals(failureClass)) {
            return true;
        }
        try {
            ClassLoader contextLoader = Thread.currentThread().getContextClassLoader();
            ClassLoader loader = contextLoader == null
                ? TransitionFailureRuntimeAdapter.class.getClassLoader()
                : contextLoader;
            Class<?> failureType = Class.forName(failureClass, false, loader);
            return NonRetryableException.class.isAssignableFrom(failureType)
                || IllegalArgumentException.class.isAssignableFrom(failureType);
        } catch (ClassNotFoundException | LinkageError ignored) {
            return false;
        }
    }
}
