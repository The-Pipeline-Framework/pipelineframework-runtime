package org.pipelineframework.orchestrator;

import org.jboss.logging.Logger;
import org.jboss.logging.MDC;

/**
 * Structured logging and JBoss Logging MDC correlation helpers for transition workers.
 *
 * <p>Only non-sensitive execution correlation metadata is placed in MDC or emitted in failure
 * log messages. Raw payloads, signing headers, shared secrets, and credentials are never logged.</p>
 */
public final class TransitionLoggingContext {

    public static final String MDC_EXECUTION_ID = "tpf.executionId";
    public static final String MDC_STEP_INDEX = "tpf.stepIndex";
    public static final String MDC_ATTEMPT = "tpf.attempt";
    public static final String MDC_PIPELINE_ID = "tpf.pipelineId";

    private TransitionLoggingContext() {
    }

    /**
     * Populates transition correlation keys in JBoss Logging MDC and returns the prior values
     * for unconditional restoration.
     *
     * @param command transition command envelope
     * @return snapshot of prior MDC values
     */
    public static Snapshot enter(TransitionCommandEnvelope command) {
        Snapshot previous = Snapshot.capture();
        if (command == null) {
            return previous;
        }
        putOrRemove(MDC_EXECUTION_ID, sanitizeToken(command.executionId()));
        MDC.put(MDC_STEP_INDEX, Integer.toString(command.currentStepIndex()));
        MDC.put(MDC_ATTEMPT, Integer.toString(command.attempt()));
        putOrRemove(MDC_PIPELINE_ID, sanitizeToken(command.pipelineId()));
        return previous;
    }

    /**
     * Restores the previously captured MDC values, removing any key that had no prior value.
     *
     * @param previous snapshot returned by {@link #enter(TransitionCommandEnvelope)}
     */
    public static void restore(Snapshot previous) {
        if (previous == null) {
            clear();
            return;
        }
        restoreKey(MDC_EXECUTION_ID, previous.executionId());
        restoreKey(MDC_STEP_INDEX, previous.stepIndex());
        restoreKey(MDC_ATTEMPT, previous.attempt());
        restoreKey(MDC_PIPELINE_ID, previous.pipelineId());
    }

    /**
     * Unconditionally removes all transition correlation keys from JBoss Logging MDC.
     */
    public static void clear() {
        MDC.remove(MDC_EXECUTION_ID);
        MDC.remove(MDC_STEP_INDEX);
        MDC.remove(MDC_ATTEMPT);
        MDC.remove(MDC_PIPELINE_ID);
    }

    /**
     * Emits a structured worker transition failure log including the full Java stack trace.
     *
     * @param logger logger to emit to
     * @param command transition command envelope
     * @param stepIndex failed step index when known, or negative to fall back to command step index
     * @param failure transition failure throwable
     */
    public static void logTransitionFailure(
        Logger logger,
        TransitionCommandEnvelope command,
        int stepIndex,
        Throwable failure
    ) {
        if (logger == null || failure == null) {
            return;
        }
        String executionId = command == null ? "unknown" : safeToken(command.executionId());
        String pipelineId = command == null ? "unknown" : safeToken(command.pipelineId());
        int resolvedStepIndex = stepIndex >= 0
            ? stepIndex
            : (command == null ? -1 : command.currentStepIndex());
        int attempt = command == null ? -1 : command.attempt();
        Snapshot previous = enter(command);
        if (resolvedStepIndex >= 0) {
            MDC.put(MDC_STEP_INDEX, Integer.toString(resolvedStepIndex));
        }
        try {
            logger.errorf(
                failure,
                "event=worker_transition_failed executionId=%s stepIndex=%d attempt=%d pipelineId=%s failureClass=%s",
                executionId,
                resolvedStepIndex,
                attempt,
                pipelineId,
                failure.getClass().getName());
        } finally {
            restore(previous);
        }
    }

    private static void putOrRemove(String key, String value) {
        if (value == null || value.isBlank()) {
            MDC.remove(key);
        } else {
            MDC.put(key, value);
        }
    }

    private static void restoreKey(String key, Object previous) {
        if (previous == null) {
            MDC.remove(key);
        } else {
            MDC.put(key, previous);
        }
    }

    private static String safeToken(String value) {
        String sanitized = sanitizeToken(value);
        return sanitized == null || sanitized.isBlank() ? "unknown" : sanitized;
    }

    private static String sanitizeToken(String value) {
        if (value == null) {
            return null;
        }
        StringBuilder sanitized = new StringBuilder(value.length());
        for (int i = 0; i < value.length(); i++) {
            char ch = value.charAt(i);
            if (!Character.isISOControl(ch)) {
                sanitized.append(ch);
            }
        }
        return sanitized.toString().trim();
    }

    /**
     * Snapshot of previous MDC correlation values for safe nested/thread-pool restoration.
     */
    public record Snapshot(
        Object executionId,
        Object stepIndex,
        Object attempt,
        Object pipelineId
    ) {
        static Snapshot capture() {
            return new Snapshot(
                MDC.get(MDC_EXECUTION_ID),
                MDC.get(MDC_STEP_INDEX),
                MDC.get(MDC_ATTEMPT),
                MDC.get(MDC_PIPELINE_ID));
        }
    }
}
