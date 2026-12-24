package org.pipelineframework.orchestrator;

import java.time.Duration;
import java.util.Optional;

import io.smallrye.mutiny.Uni;

/**
 * Permit for a tenant-scoped transition admission.
 */
@FunctionalInterface
public interface ControlPlaneTransitionPermit extends AutoCloseable {

    ControlPlaneTransitionPermit NOOP = () -> {
    };

    /**
     * Release the transition permit.
     */
    @Override
    void close();

    /**
     * Reactive counterpart of {@link #close()} that awaits a bounded best-effort attempt to finish
     * any asynchronous or remote release I/O before completing. Reactive and serverless callers
     * (such as AWS Lambda) should await this {@link Uni} before completing an invocation so remote
     * slot releases are not frozen mid-flight; on remote failure or timeout, lease expiry remains
     * the fallback bound.
     *
     * @return completion signal once the bounded permit release attempt has finished
     */
    default Uni<Void> closeAsync() {
        return Uni.createFrom().voidItem().invoke(this::close);
    }

    /**
     * Null-safe reactive helper for callers whose test doubles may mock this interface without
     * stubbing {@link #closeAsync()}.
     *
     * @param permit transition permit, or {@code null}
     * @return completion signal once the permit release has completed
     */
    static Uni<Void> closeAsyncOrFallback(ControlPlaneTransitionPermit permit) {
        if (permit == null) {
            return Uni.createFrom().voidItem();
        }
        Uni<Void> uni = permit.closeAsync();
        return uni != null ? uni : Uni.createFrom().voidItem().invoke(permit::close);
    }

    /**
     * Optional maximum active duration covered by this permit's underlying lease.
     * Callers enforcing distributed permits must bound transition execution within this duration.
     *
     * @return maximum active transition duration, or empty when unbounded by a lease
     */
    default Optional<Duration> maxActiveDuration() {
        return Optional.empty();
    }

    /**
     * No-op transition permit.
     *
     * @return no-op permit
     */
    static ControlPlaneTransitionPermit noop() {
        return NOOP;
    }
}
