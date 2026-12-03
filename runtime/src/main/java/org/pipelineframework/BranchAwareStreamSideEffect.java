package org.pipelineframework;

import java.util.ArrayDeque;
import java.util.Deque;
import java.util.Objects;
import java.util.concurrent.Flow;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;

import io.smallrye.mutiny.Multi;
import io.smallrye.mutiny.operators.AbstractMulti;
import io.smallrye.mutiny.subscription.MultiSubscriber;
import org.pipelineframework.branching.BranchExecutionTracker;
import org.pipelineframework.branching.StepBranchingDescriptor;
import org.pipelineframework.telemetry.PipelineStepTelemetry;

/**
 * Routes an intra-execution {@link Multi} through a stream-capable side-effect step while preserving
 * branch-aware skip, provenance, and strict Reactive Streams backpressure semantics.
 */
final class BranchAwareStreamSideEffect<I> extends AbstractMulti<Object> {

    private final Multi<Object> upstream;
    private final Function<Multi<I>, Multi<I>> sideEffectStream;
    private final Class<?> stepClass;
    private final String stepKey;
    private final StepBranchingDescriptor descriptor;
    private final BranchExecutionTracker tracker;
    private final PipelineStepTelemetry telemetry;
    private final PipelineStepTelemetry.ReplayScope replayScope;
    private final Runnable onOutputCleanup;

    BranchAwareStreamSideEffect(
        Multi<Object> upstream,
        Function<Multi<I>, Multi<I>> sideEffectStream,
        Class<?> stepClass,
        String stepKey,
        StepBranchingDescriptor descriptor,
        BranchExecutionTracker tracker,
        PipelineStepTelemetry telemetry,
        PipelineStepTelemetry.ReplayScope replayScope,
        Runnable onOutputCleanup
    ) {
        this.upstream = Objects.requireNonNull(upstream, "upstream");
        this.sideEffectStream = Objects.requireNonNull(sideEffectStream, "sideEffectStream");
        this.stepClass = Objects.requireNonNull(stepClass, "stepClass");
        this.stepKey = Objects.requireNonNull(stepKey, "stepKey");
        this.descriptor = Objects.requireNonNull(descriptor, "descriptor");
        this.tracker = Objects.requireNonNull(tracker, "tracker");
        this.telemetry = Objects.requireNonNull(telemetry, "telemetry");
        this.replayScope = replayScope;
        this.onOutputCleanup = Objects.requireNonNull(onOutputCleanup, "onOutputCleanup");
    }

    @Override
    public void subscribe(MultiSubscriber<? super Object> downstream) {
        Objects.requireNonNull(downstream, "downstream");
        Coordinator<I> coordinator = new Coordinator<>(
            downstream,
            stepClass,
            stepKey,
            descriptor,
            tracker,
            telemetry,
            replayScope,
            onOutputCleanup);
        downstream.onSubscribe(coordinator.downstreamSubscription());
        Multi<I> transformed;
        try {
            transformed = Objects.requireNonNull(
                sideEffectStream.apply(coordinator.applicableMulti()),
                "sideEffectStream returned null");
        } catch (Throwable failure) {
            coordinator.fail(failure);
            return;
        }
        transformed.subscribe(coordinator.persistedSubscriber());
        upstream.subscribe(coordinator.upstreamSubscriber());
    }

    private static final class Coordinator<I> {
        private final MultiSubscriber<? super Object> downstream;
        private final Class<?> stepClass;
        private final String stepKey;
        private final StepBranchingDescriptor descriptor;
        private final BranchExecutionTracker tracker;
        private final PipelineStepTelemetry telemetry;
        private final PipelineStepTelemetry.ReplayScope replayScope;
        private final Runnable onOutputCleanup;

        private final Object stateLock = new Object();
        private final Deque<Object> readyQueue = new ArrayDeque<>();
        private final AtomicInteger drainWip = new AtomicInteger();
        private final AtomicBoolean terminated = new AtomicBoolean();
        private final AtomicBoolean cancelled = new AtomicBoolean();

        private Flow.Subscription upstreamSub;
        private Flow.Subscription persistedSub;
        private MultiSubscriber<? super I> applicableSubscriber;

        private long downstreamDemand;
        private long persistedOutstanding;
        private long applicableRequested;
        private long upstreamInFlight;
        private long persistedInFlight;

        private boolean upstreamCompleted;
        private boolean persistedCompleted;
        private Throwable terminalFailure;

        private Coordinator(
            MultiSubscriber<? super Object> downstream,
            Class<?> stepClass,
            String stepKey,
            StepBranchingDescriptor descriptor,
            BranchExecutionTracker tracker,
            PipelineStepTelemetry telemetry,
            PipelineStepTelemetry.ReplayScope replayScope,
            Runnable onOutputCleanup
        ) {
            this.downstream = downstream;
            this.stepClass = stepClass;
            this.stepKey = stepKey;
            this.descriptor = descriptor;
            this.tracker = tracker;
            this.telemetry = telemetry;
            this.replayScope = replayScope;
            this.onOutputCleanup = onOutputCleanup;
        }

        Flow.Subscription downstreamSubscription() {
            return new Flow.Subscription() {
                @Override
                public void request(long n) {
                    if (n <= 0L) {
                        fail(new IllegalArgumentException("Reactive Streams rule 3.9: demand must be positive"));
                        return;
                    }
                    Flow.Subscription toRequestPersisted = null;
                    long persistedDelta = 0L;
                    Flow.Subscription toRequestUpstream = null;
                    long upstreamDelta = 0L;
                    synchronized (stateLock) {
                        if (cancelled.get() || terminated.get()) {
                            return;
                        }
                        downstreamDemand = addCap(downstreamDemand, n);
                        if (persistedSub != null) {
                            persistedDelta = computePersistedDeltaLocked();
                            if (persistedDelta > 0L) {
                                persistedOutstanding = addCap(persistedOutstanding, persistedDelta);
                                toRequestPersisted = persistedSub;
                            }
                        }
                        if (upstreamSub != null) {
                            upstreamDelta = computeUpstreamDeltaLocked();
                            if (upstreamDelta > 0L) {
                                upstreamInFlight = addCap(upstreamInFlight, upstreamDelta);
                                toRequestUpstream = upstreamSub;
                            }
                        }
                    }
                    if (toRequestPersisted != null && persistedDelta > 0L) {
                        toRequestPersisted.request(persistedDelta);
                    }
                    if (toRequestUpstream != null && upstreamDelta > 0L) {
                        toRequestUpstream.request(upstreamDelta);
                    }
                    drain();
                }

                @Override
                public void cancel() {
                    cancelAll();
                }
            };
        }

        Multi<I> applicableMulti() {
            return new AbstractMulti<>() {
                @Override
                public void subscribe(MultiSubscriber<? super I> subscriber) {
                    boolean alreadyCompleted;
                    Throwable alreadyFailed;
                    synchronized (stateLock) {
                        applicableSubscriber = subscriber;
                        alreadyCompleted = upstreamCompleted;
                        alreadyFailed = terminalFailure;
                    }
                    subscriber.onSubscribe(new Flow.Subscription() {
                        @Override
                        public void request(long n) {
                            if (n <= 0L) {
                                fail(new IllegalArgumentException("Reactive Streams rule 3.9: demand must be positive"));
                                return;
                            }
                            Flow.Subscription toRequestUpstream = null;
                            long upstreamDelta = 0L;
                            synchronized (stateLock) {
                                if (cancelled.get() || terminated.get()) {
                                    return;
                                }
                                applicableRequested = addCap(applicableRequested, n);
                                if (upstreamSub != null) {
                                    upstreamDelta = computeUpstreamDeltaLocked();
                                    if (upstreamDelta > 0L) {
                                        upstreamInFlight = addCap(upstreamInFlight, upstreamDelta);
                                        toRequestUpstream = upstreamSub;
                                    }
                                }
                            }
                            if (toRequestUpstream != null && upstreamDelta > 0L) {
                                toRequestUpstream.request(upstreamDelta);
                            }
                        }

                        @Override
                        public void cancel() {
                            cancelAll();
                        }
                    });
                    if (alreadyFailed != null) {
                        subscriber.onFailure(alreadyFailed);
                    } else if (alreadyCompleted) {
                        subscriber.onCompletion();
                    }
                }
            };
        }

        MultiSubscriber<I> persistedSubscriber() {
            return new MultiSubscriber<>() {
                @Override
                public void onSubscribe(Flow.Subscription subscription) {
                    long delta = 0L;
                    boolean shouldCancel = false;
                    synchronized (stateLock) {
                        if (cancelled.get() || terminated.get()) {
                            shouldCancel = true;
                        } else {
                            persistedSub = subscription;
                            delta = computePersistedDeltaLocked();
                            if (delta > 0L) {
                                persistedOutstanding = addCap(persistedOutstanding, delta);
                            }
                        }
                    }
                    if (shouldCancel) {
                        subscription.cancel();
                        return;
                    }
                    if (delta > 0L) {
                        subscription.request(delta);
                    }
                }

                @Override
                public void onItem(I output) {
                    if (cancelled.get() || terminated.get()) {
                        return;
                    }
                    onOutputCleanup.run();
                    tracker.recordExecuted(output);
                    telemetry.recordOutput(replayScope, output);
                    synchronized (stateLock) {
                        if (cancelled.get() || terminated.get()) {
                            return;
                        }
                        if (persistedInFlight > 0L) {
                            persistedInFlight--;
                        }
                        if (persistedOutstanding > 0L && persistedOutstanding != Long.MAX_VALUE) {
                            persistedOutstanding--;
                        }
                        readyQueue.addLast(output);
                    }
                    drain();
                }

                @Override
                public void onFailure(Throwable failure) {
                    fail(failure);
                }

                @Override
                public void onCompletion() {
                    synchronized (stateLock) {
                        persistedCompleted = true;
                    }
                    drain();
                }
            };
        }

        MultiSubscriber<Object> upstreamSubscriber() {
            return new MultiSubscriber<>() {
                @Override
                public void onSubscribe(Flow.Subscription subscription) {
                    long delta = 0L;
                    boolean shouldCancel = false;
                    synchronized (stateLock) {
                        if (cancelled.get() || terminated.get()) {
                            shouldCancel = true;
                        } else {
                            upstreamSub = subscription;
                            delta = computeUpstreamDeltaLocked();
                            if (delta > 0L) {
                                upstreamInFlight = addCap(upstreamInFlight, delta);
                            }
                        }
                    }
                    if (shouldCancel) {
                        subscription.cancel();
                        return;
                    }
                    if (delta > 0L) {
                        subscription.request(delta);
                    }
                }

                @Override
                @SuppressWarnings("unchecked")
                public void onItem(Object raw) {
                    if (cancelled.get() || terminated.get()) {
                        return;
                    }
                    boolean skipByObserver = descriptor.afterStepObserver() && tracker.wasLastStepSkipped(raw);
                    I applicable = skipByObserver ? null : (I) descriptor.applicableItem(raw);
                    if (applicable == null) {
                        if (descriptor.terminal()) {
                            fail(PipelineStepExecutor.terminalMismatch(descriptor, raw));
                            return;
                        }
                        tracker.recordSkipped(raw);
                        telemetry.recordSkip(
                            stepClass,
                            stepKey,
                            raw,
                            descriptor.acceptedContracts(),
                            descriptor.variantIdentity(raw));
                        Flow.Subscription toRequestUpstream = null;
                        long upstreamDelta = 0L;
                        synchronized (stateLock) {
                            if (cancelled.get() || terminated.get()) {
                                return;
                            }
                            if (upstreamInFlight > 0L) {
                                upstreamInFlight--;
                            }
                            readyQueue.addLast(raw);
                            if (upstreamSub != null) {
                                upstreamDelta = computeUpstreamDeltaLocked();
                                if (upstreamDelta > 0L) {
                                    upstreamInFlight = addCap(upstreamInFlight, upstreamDelta);
                                    toRequestUpstream = upstreamSub;
                                }
                            }
                        }
                        drain();
                        if (toRequestUpstream != null && upstreamDelta > 0L) {
                            toRequestUpstream.request(upstreamDelta);
                        }
                        return;
                    }

                    MultiSubscriber<? super I> target;
                    synchronized (stateLock) {
                        if (cancelled.get() || terminated.get()) {
                            return;
                        }
                        if (upstreamInFlight > 0L) {
                            upstreamInFlight--;
                        }
                        if (applicableRequested > 0L && applicableRequested != Long.MAX_VALUE) {
                            applicableRequested--;
                        }
                        persistedInFlight++;
                        target = applicableSubscriber;
                    }
                    if (target != null) {
                        target.onItem(applicable);
                    }
                }

                @Override
                public void onFailure(Throwable failure) {
                    MultiSubscriber<? super I> target;
                    synchronized (stateLock) {
                        upstreamCompleted = true;
                        target = applicableSubscriber;
                    }
                    if (target != null) {
                        target.onFailure(failure);
                    } else {
                        fail(failure);
                    }
                }

                @Override
                public void onCompletion() {
                    MultiSubscriber<? super I> target;
                    synchronized (stateLock) {
                        upstreamCompleted = true;
                        target = applicableSubscriber;
                    }
                    if (target != null) {
                        target.onCompletion();
                    } else {
                        synchronized (stateLock) {
                            persistedCompleted = true;
                        }
                        drain();
                    }
                }
            };
        }

        private long computePersistedDeltaLocked() {
            if (downstreamDemand == Long.MAX_VALUE) {
                return persistedOutstanding == Long.MAX_VALUE ? 0L : Long.MAX_VALUE;
            }
            long target = Math.max(0L, downstreamDemand - readyQueue.size());
            return persistedOutstanding >= target ? 0L : target - persistedOutstanding;
        }

        private long computeUpstreamDeltaLocked() {
            long neededByApplicable;
            if (applicableRequested == Long.MAX_VALUE) {
                neededByApplicable = Long.MAX_VALUE;
            } else {
                neededByApplicable = Math.max(0L, applicableRequested - upstreamInFlight);
            }
            if (neededByApplicable <= 0L) {
                return 0L;
            }
            if (downstreamDemand == Long.MAX_VALUE) {
                return neededByApplicable;
            }
            long committed = addCap(addCap(readyQueue.size(), persistedInFlight), upstreamInFlight);
            long room = Math.max(0L, downstreamDemand - committed);
            return Math.min(room, neededByApplicable);
        }

        private void drain() {
            if (drainWip.getAndIncrement() != 0) {
                return;
            }
            int missed = 1;
            for (;;) {
                while (!cancelled.get()) {
                    Object next = null;
                    Throwable failureToEmit = null;
                    boolean completeToEmit = false;
                    Flow.Subscription toRequestUpstream = null;
                    long upstreamDelta = 0L;
                    Flow.Subscription toRequestPersisted = null;
                    long persistedDelta = 0L;

                    synchronized (stateLock) {
                        if (terminalFailure != null) {
                            if (terminated.compareAndSet(false, true)) {
                                failureToEmit = terminalFailure;
                                readyQueue.clear();
                            }
                        } else if (downstreamDemand > 0L && !readyQueue.isEmpty()) {
                            next = readyQueue.pollFirst();
                            if (downstreamDemand != Long.MAX_VALUE) {
                                downstreamDemand--;
                            }
                            if (persistedSub != null) {
                                persistedDelta = computePersistedDeltaLocked();
                                if (persistedDelta > 0L) {
                                    persistedOutstanding = addCap(persistedOutstanding, persistedDelta);
                                    toRequestPersisted = persistedSub;
                                }
                            }
                            if (upstreamSub != null) {
                                upstreamDelta = computeUpstreamDeltaLocked();
                                if (upstreamDelta > 0L) {
                                    upstreamInFlight = addCap(upstreamInFlight, upstreamDelta);
                                    toRequestUpstream = upstreamSub;
                                }
                            }
                        } else if (persistedCompleted && readyQueue.isEmpty()) {
                            if (terminated.compareAndSet(false, true)) {
                                completeToEmit = true;
                            }
                        }
                    }

                    if (failureToEmit != null) {
                        downstream.onFailure(failureToEmit);
                        return;
                    }
                    if (next != null) {
                        downstream.onItem(next);
                        if (toRequestPersisted != null && persistedDelta > 0L) {
                            toRequestPersisted.request(persistedDelta);
                        }
                        if (toRequestUpstream != null && upstreamDelta > 0L) {
                            toRequestUpstream.request(upstreamDelta);
                        }
                        continue;
                    }
                    if (completeToEmit) {
                        downstream.onCompletion();
                        return;
                    }
                    break;
                }
                missed = drainWip.addAndGet(-missed);
                if (missed == 0) {
                    return;
                }
            }
        }

        void fail(Throwable failure) {
            Throwable resolved = failure == null ? new IllegalStateException("Branch-aware stream side effect failed") : failure;
            Flow.Subscription up;
            Flow.Subscription persisted;
            synchronized (stateLock) {
                if (terminalFailure == null) {
                    terminalFailure = resolved;
                }
                up = upstreamSub;
                persisted = persistedSub;
            }
            if (up != null) {
                up.cancel();
            }
            if (persisted != null) {
                persisted.cancel();
            }
            drain();
        }

        private void cancelAll() {
            if (!cancelled.compareAndSet(false, true)) {
                return;
            }
            Flow.Subscription up;
            Flow.Subscription persisted;
            synchronized (stateLock) {
                up = upstreamSub;
                persisted = persistedSub;
                readyQueue.clear();
            }
            if (up != null) {
                up.cancel();
            }
            if (persisted != null) {
                persisted.cancel();
            }
        }

        private static long addCap(long current, long delta) {
            if (current == Long.MAX_VALUE || delta == Long.MAX_VALUE) {
                return Long.MAX_VALUE;
            }
            long sum = current + delta;
            return sum < 0L ? Long.MAX_VALUE : sum;
        }
    }
}
