package org.pipelineframework;

import java.util.ArrayDeque;
import java.util.Deque;
import java.util.Objects;
import java.util.Optional;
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
 * branch-aware skip, provenance, input ordering across skips and asynchronous effects, bounded input
 * lookahead, and Reactive Streams Rule 2.7 serialised child subscription control.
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

    /**
     * Single-owner serialiser for {@link Flow.Subscription#request(long)} and
     * {@link Flow.Subscription#cancel()} calls on a child subscription (Reactive Streams Rule 2.7).
     */
    private static final class SerialSubscription {
        private final Object lock = new Object();
        private Flow.Subscription subscription;
        private long pendingRequests;
        private boolean cancelRequested;
        private boolean cancelDelivered;
        private boolean draining;
        private boolean drainPending;

        void set(Flow.Subscription sub) {
            Objects.requireNonNull(sub, "subscription");
            boolean duplicate = false;
            synchronized (lock) {
                if (subscription != null) {
                    duplicate = true;
                } else {
                    subscription = sub;
                }
            }
            if (duplicate) {
                sub.cancel();
                return;
            }
            drain();
        }

        void request(long n) {
            if (n <= 0L) {
                return;
            }
            synchronized (lock) {
                if (cancelRequested) {
                    return;
                }
                pendingRequests = addCap(pendingRequests, n);
            }
            drain();
        }

        void cancel() {
            synchronized (lock) {
                cancelRequested = true;
                pendingRequests = 0L;
            }
            drain();
        }

        private void drain() {
            synchronized (lock) {
                if (draining) {
                    drainPending = true;
                    return;
                }
                draining = true;
            }
            boolean releasedNormally = false;
            try {
                for (;;) {
                    Flow.Subscription target;
                    boolean doCancel = false;
                    long toRequest = 0L;
                    synchronized (lock) {
                        drainPending = false;
                        target = subscription;
                        if (target == null) {
                            draining = false;
                            releasedNormally = true;
                            return;
                        }
                        if (cancelRequested) {
                            if (!cancelDelivered) {
                                cancelDelivered = true;
                                doCancel = true;
                            }
                        } else if (pendingRequests > 0L) {
                            toRequest = pendingRequests;
                            pendingRequests = 0L;
                        }
                    }
                    if (doCancel) {
                        target.cancel();
                        continue;
                    }
                    if (toRequest > 0L) {
                        target.request(toRequest);
                        continue;
                    }
                    synchronized (lock) {
                        if (!drainPending) {
                            draining = false;
                            releasedNormally = true;
                            return;
                        }
                    }
                }
            } finally {
                if (!releasedNormally) {
                    synchronized (lock) {
                        draining = false;
                    }
                }
            }
        }
    }

    /** Preserves original arrival order between skipped items and asynchronous applicable outputs. */
    private static final class OutputSlot {
        private final Object inputItem;
        private boolean ready;
        private Object value;

        private OutputSlot(boolean ready, Object value, Object inputItem) {
            this.ready = ready;
            this.value = value;
            this.inputItem = inputItem;
        }

        static OutputSlot readySkipped(Object value) {
            return new OutputSlot(true, value, null);
        }

        static OutputSlot pendingApplicable(Object inputItem) {
            return new OutputSlot(false, null, inputItem);
        }

        boolean matchesInput(Object candidate) {
            return inputItem == candidate || (inputItem != null && inputItem.equals(candidate));
        }

        void complete(Object output) {
            this.value = output;
            this.ready = true;
        }
    }

    private static final class Coordinator<I> {
        private static final long MAX_BLOCKED_SKIP_LOOKAHEAD = 1024L;

        private final MultiSubscriber<? super Object> downstream;
        private final Class<?> stepClass;
        private final String stepKey;
        private final StepBranchingDescriptor descriptor;
        private final BranchExecutionTracker tracker;
        private final PipelineStepTelemetry telemetry;
        private final PipelineStepTelemetry.ReplayScope replayScope;
        private final Runnable onOutputCleanup;

        private final Object stateLock = new Object();
        private final Deque<OutputSlot> outputSlots = new ArrayDeque<>();
        private final Deque<OutputSlot> pendingApplicableSlots = new ArrayDeque<>();
        private final SerialSubscription upstreamActor = new SerialSubscription();
        private final SerialSubscription persistedActor = new SerialSubscription();
        private final AtomicInteger drainWip = new AtomicInteger();
        private final AtomicBoolean terminated = new AtomicBoolean();
        private final AtomicBoolean downstreamCancelled = new AtomicBoolean();
        private final AtomicBoolean applicableCancelled = new AtomicBoolean();

        private boolean upstreamSubscribed;
        private boolean persistedSubscribed;
        private MultiSubscriber<? super I> applicableSubscriber;

        private long downstreamDemand;
        private long persistedOutstanding;
        private long applicableRequested;
        private long upstreamInFlight;

        private boolean upstreamCompleted;
        private boolean persistedCompleted;
        private Throwable terminalFailure;
        private Throwable immediateFailure;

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
                        failImmediate(new IllegalArgumentException("Reactive Streams rule 3.9: demand must be positive"));
                        return;
                    }
                    long persistedDelta = 0L;
                    long upstreamDelta = 0L;
                    synchronized (stateLock) {
                        if (downstreamCancelled.get() || terminated.get() || immediateFailure != null) {
                            return;
                        }
                        downstreamDemand = addCap(downstreamDemand, n);
                        if (terminalFailure == null) {
                            if (persistedSubscribed) {
                                persistedDelta = computePersistedDeltaLocked();
                                if (persistedDelta > 0L) {
                                    persistedOutstanding = addCap(persistedOutstanding, persistedDelta);
                                }
                            }
                            if (upstreamSubscribed && !applicableCancelled.get()) {
                                upstreamDelta = computeUpstreamDeltaLocked();
                                if (upstreamDelta > 0L) {
                                    upstreamInFlight = addCap(upstreamInFlight, upstreamDelta);
                                }
                            }
                        }
                    }
                    if (persistedDelta > 0L) {
                        persistedActor.request(persistedDelta);
                    }
                    if (upstreamDelta > 0L) {
                        upstreamActor.request(upstreamDelta);
                    }
                    drain();
                }

                @Override
                public void cancel() {
                    cancelFromDownstream();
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
                            long upstreamDelta = 0L;
                            synchronized (stateLock) {
                                if (downstreamCancelled.get() || applicableCancelled.get()
                                    || terminated.get() || terminalFailure != null) {
                                    return;
                                }
                                applicableRequested = addCap(applicableRequested, n);
                                if (upstreamSubscribed) {
                                    upstreamDelta = computeUpstreamDeltaLocked();
                                    if (upstreamDelta > 0L) {
                                        upstreamInFlight = addCap(upstreamInFlight, upstreamDelta);
                                    }
                                }
                            }
                            if (upstreamDelta > 0L) {
                                upstreamActor.request(upstreamDelta);
                            }
                        }

                        @Override
                        public void cancel() {
                            // Cancelling the child side-effect input stops upstream pulls without
                            // suppressing terminal error/completion delivery to downstream.
                            if (applicableCancelled.compareAndSet(false, true)) {
                                upstreamActor.cancel();
                            }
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
                    persistedActor.set(subscription);
                    long delta = 0L;
                    boolean shouldCancel = false;
                    synchronized (stateLock) {
                        if (downstreamCancelled.get() || terminated.get() || terminalFailure != null) {
                            shouldCancel = true;
                        } else {
                            persistedSubscribed = true;
                            delta = computePersistedDeltaLocked();
                            if (delta > 0L) {
                                persistedOutstanding = addCap(persistedOutstanding, delta);
                            }
                        }
                    }
                    if (shouldCancel) {
                        persistedActor.cancel();
                        return;
                    }
                    if (delta > 0L) {
                        persistedActor.request(delta);
                    }
                }

                @Override
                public void onItem(I output) {
                    if (downstreamCancelled.get() || terminated.get()) {
                        return;
                    }
                    onOutputCleanup.run();
                    tracker.recordExecuted(output);
                    telemetry.recordOutput(replayScope, output);
                    synchronized (stateLock) {
                        if (downstreamCancelled.get() || terminated.get() || terminalFailure != null) {
                            return;
                        }
                        if (persistedOutstanding > 0L && persistedOutstanding != Long.MAX_VALUE) {
                            persistedOutstanding--;
                        }
                        Optional<OutputSlot> slot = resolvePendingSlotLocked(output);
                        if (slot.isPresent()) {
                            slot.get().complete(output);
                        } else {
                            outputSlots.addLast(OutputSlot.readySkipped(output));
                        }
                    }
                    drain();
                }

                @Override
                public void onFailure(Throwable failure) {
                    fail(failure);
                }

                @Override
                public void onCompletion() {
                    boolean cancelUpstream = false;
                    synchronized (stateLock) {
                        persistedCompleted = true;
                        if (!pendingApplicableSlots.isEmpty()) {
                            for (OutputSlot abandoned : pendingApplicableSlots) {
                                outputSlots.remove(abandoned);
                            }
                            pendingApplicableSlots.clear();
                        }
                        if (!upstreamCompleted && applicableCancelled.compareAndSet(false, true)) {
                            cancelUpstream = true;
                        }
                    }
                    if (cancelUpstream) {
                        upstreamActor.cancel();
                    }
                    drain();
                }
            };
        }

        MultiSubscriber<Object> upstreamSubscriber() {
            return new MultiSubscriber<>() {
                @Override
                public void onSubscribe(Flow.Subscription subscription) {
                    upstreamActor.set(subscription);
                    long delta = 0L;
                    boolean shouldCancel = false;
                    synchronized (stateLock) {
                        if (downstreamCancelled.get() || applicableCancelled.get()
                            || terminated.get() || terminalFailure != null) {
                            shouldCancel = true;
                        } else {
                            upstreamSubscribed = true;
                            delta = computeUpstreamDeltaLocked();
                            if (delta > 0L) {
                                upstreamInFlight = addCap(upstreamInFlight, delta);
                            }
                        }
                    }
                    if (shouldCancel) {
                        upstreamActor.cancel();
                        return;
                    }
                    if (delta > 0L) {
                        upstreamActor.request(delta);
                    }
                }

                @Override
                @SuppressWarnings("unchecked")
                public void onItem(Object raw) {
                    if (downstreamCancelled.get() || terminated.get()) {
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
                        long upstreamDelta = 0L;
                        synchronized (stateLock) {
                            if (downstreamCancelled.get() || terminated.get() || terminalFailure != null) {
                                return;
                            }
                            if (upstreamInFlight > 0L) {
                                upstreamInFlight--;
                            }
                            outputSlots.addLast(OutputSlot.readySkipped(raw));
                            if (upstreamSubscribed && !applicableCancelled.get()) {
                                upstreamDelta = computeUpstreamDeltaLocked();
                                if (upstreamDelta > 0L) {
                                    upstreamInFlight = addCap(upstreamInFlight, upstreamDelta);
                                }
                            }
                        }
                        drain();
                        if (upstreamDelta > 0L) {
                            upstreamActor.request(upstreamDelta);
                        }
                        return;
                    }

                    MultiSubscriber<? super I> target;
                    synchronized (stateLock) {
                        if (downstreamCancelled.get() || applicableCancelled.get()
                            || terminated.get() || terminalFailure != null) {
                            return;
                        }
                        if (upstreamInFlight > 0L) {
                            upstreamInFlight--;
                        }
                        if (applicableRequested > 0L && applicableRequested != Long.MAX_VALUE) {
                            applicableRequested--;
                        }
                        OutputSlot slot = OutputSlot.pendingApplicable(applicable);
                        outputSlots.addLast(slot);
                        pendingApplicableSlots.addLast(slot);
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
                    if (target != null && !applicableCancelled.get()) {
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
                    if (target != null && !applicableCancelled.get()) {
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

        private Optional<OutputSlot> resolvePendingSlotLocked(I output) {
            OutputSlot head = pendingApplicableSlots.peekFirst();
            if (head == null) {
                return Optional.empty();
            }
            if (head.matchesInput(output)) {
                return Optional.of(pendingApplicableSlots.pollFirst());
            }
            OutputSlot matched = null;
            for (OutputSlot candidate : pendingApplicableSlots) {
                if (candidate.matchesInput(output)) {
                    matched = candidate;
                    break;
                }
            }
            if (matched == null) {
                return Optional.of(pendingApplicableSlots.pollFirst());
            }
            while (!pendingApplicableSlots.isEmpty()) {
                OutputSlot current = pendingApplicableSlots.pollFirst();
                if (current == matched) {
                    return Optional.of(current);
                }
                outputSlots.remove(current);
            }
            return Optional.of(matched);
        }

        private long readyPrefixCountLocked() {
            long count = 0L;
            for (OutputSlot slot : outputSlots) {
                if (!slot.ready) {
                    break;
                }
                count++;
            }
            return count;
        }

        private long resolvedWaitingLocked() {
            return Math.max(0L, (long) outputSlots.size() - pendingApplicableSlots.size());
        }

        private long computePersistedDeltaLocked() {
            if (downstreamDemand == Long.MAX_VALUE) {
                return persistedOutstanding == Long.MAX_VALUE ? 0L : Long.MAX_VALUE;
            }
            long target = Math.max(0L, downstreamDemand - readyPrefixCountLocked());
            return persistedOutstanding >= target ? 0L : target - persistedOutstanding;
        }

        private long computeUpstreamDeltaLocked() {
            if (downstreamDemand <= 0L) {
                return 0L;
            }
            long readyPrefix = readyPrefixCountLocked();
            if (downstreamDemand != Long.MAX_VALUE && readyPrefix >= downstreamDemand) {
                return 0L;
            }
            long neededByApplicable;
            if (applicableRequested == Long.MAX_VALUE) {
                if (downstreamDemand == Long.MAX_VALUE) {
                    return Long.MAX_VALUE;
                }
                long satisfiedOrInFlight = addCap(
                    addCap(readyPrefix, pendingApplicableSlots.size()),
                    upstreamInFlight);
                neededByApplicable = Math.max(0L, downstreamDemand - satisfiedOrInFlight);
            } else {
                neededByApplicable = Math.max(0L, applicableRequested - upstreamInFlight);
            }
            if (neededByApplicable <= 0L) {
                return 0L;
            }
            if (downstreamDemand == Long.MAX_VALUE) {
                return neededByApplicable;
            }
            long blockedSkips = Math.max(0L, resolvedWaitingLocked() - readyPrefix);
            long skipLookaheadBudget = Math.max(0L, MAX_BLOCKED_SKIP_LOOKAHEAD - blockedSkips);
            return Math.min(neededByApplicable, skipLookaheadBudget);
        }

        private void drain() {
            if (drainWip.getAndIncrement() != 0) {
                return;
            }
            int missed = 1;
            for (;;) {
                while (!downstreamCancelled.get()) {
                    Object next = null;
                    Throwable failureToEmit = null;
                    boolean completeToEmit = false;
                    long upstreamDelta = 0L;
                    long persistedDelta = 0L;

                    synchronized (stateLock) {
                        if (immediateFailure != null) {
                            if (terminated.compareAndSet(false, true)) {
                                failureToEmit = immediateFailure;
                                outputSlots.clear();
                                pendingApplicableSlots.clear();
                            }
                        } else if (downstreamDemand > 0L
                            && !outputSlots.isEmpty()
                            && outputSlots.peekFirst().ready) {
                            next = outputSlots.pollFirst().value;
                            if (downstreamDemand != Long.MAX_VALUE) {
                                downstreamDemand--;
                            }
                            if (terminalFailure == null) {
                                if (persistedSubscribed) {
                                    persistedDelta = computePersistedDeltaLocked();
                                    if (persistedDelta > 0L) {
                                        persistedOutstanding = addCap(persistedOutstanding, persistedDelta);
                                    }
                                }
                                if (upstreamSubscribed && !applicableCancelled.get()) {
                                    upstreamDelta = computeUpstreamDeltaLocked();
                                    if (upstreamDelta > 0L) {
                                        upstreamInFlight = addCap(upstreamInFlight, upstreamDelta);
                                    }
                                }
                            }
                        } else if (terminalFailure != null
                            && (outputSlots.isEmpty() || !outputSlots.peekFirst().ready)) {
                            if (terminated.compareAndSet(false, true)) {
                                failureToEmit = terminalFailure;
                                outputSlots.clear();
                                pendingApplicableSlots.clear();
                            }
                        } else if (persistedCompleted && outputSlots.isEmpty()) {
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
                        if (persistedDelta > 0L) {
                            persistedActor.request(persistedDelta);
                        }
                        if (upstreamDelta > 0L) {
                            upstreamActor.request(upstreamDelta);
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
            Throwable resolved = failure == null
                ? new IllegalStateException("Branch-aware stream side effect failed")
                : failure;
            synchronized (stateLock) {
                if (terminalFailure == null) {
                    terminalFailure = resolved;
                }
            }
            applicableCancelled.set(true);
            upstreamActor.cancel();
            persistedActor.cancel();
            drain();
        }

        private void failImmediate(Throwable failure) {
            Throwable resolved = failure == null
                ? new IllegalStateException("Branch-aware stream side effect failed")
                : failure;
            synchronized (stateLock) {
                if (immediateFailure == null) {
                    immediateFailure = resolved;
                }
                if (terminalFailure == null) {
                    terminalFailure = resolved;
                }
            }
            applicableCancelled.set(true);
            upstreamActor.cancel();
            persistedActor.cancel();
            drain();
        }

        private void cancelFromDownstream() {
            if (!downstreamCancelled.compareAndSet(false, true)) {
                return;
            }
            applicableCancelled.set(true);
            synchronized (stateLock) {
                outputSlots.clear();
                pendingApplicableSlots.clear();
            }
            upstreamActor.cancel();
            persistedActor.cancel();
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
