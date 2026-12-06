/*
 * Copyright (c) 2023-2026 Mariano Barcia
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.pipelineframework.plugin.persistence;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.Flow;
import java.util.function.Function;

import io.smallrye.mutiny.Multi;
import io.smallrye.mutiny.Uni;
import io.smallrye.mutiny.operators.AbstractMulti;
import io.smallrye.mutiny.subscription.Cancellable;
import io.smallrye.mutiny.subscription.MultiSubscriber;

/**
 * Demand-driven ("coalesce-while-busy") intra-execution batching operator for reactive side-effect
 * streams (ADR-0099).
 *
 * <p>Unlike fixed-count or timer-based batchers, this operator:</p>
 * <ul>
 *   <li>never requests more items from upstream than {@code min(maxBatchSize, outstandingDownstreamDemand)},
 *       preserving strict Reactive Streams backpressure against downstream boundaries such as
 *       {@code AwaitAdmissionCoordinator};</li>
 *   <li>never stalls sparse or single-item streams waiting for a timer or full batch: the first
 *       available item starts a batch immediately when idle;</li>
 *   <li>coalesces any additional items that arrive while a batch write is in flight (up to
 *       {@code maxBatchSize}) into the next single transaction;</li>
 *   <li>enforces durability-before-emission by only emitting items downstream after their batch
 *       completes successfully; and</li>
 *   <li>preserves partial committed progress when a fallback reports committed prefix items before
 *       a subsequent failure.</li>
 * </ul>
 */
final class DemandDrivenBatchOperator<T> extends AbstractMulti<T> {

    /**
     * Outcome of persisting one batch chunk, allowing fallback paths to emit committed prefix items
     * downstream in order before terminating the stream with the failing item's error.
     */
    record BatchOutcome<T>(List<T> committedItems, Optional<Throwable> failure) {
        BatchOutcome {
            committedItems = committedItems == null ? List.of() : List.copyOf(committedItems);
            failure = failure == null ? Optional.empty() : failure;
        }

        static <T> BatchOutcome<T> success(List<T> items) {
            return new BatchOutcome<>(items, Optional.empty());
        }

        static <T> BatchOutcome<T> partialFailure(List<T> committedItems, Throwable failure) {
            return new BatchOutcome<>(
                committedItems,
                Optional.of(Objects.requireNonNull(failure, "failure must not be null")));
        }
    }

    private final Multi<T> upstream;
    private final int maxBatchSize;
    private final Function<List<T>, Uni<BatchOutcome<T>>> batchProcessor;

    private DemandDrivenBatchOperator(
        Multi<T> upstream,
        int maxBatchSize,
        Function<List<T>, Uni<BatchOutcome<T>>> batchProcessor
    ) {
        this.upstream = Objects.requireNonNull(upstream, "upstream must not be null");
        if (maxBatchSize < 1) {
            throw new IllegalArgumentException("maxBatchSize must be >= 1, got: " + maxBatchSize);
        }
        this.maxBatchSize = maxBatchSize;
        this.batchProcessor = Objects.requireNonNull(batchProcessor, "batchProcessor must not be null");
    }

    static <T> Multi<T> apply(
        Multi<T> upstream,
        int maxBatchSize,
        Function<List<T>, Uni<List<T>>> batchProcessor
    ) {
        Objects.requireNonNull(batchProcessor, "batchProcessor must not be null");
        return applyWithOutcome(
            upstream,
            maxBatchSize,
            batch -> {
                Uni<List<T>> result = Objects.requireNonNull(
                    batchProcessor.apply(batch), "batchProcessor returned null Uni");
                return result.onItem().transform(BatchOutcome::success);
            });
    }

    static <T> Multi<T> applyWithOutcome(
        Multi<T> upstream,
        int maxBatchSize,
        Function<List<T>, Uni<BatchOutcome<T>>> batchProcessor
    ) {
        return new DemandDrivenBatchOperator<>(upstream, maxBatchSize, batchProcessor);
    }

    @Override
    public void subscribe(MultiSubscriber<? super T> downstream) {
        Objects.requireNonNull(downstream, "downstream must not be null");
        BatchProcessorSubscriber<T> subscriber = new BatchProcessorSubscriber<>(downstream, maxBatchSize, batchProcessor);
        upstream.subscribe().withSubscriber(subscriber);
    }

    private static final class BatchProcessorSubscriber<T>
        implements MultiSubscriber<T>, Flow.Subscription {

        private final MultiSubscriber<? super T> downstream;
        private final int maxBatchSize;
        private final Function<List<T>, Uni<BatchOutcome<T>>> batchProcessor;

        private final Object lock = new Object();
        private final ArrayDeque<T> buffer = new ArrayDeque<>();
        private final ArrayDeque<T> readyToEmit = new ArrayDeque<>();

        private Flow.Subscription upstreamSubscription;
        private Cancellable inFlightBatch;
        private long downstreamDemand;
        private long requestedFromUpstream;
        private int inFlightBatchSize;
        private boolean upstreamCompleted;
        private Throwable failure;
        private Throwable deferredFailure;
        private boolean cancelled;
        private boolean terminated;
        private boolean draining;
        private boolean drainPending;

        private BatchProcessorSubscriber(
            MultiSubscriber<? super T> downstream,
            int maxBatchSize,
            Function<List<T>, Uni<BatchOutcome<T>>> batchProcessor
        ) {
            this.downstream = downstream;
            this.maxBatchSize = maxBatchSize;
            this.batchProcessor = batchProcessor;
        }

        @Override
        public void onSubscribe(Flow.Subscription subscription) {
            Objects.requireNonNull(subscription, "subscription must not be null");
            boolean shouldCancel = false;
            synchronized (lock) {
                if (upstreamSubscription != null || cancelled || terminated) {
                    shouldCancel = true;
                } else {
                    upstreamSubscription = subscription;
                }
            }
            if (shouldCancel) {
                subscription.cancel();
                return;
            }
            downstream.onSubscribe(this);
            drain();
        }

        @Override
        public void onItem(T item) {
            Objects.requireNonNull(item, "Reactive Streams item must not be null");
            synchronized (lock) {
                if (cancelled || terminated || deferredFailure != null) {
                    return;
                }
                if (requestedFromUpstream > 0) {
                    requestedFromUpstream--;
                }
                buffer.addLast(item);
            }
            drain();
        }

        @Override
        public void onFailure(Throwable throwable) {
            Objects.requireNonNull(throwable, "throwable must not be null");
            Cancellable toCancel;
            synchronized (lock) {
                if (cancelled || terminated || deferredFailure != null || failure != null) {
                    return;
                }
                // Preserve any already-committed items queued in readyToEmit so downstream
                // observes every committed item before the stream terminates with the failure.
                deferredFailure = throwable;
                toCancel = inFlightBatch;
                inFlightBatch = null;
                inFlightBatchSize = 0;
                buffer.clear();
            }
            if (toCancel != null) {
                toCancel.cancel();
            }
            drain();
        }

        @Override
        public void onCompletion() {
            synchronized (lock) {
                if (cancelled || terminated) {
                    return;
                }
                upstreamCompleted = true;
            }
            drain();
        }

        @Override
        public void request(long n) {
            if (n <= 0) {
                failInvalidDemand(n);
                return;
            }
            synchronized (lock) {
                if (cancelled || terminated) {
                    return;
                }
                downstreamDemand = addCapped(downstreamDemand, n);
            }
            drain();
        }

        @Override
        public void cancel() {
            Flow.Subscription upstreamToCancel;
            Cancellable batchToCancel;
            synchronized (lock) {
                if (cancelled) {
                    return;
                }
                cancelled = true;
                upstreamToCancel = upstreamSubscription;
                batchToCancel = inFlightBatch;
                inFlightBatch = null;
                inFlightBatchSize = 0;
                buffer.clear();
                readyToEmit.clear();
            }
            if (batchToCancel != null) {
                batchToCancel.cancel();
            }
            if (upstreamToCancel != null) {
                upstreamToCancel.cancel();
            }
        }

        private void failInvalidDemand(long n) {
            Flow.Subscription upstreamToCancel;
            Cancellable batchToCancel;
            synchronized (lock) {
                if (cancelled || terminated) {
                    return;
                }
                if (failure == null) {
                    failure = new IllegalArgumentException(
                        "Demand must be positive (Reactive Streams Rule 3.9), got: " + n);
                }
                upstreamToCancel = upstreamSubscription;
                batchToCancel = inFlightBatch;
                inFlightBatch = null;
                inFlightBatchSize = 0;
                buffer.clear();
                readyToEmit.clear();
            }
            if (batchToCancel != null) {
                batchToCancel.cancel();
            }
            if (upstreamToCancel != null) {
                upstreamToCancel.cancel();
            }
            drain();
        }

        private void onBatchOutcome(BatchOutcome<T> outcome) {
            Flow.Subscription upstreamToCancel = null;
            synchronized (lock) {
                if (cancelled || terminated) {
                    return;
                }
                inFlightBatch = null;
                inFlightBatchSize = 0;
                if (outcome != null && !outcome.committedItems().isEmpty()) {
                    readyToEmit.addAll(outcome.committedItems());
                }
                if (outcome != null && outcome.failure().isPresent()) {
                    if (deferredFailure == null) {
                        deferredFailure = outcome.failure().get();
                    }
                    buffer.clear();
                    upstreamToCancel = upstreamSubscription;
                }
            }
            if (upstreamToCancel != null) {
                upstreamToCancel.cancel();
            }
            drain();
        }

        private void onBatchFailure(Throwable batchError) {
            Flow.Subscription upstreamToCancel;
            synchronized (lock) {
                if (cancelled || terminated || deferredFailure != null || failure != null) {
                    return;
                }
                inFlightBatch = null;
                inFlightBatchSize = 0;
                // Emit any previously committed items already queued in readyToEmit before failing.
                deferredFailure = batchError;
                upstreamToCancel = upstreamSubscription;
                buffer.clear();
            }
            if (upstreamToCancel != null) {
                upstreamToCancel.cancel();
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
                while (true) {
                    T nextItemToEmit = null;
                    List<T> batchToDispatch = null;
                    long upstreamRequestToSend = 0L;
                    Flow.Subscription upstreamSub = null;
                    Throwable terminalFailure = null;
                    boolean emitComplete = false;

                    synchronized (lock) {
                        drainPending = false;
                        if (cancelled || terminated) {
                            draining = false;
                            releasedNormally = true;
                            return;
                        }

                        if (failure != null) {
                            terminalFailure = failure;
                            terminated = true;
                        } else if (!readyToEmit.isEmpty() && downstreamDemand > 0) {
                            nextItemToEmit = readyToEmit.pollFirst();
                            if (downstreamDemand != Long.MAX_VALUE) {
                                downstreamDemand--;
                            }
                        } else if (deferredFailure != null && readyToEmit.isEmpty()) {
                            terminalFailure = deferredFailure;
                            terminated = true;
                        } else if (deferredFailure == null && inFlightBatchSize == 0 && !buffer.isEmpty()) {
                            int count = Math.min(maxBatchSize, buffer.size());
                            List<T> chunk = new ArrayList<>(count);
                            for (int i = 0; i < count; i++) {
                                chunk.add(buffer.pollFirst());
                            }
                            batchToDispatch = List.copyOf(chunk);
                            inFlightBatchSize = chunk.size();
                        } else if (deferredFailure == null
                            && upstreamCompleted
                            && buffer.isEmpty()
                            && readyToEmit.isEmpty()
                            && inFlightBatchSize == 0) {
                            emitComplete = true;
                            terminated = true;
                        } else if (deferredFailure == null && !upstreamCompleted && upstreamSubscription != null) {
                            long pendingTotal = addCapped(
                                (long) readyToEmit.size() + inFlightBatchSize + buffer.size(),
                                requestedFromUpstream);
                            long demandHeadroom = downstreamDemand == Long.MAX_VALUE
                                ? Long.MAX_VALUE
                                : Math.max(0L, downstreamDemand - pendingTotal);
                            long bufferHeadroom = Math.max(
                                0L,
                                maxBatchSize - addCapped(buffer.size(), requestedFromUpstream));
                            long toRequest = Math.min(demandHeadroom, bufferHeadroom);
                            if (toRequest > 0) {
                                requestedFromUpstream = addCapped(requestedFromUpstream, toRequest);
                                upstreamRequestToSend = toRequest;
                                upstreamSub = upstreamSubscription;
                            }
                        }
                    }

                    if (terminalFailure != null) {
                        downstream.onFailure(terminalFailure);
                        synchronized (lock) {
                            draining = false;
                            releasedNormally = true;
                        }
                        return;
                    }
                    if (nextItemToEmit != null) {
                        downstream.onItem(nextItemToEmit);
                        continue;
                    }
                    if (batchToDispatch != null) {
                        dispatchBatch(batchToDispatch);
                        continue;
                    }
                    if (emitComplete) {
                        downstream.onCompletion();
                        synchronized (lock) {
                            draining = false;
                            releasedNormally = true;
                        }
                        return;
                    }
                    if (upstreamRequestToSend > 0 && upstreamSub != null) {
                        upstreamSub.request(upstreamRequestToSend);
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

        private void dispatchBatch(List<T> chunk) {
            Uni<BatchOutcome<T>> batchUni;
            try {
                batchUni = Objects.requireNonNull(batchProcessor.apply(chunk),
                    "batchProcessor returned null Uni");
            } catch (Throwable syncFailure) {
                onBatchFailure(syncFailure);
                return;
            }
            Cancellable cancellable = batchUni.subscribe().with(
                this::onBatchOutcome,
                this::onBatchFailure);
            boolean cancelImmediately = false;
            synchronized (lock) {
                if (cancelled || terminated || failure != null || deferredFailure != null) {
                    cancelImmediately = true;
                } else if (inFlightBatchSize > 0) {
                    inFlightBatch = cancellable;
                }
            }
            if (cancelImmediately) {
                cancellable.cancel();
            }
        }

        private static long addCapped(long a, long b) {
            if (a == Long.MAX_VALUE || b == Long.MAX_VALUE) {
                return Long.MAX_VALUE;
            }
            long sum = a + b;
            return sum < 0 ? Long.MAX_VALUE : sum;
        }
    }
}
