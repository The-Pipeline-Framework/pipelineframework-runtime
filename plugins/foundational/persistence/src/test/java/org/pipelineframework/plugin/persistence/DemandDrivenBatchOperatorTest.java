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

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.Flow;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

import io.smallrye.mutiny.Multi;
import io.smallrye.mutiny.Uni;
import io.smallrye.mutiny.helpers.test.AssertSubscriber;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class DemandDrivenBatchOperatorTest {

    @Test
    void respectsDownstreamDemandAndNeverOverPrefetchesPastAdmissionBudget() {
        AtomicLong totalRequestedFromUpstream = new AtomicLong();
        AtomicInteger produced = new AtomicInteger();
        List<Integer> batchSizes = new CopyOnWriteArrayList<>();

        Multi<Integer> upstream = Multi.createFrom().publisher(subscriber -> subscriber.onSubscribe(new Flow.Subscription() {
            private boolean cancelled;

            @Override
            public void request(long n) {
                if (cancelled) {
                    return;
                }
                totalRequestedFromUpstream.addAndGet(n);
                for (long i = 0; i < n; i++) {
                    int next = produced.incrementAndGet();
                    if (next <= 20) {
                        subscriber.onNext(next);
                    } else {
                        subscriber.onComplete();
                        return;
                    }
                }
            }

            @Override
            public void cancel() {
                cancelled = true;
            }
        }));

        Multi<Integer> batched = DemandDrivenBatchOperator.apply(upstream, 64, batch -> {
            batchSizes.add(batch.size());
            return Uni.createFrom().item(batch);
        });

        // Downstream simulates a tight AwaitAdmissionCoordinator budget of 3 slots.
        AssertSubscriber<Integer> downstream = batched.subscribe().withSubscriber(AssertSubscriber.create(0));
        assertEquals(0L, totalRequestedFromUpstream.get());

        downstream.request(3);
        assertEquals(List.of(1, 2, 3), downstream.getItems());
        assertEquals(3L, totalRequestedFromUpstream.get(), "Must never request past downstream demand");

        // Request 5 more slots.
        downstream.request(5);
        assertEquals(List.of(1, 2, 3, 4, 5, 6, 7, 8), downstream.getItems());
        assertEquals(8L, totalRequestedFromUpstream.get(), "Must stay bounded by cumulative downstream demand");
    }

    @Test
    void coalescesItemsArrivingWhileInFlightBatchIsBusyAndPreservesDurabilityBeforeEmission() {
        List<CompletableFuture<List<Integer>>> pendingBatches = new ArrayList<>();
        List<List<Integer>> dispatchedBatches = new ArrayList<>();
        AtomicInteger produced = new AtomicInteger();

        Multi<Integer> upstream = Multi.createFrom().publisher(subscriber -> subscriber.onSubscribe(new Flow.Subscription() {
            @Override
            public void request(long n) {
                for (long i = 0; i < n; i++) {
                    int next = produced.incrementAndGet();
                    if (next <= 10) {
                        subscriber.onNext(next);
                    } else {
                        subscriber.onComplete();
                        return;
                    }
                }
            }

            @Override
            public void cancel() {
            }
        }));

        // maxBatchSize = 4, async batch completion so we can verify durability-before-emission and coalescing.
        Multi<Integer> batched = DemandDrivenBatchOperator.apply(upstream, 4, batch -> {
            dispatchedBatches.add(batch);
            CompletableFuture<List<Integer>> future = new CompletableFuture<>();
            pendingBatches.add(future);
            return Uni.createFrom().completionStage(future);
        });

        AssertSubscriber<Integer> downstream = batched.subscribe().withSubscriber(AssertSubscriber.create(100));

        // First batch dispatched immediately; items are NOT emitted before the DB transaction commits.
        assertEquals(1, dispatchedBatches.size());
        assertTrue(downstream.getItems().isEmpty(), "Durability-before-emission: no item emitted before commit");

        // Complete batch 1 -> emits batch 1 items and immediately coalesces buffered items into batch 2 (up to maxBatchSize=4).
        pendingBatches.get(0).complete(dispatchedBatches.get(0));
        assertEquals(dispatchedBatches.get(0), downstream.getItems());
        assertEquals(2, dispatchedBatches.size());
        assertEquals(4, dispatchedBatches.get(1).size(), "Buffered items should coalesce up to maxBatchSize=4");

        // Drain remaining batches.
        int index = 1;
        while (index < pendingBatches.size()) {
            pendingBatches.get(index).complete(dispatchedBatches.get(index));
            index++;
        }

        downstream.assertCompleted();
        assertEquals(List.of(1, 2, 3, 4, 5, 6, 7, 8, 9, 10), downstream.getItems());
        assertTrue(dispatchedBatches.stream().allMatch(b -> b.size() <= 4));
    }

    @Test
    void singleItemStreamCommitsImmediatelyWithZeroWait() {
        List<List<String>> batches = new ArrayList<>();
        List<String> out = DemandDrivenBatchOperator.apply(
                Multi.createFrom().item("only-one"),
                64,
                batch -> {
                    batches.add(batch);
                    return Uni.createFrom().item(batch);
                })
            .collect().asList()
            .await().indefinitely();

        assertEquals(List.of("only-one"), out);
        assertEquals(List.of(List.of("only-one")), batches);
    }

    @Test
    void propagatesBatchFailureAndCancelsUpstream() {
        AtomicBoolean upstreamCancelled = new AtomicBoolean(false);
        Multi<Integer> upstream = Multi.createFrom().publisher(subscriber -> subscriber.onSubscribe(new Flow.Subscription() {
            @Override
            public void request(long n) {
                subscriber.onNext(1);
                subscriber.onNext(2);
            }

            @Override
            public void cancel() {
                upstreamCancelled.set(true);
            }
        }));

        RuntimeException boom = new RuntimeException("db failure");
        AssertSubscriber<Integer> downstream = DemandDrivenBatchOperator.apply(
                upstream,
                8,
                batch -> Uni.createFrom().failure(boom))
            .subscribe().withSubscriber(AssertSubscriber.create(10));

        downstream.assertFailedWith(RuntimeException.class, "db failure");
        assertTrue(upstreamCancelled.get());
        assertTrue(downstream.getItems().isEmpty());
    }

    @Test
    void cancelsInFlightBatchAndUpstreamOnDownstreamCancel() {
        AtomicBoolean upstreamCancelled = new AtomicBoolean(false);
        AtomicBoolean batchCancelled = new AtomicBoolean(false);

        Multi<Integer> upstream = Multi.createFrom().publisher(subscriber -> subscriber.onSubscribe(new Flow.Subscription() {
            @Override
            public void request(long n) {
                subscriber.onNext(1);
            }

            @Override
            public void cancel() {
                upstreamCancelled.set(true);
            }
        }));

        Multi<Integer> batched = DemandDrivenBatchOperator.apply(upstream, 8, batch ->
            Uni.createFrom().<List<Integer>>nothing()
                .onCancellation().invoke(() -> batchCancelled.set(true)));

        AssertSubscriber<Integer> downstream = batched.subscribe().withSubscriber(AssertSubscriber.create(5));
        assertFalse(upstreamCancelled.get());
        downstream.cancel();

        assertTrue(upstreamCancelled.get());
        assertTrue(batchCancelled.get());
    }

    @Test
    void partialFailureEmitsCommittedPrefixBeforeSignallingError() {
        RuntimeException itemError = new RuntimeException("second item failed");
        Multi<String> batched = DemandDrivenBatchOperator.applyWithOutcome(
            Multi.createFrom().items("a", "b", "c"),
            4,
            batch -> Uni.createFrom().item(
                DemandDrivenBatchOperator.BatchOutcome.partialFailure(List.of("a"), itemError)));

        AssertSubscriber<String> downstream = batched.subscribe().withSubscriber(AssertSubscriber.create(0));
        downstream.request(1);
        assertEquals(List.of("a"), downstream.getItems());
        downstream.assertFailedWith(RuntimeException.class, "second item failed");
    }

    @Test
    void cancelsInFlightBatchHandleWhenUpstreamFailsBeforeRegistration() {
        AtomicBoolean batchCancelled = new AtomicBoolean(false);
        java.util.concurrent.atomic.AtomicReference<Flow.Subscriber<? super Integer>> subscriberRef =
            new java.util.concurrent.atomic.AtomicReference<>();

        Multi<Integer> upstream = Multi.createFrom().publisher(subscriber -> {
            subscriberRef.set(subscriber);
            subscriber.onSubscribe(new Flow.Subscription() {
                private boolean emitted;

                @Override
                public void request(long n) {
                    if (!emitted) {
                        emitted = true;
                        subscriber.onNext(1);
                    }
                }

                @Override
                public void cancel() {
                }
            });
        });

        Multi<Integer> batched = DemandDrivenBatchOperator.apply(upstream, 4, batch -> {
            // Simulate upstream failing while batchProcessor is constructing the batch Uni,
            // before the returned handle is registered in dispatchBatch.
            subscriberRef.get().onError(new IllegalStateException("upstream failed mid-dispatch"));
            return Uni.createFrom().<List<Integer>>nothing()
                .onCancellation().invoke(() -> batchCancelled.set(true));
        });

        AssertSubscriber<Integer> downstream = batched.subscribe().withSubscriber(AssertSubscriber.create(4));
        downstream.assertFailedWith(IllegalStateException.class, "upstream failed mid-dispatch");
        assertTrue(batchCancelled.get(), "Returned batch handle must be cancelled when failure preceded registration");
    }

    @Test
    void upstreamFailureRacingWithCancelAfterPartialOutcomeStillEmitsCommittedPrefix() {
        RuntimeException itemError = new RuntimeException("second item failed");
        IllegalStateException racingUpstreamError = new IllegalStateException("upstream failed during cancel");

        Multi<String> upstream = Multi.createFrom().publisher(subscriber ->
            subscriber.onSubscribe(new Flow.Subscription() {
                private boolean emitted;

                @Override
                public void request(long n) {
                    if (!emitted) {
                        emitted = true;
                        subscriber.onNext("a");
                        subscriber.onNext("b");
                    }
                }

                @Override
                public void cancel() {
                    // Simulate an upstream onError racing into the narrow window right when
                    // onBatchOutcome releases its lock and cancels the upstream subscription.
                    subscriber.onError(racingUpstreamError);
                }
            }));

        Multi<String> batched = DemandDrivenBatchOperator.applyWithOutcome(
            upstream,
            4,
            batch -> Uni.createFrom().item(
                DemandDrivenBatchOperator.BatchOutcome.partialFailure(List.of("a"), itemError)));

        AssertSubscriber<String> downstream = batched.subscribe().withSubscriber(AssertSubscriber.create(0));
        downstream.request(1);
        assertEquals(List.of("a"), downstream.getItems(),
            "Committed prefix item must still be emitted even if upstream signals failure during cancel");
        downstream.assertFailedWith(RuntimeException.class, "second item failed");
    }
}
