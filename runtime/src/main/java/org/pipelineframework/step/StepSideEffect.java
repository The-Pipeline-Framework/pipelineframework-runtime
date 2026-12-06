/*
 * Copyright (c) 2023-2025 Mariano Barcia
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

package org.pipelineframework.step;

import io.smallrye.mutiny.Multi;
import io.smallrye.mutiny.Uni;

/**
 * Interface for side effect pipeline steps that perform operations with side effects
 * but pass the original input item downstream unchanged.
 *
 * <p>This interface represents a 1 -&gt; side-effect (async) transformation where an input item
 * triggers an asynchronous side effect operation, but the original item continues down
 * the pipeline unchanged. Implementations that support intra-execution stream coalescing
 * (such as demand-driven batched persistence) may override {@link #supportsStreamExecution()}
 * and {@link #applyStream(Multi)}.</p>
 *
 * @param <I> the type of input item
 */
public interface StepSideEffect<I> extends Configurable, StepOneToOne<I, I> {

    /**
     * Declares whether this side-effect step provides a specialised intra-execution stream
     * execution path via {@link #applyStream(Multi)}.
     *
     * <p>A step returning {@code true} owns its intra-stream batching and concurrency strategy inside
     * {@link #applyStream(Multi)}; {@code pipeline.parallelism=PARALLEL} does not wrap the stream
     * in per-item {@code merge(maxConcurrency)}, although the executor still enforces
     * {@code ThreadSafety.UNSAFE} and {@code OrderingRequirement.STRICT_REQUIRED} policy guards
     * before entering stream execution.</p>
     *
     * @return {@code true} to execute over {@link Multi} streams via {@link #applyStream(Multi)},
     *         {@code false} to retain per-item {@link StepOneToOne} execution
     */
    default boolean supportsStreamExecution() {
        return false;
    }

    /**
     * Applies this side-effect step over an intra-execution stream while returning the original
     * items unchanged once their side effects complete.
     *
     * <p>The default implementation delegates each item sequentially to
     * {@link StepOneToOne#apply(Uni)} so configured per-item retry and rejection policies remain
     * intact without replaying previously completed items.</p>
     *
     * @param inputs the upstream stream within a single pipeline execution
     * @return the stream emitting the original items after side-effect completion
     */
    default Multi<I> applyStream(Multi<I> inputs) {
        return inputs.onItem()
            .transformToUni(item -> apply(Uni.createFrom().item(item)))
            .concatenate();
    }
}
