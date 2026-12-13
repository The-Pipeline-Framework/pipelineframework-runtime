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

package org.pipelineframework.context;

/**
 * Thrown when an invocation reaches a transport boundary after its absolute dispatch deadline has elapsed.
 */
public class DispatchDeadlineExceededException extends RuntimeException {
    private final long deadlineEpochMs;
    private final long nowEpochMs;
    private final String boundary;

    /**
     * Creates a new deadline exceeded exception for the given transport boundary.
     *
     * @param deadlineEpochMs absolute deadline in epoch milliseconds
     * @param nowEpochMs current wall-clock time in epoch milliseconds
     * @param boundary logical boundary name for diagnostics
     */
    public DispatchDeadlineExceededException(long deadlineEpochMs, long nowEpochMs, String boundary) {
        super("Dispatch deadline exceeded before invocation at " + boundary
            + " (deadlineEpochMs=" + deadlineEpochMs
            + ", nowEpochMs=" + nowEpochMs + ")");
        this.deadlineEpochMs = deadlineEpochMs;
        this.nowEpochMs = nowEpochMs;
        this.boundary = boundary;
    }

    /**
     * Returns the expired absolute deadline in epoch milliseconds.
     *
     * @return absolute deadline in epoch milliseconds
     */
    public long deadlineEpochMs() {
        return deadlineEpochMs;
    }

    /**
     * Returns the wall-clock timestamp when the deadline was checked.
     *
     * @return current epoch milliseconds
     */
    public long nowEpochMs() {
        return nowEpochMs;
    }

    /**
     * Returns the logical boundary name where the expired deadline was rejected.
     *
     * @return boundary name
     */
    public String boundary() {
        return boundary;
    }
}
