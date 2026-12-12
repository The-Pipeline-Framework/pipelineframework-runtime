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

import java.util.Optional;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class DispatchDeadlineValidatorTest {

    @Test
    void acceptsMissingDeadline() {
        assertDoesNotThrow(() -> DispatchDeadlineValidator.ensureNotExpired((Long) null, "unit"));
        assertDoesNotThrow(() -> DispatchDeadlineValidator.ensureNotExpired(Optional.empty(), "unit"));
    }

    @Test
    void acceptsFutureDeadline() {
        assertDoesNotThrow(() -> DispatchDeadlineValidator.ensureNotExpired(
            System.currentTimeMillis() + 60_000L,
            "unit"));
    }

    @Test
    void acceptsFutureDeadlineFromOptional() {
        assertDoesNotThrow(() -> DispatchDeadlineValidator.ensureNotExpired(
            Optional.of(System.currentTimeMillis() + 60_000L),
            "unit"));
    }

    @Test
    void rejectsExpiredDeadline() {
        long expired = System.currentTimeMillis() - 1_000L;
        DispatchDeadlineExceededException ex = assertThrows(DispatchDeadlineExceededException.class,
            () -> DispatchDeadlineValidator.ensureNotExpired(expired, "unit"));
        assertEquals("unit", ex.boundary());
        assertEquals(expired, ex.deadlineEpochMs());
        assertTrue(ex.getMessage().contains("Dispatch deadline exceeded before invocation at unit"));
    }

    @Test
    void rejectsDeadlineAtExactCurrentTime() {
        long now = System.currentTimeMillis();
        DispatchDeadlineExceededException ex = assertThrows(DispatchDeadlineExceededException.class,
            () -> DispatchDeadlineValidator.ensureNotExpired(now, "unit"));
        assertEquals("unit", ex.boundary());
        assertEquals(now, ex.deadlineEpochMs());
    }
}
