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

package org.pipelineframework.config;

import io.quarkus.arc.Unremovable;
import io.smallrye.config.ConfigMapping;
import io.smallrye.config.WithDefault;
import io.smallrye.config.WithName;

/**
 * Host-level execution mode configuration for the runtime.
 */
@ConfigMapping(prefix = "pipeline.host")
@Unremovable
public interface PipelineHostConfig {

    /**
     * Enables read-only host mode, disabling background write loops, transition worker
     * endpoints, and write-side persistence startup guards and operations.
     *
     * @return {@code true} when this host runs in read-only mode
     */
    @WithName("read-only")
    @WithDefault("false")
    boolean readOnly();
}
