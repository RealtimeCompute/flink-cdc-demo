/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.flink.cdc.common.sink;

import org.apache.flink.cdc.common.annotation.Experimental;
import org.apache.flink.cdc.common.event.SchemaChangeEvent;

import java.io.Serializable;

/**
 * A pluggable trigger that is invoked when a {@link SchemaChangeEvent} is about to be applied to
 * the downstream system. Implementations can inspect the event and execute arbitrary logic such as
 * stopping the job (by throwing an exception), sending alerts, logging, or any other custom
 * behavior.
 *
 * <p>If the implementation throws an unchecked exception (e.g., {@link RuntimeException}), the
 * schema change will be aborted and the job will fail. This is the intended way for a trigger to
 * stop the pipeline.
 *
 * <p>The trigger is instantiated via reflection using the user-provided fully-qualified class name
 * configured through {@code schema.change.trigger}. All schema change events are dispatched to the
 * configured trigger; filtering by event type is the responsibility of the implementation.
 *
 * <p>Implementations must be {@link Serializable} because they may be transferred across the Flink
 * cluster.
 */
@Experimental
public interface SchemaChangeTrigger extends Serializable, AutoCloseable {

    /**
     * Called when a schema change event is about to be applied. The implementation can inspect the
     * event and execute arbitrary logic. To stop the job, throw a {@link RuntimeException}.
     *
     * <p>Long-running implementations should respond promptly to thread interruption so that job
     * cancellation can stop callbacks before closing their resources.
     *
     * @param event the schema change event to inspect
     */
    void onSchemaChange(SchemaChangeEvent event);

    /**
     * Lifecycle method called when the trigger is first initialized. Override to perform setup
     * tasks such as opening connections or initializing state.
     *
     * @throws Exception if initialization fails
     */
    default void open() throws Exception {}

    /**
     * Lifecycle method called when the trigger is being shut down. Override to release resources.
     *
     * @throws Exception if cleanup fails
     */
    @Override
    default void close() throws Exception {}
}
