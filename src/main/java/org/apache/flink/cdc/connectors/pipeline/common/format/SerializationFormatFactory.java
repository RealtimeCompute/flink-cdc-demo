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

package org.apache.flink.cdc.connectors.pipeline.common.format;

import org.apache.flink.api.common.serialization.SerializationSchema;
import org.apache.flink.cdc.common.configuration.Configuration;
import org.apache.flink.cdc.common.event.Event;
import org.apache.flink.cdc.common.factories.Factory;

import java.time.ZoneId;

/**
 * Factory contract that VVR Kafka Pipeline discovers and calls while initializing a sink format.
 *
 * <p>VVR uses the {@link Factory} lifecycle for discovery and option validation, then uses this
 * contract during sink creation. A factory must not retain task-local mutable state; its returned
 * schema must be serializable and safe to restore with a Flink task. Custom format authors must
 * implement this interface to integrate a serializer.
 */
public interface SerializationFormatFactory extends Factory {

    /**
     * Creates the event encoding schema when VVR creates the Kafka sink runtime.
     *
     * <p>VVR calls this after it has parsed format options and before it submits the job.
     * {@code formatOptions} and {@code zoneId} are non-null and supply format configuration and
     * time context respectively. The result must be non-null and serializable because Flink sends
     * it to parallel sink subtasks. This method has no checked exception; creation failures should
     * use a descriptive runtime exception. Custom format authors must implement it without relying
     * on client-only state.
     *
     * @param formatOptions non-null format configuration parsed by VVR
     * @param zoneId non-null Pipeline time zone
     * @return non-null, distributable schema that encodes CDC events
     */
    SerializationSchema<Event> createSerializationSchema(Configuration formatOptions, ZoneId zoneId);
}
