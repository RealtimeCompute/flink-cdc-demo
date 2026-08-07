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

import org.apache.flink.cdc.common.configuration.Configuration;
import org.apache.flink.cdc.common.event.Event;
import org.apache.flink.cdc.common.factories.Factory;
import org.apache.flink.cdc.common.inference.SchemaInferenceStrategy;

import java.time.ZoneId;

/**
 * Factory contract VVR Kafka Pipeline uses to create deserializers and schema parsers.
 *
 * <p>VVR discovers implementations through {@link Factory}, then calls this contract during
 * source initialization to create data and metadata components. The factory itself must not keep
 * task-local state; returned components must be distributable and expose their table schemas
 * through {@link SchemaAware} so VVR can manage split checkpoint state. Custom format authors must
 * implement all methods.
 */
public interface DeserializationFormatFactory extends Factory {

    /**
     * Creates the schema-aware event deserializer while VVR initializes the Kafka data source.
     *
     * <p>VVR calls this after option parsing and before job submission. All arguments are
     * non-null and provide inference policy, format configuration, and time context. The result
     * must be non-null, distributable, and implement the schema callbacks VVR uses for startup and
     * recovery. There is no checked exception; creation failures should be descriptive runtime
     * exceptions. Custom format authors must implement this method.
     *
     * @param schemaInferenceStrategy non-null schema inference policy chosen by VVR
     * @param formatOptions non-null format configuration parsed by VVR
     * @param zoneId non-null Pipeline time zone
     * @return non-null, serializable event deserializer
     */
    SchemaAwareDeserializationSchema<Event> createDeserializationSchema(
            SchemaInferenceStrategy schemaInferenceStrategy,
            Configuration formatOptions,
            ZoneId zoneId);

    /**
     * Creates a single-record schema parser while VVR initializes the metadata source.
     *
     * <p>After creation, VVR calls {@link RecordSchemaParser#open()} in the task. Both arguments
     * are non-null and provide configuration and time context. The returned parser must be
     * non-null, serializable, and able to initialize again after recovery. This method has no
     * checked exception; construction failures should be descriptive runtime exceptions. Custom
     * format authors must implement it.
     *
     * @param formatOptions non-null format configuration parsed by VVR
     * @param zoneId non-null Pipeline time zone
     * @return non-null, distributable schema parser
     */
    RecordSchemaParser createRecordSchemaParser(Configuration formatOptions, ZoneId zoneId);

    /**
     * Tells VVR whether the metadata source can read in parallel.
     *
     * <p>VVR calls this before choosing metadata-source parallelism. {@code formatOptions} is
     * non-null; {@code true} permits multiple subtasks to read safely, while {@code false}
     * requires serial reading. The method must not change state or return {@code null}; invalid
     * configuration should cause a runtime exception. Custom format authors must implement it.
     *
     * @param formatOptions non-null format configuration parsed by VVR
     * @return whether a parallel metadata source is supported
     */
    boolean isParallelMetadataSource(Configuration formatOptions);
}
