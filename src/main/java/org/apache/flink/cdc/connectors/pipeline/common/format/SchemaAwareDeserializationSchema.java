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

import org.apache.flink.api.common.serialization.DeserializationSchema;
import org.apache.flink.cdc.common.event.TableId;
import org.apache.flink.util.Collector;

import java.io.IOException;

/**
 * Event decoding contract VVR calls that combines Flink deserialization with table-schema state.
 *
 * <p>VVR delivers raw messages in a source task and manages table schemas through {@link
 * SchemaAware}. Implementations must satisfy {@link DeserializationSchema} serialization and
 * distribution requirements. VVR checkpoints table schemas in Kafka split state and re-injects
 * them through {@link SchemaAware#setTableSchema}; it does not checkpoint arbitrary fields of this
 * object. Custom format authors must implement inherited decoding and schema methods; they override
 * the two default methods only when their format needs that behavior.
 *
 * @param <T> output element type; VVR format factories use {@code Event}
 */
public interface SchemaAwareDeserializationSchema<T> extends DeserializationSchema<T>, SchemaAware {

    /**
     * Decodes a message without an embedded table identifier when VVR provides a default table.
     *
     * <p>VVR calls this while the source task is running. {@code message} may be {@code null} or an
     * empty array: when tombstone conversion is enabled VVR routes null to {@link
     * #deserializeEmptyMessage(TableId, Collector)}, but otherwise it passes null here. {@code
     * tableId} and {@code out} are non-null. The default implementation delegates to {@link
     * #deserialize(byte[], Collector)}, does not use the table identifier, and emits only through
     * the collector. I/O failures throw {@link IOException}. Only custom formats that need the
     * table identifier should override it, and every implementation must handle raw null safely.
     *
     * @param message raw message bytes, possibly {@code null} or empty
     * @param tableId non-null default table identifier supplied by VVR
     * @param out non-null collector for zero or more results
     * @throws IOException when underlying decoding has an I/O error
     */
    default void deserialize(byte[] message, TableId tableId, Collector<T> out) throws IOException {
        deserialize(message, out);
    }

    /**
     * Handles an empty message recognized while the VVR source task is running.
     *
     * <p>{@code tableId} may be {@code null} when the key deserializer cannot identify a table;
     * {@code out} is non-null and results can only be emitted through the collector. The default
     * implementation leaves state unchanged and always throws {@link
     * UnsupportedOperationException}, declaring that the format does not support empty messages.
     * A custom format that supports them must override this method and keep schema callbacks
     * consistent with emitted results; I/O failures may throw {@link IOException}.
     *
     * @param tableId table identifier produced by key deserialization, possibly {@code null}
     * @param out non-null collector for empty-message results
     * @throws IOException when an overriding implementation has an I/O error
     * @throws UnsupportedOperationException always from the default implementation
     */
    default void deserializeEmptyMessage(TableId tableId, Collector<T> out) throws IOException {
        throw new UnsupportedOperationException("Not implemented.");
    }
}
