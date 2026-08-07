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

import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.cdc.common.event.TableId;
import org.apache.flink.cdc.common.schema.Schema;

import java.io.Serializable;
import java.util.Optional;

/**
 * Serializable contract VVR metadata sources use to parse a {@link Schema} from one raw record.
 *
 * <p>VVR calls {@link #open()} after it distributes an instance to a metadata task, then invokes
 * {@link #parseRecordSchema(byte[], TableId)} for each record. Configuration and necessary state
 * must be serializable; client resources should be created by {@code open()} and be recreatable
 * after failure recovery. Custom format authors must implement both methods.
 */
public interface RecordSchemaParser extends Serializable {

    /**
     * Initializes task resources after VVR deploys the parser and before it processes a message.
     *
     * <p>This lifecycle callback has no arguments or result and cannot rely on unserialized client
     * state. Implementations may create connections or caches, but they must be recreatable after
     * recovery. Initialization failures propagate to VVR as {@link Exception} and trigger its
     * recovery policy. Custom format authors must implement this method.
     *
     * @throws Exception when task-local parsing resources cannot be initialized
     */
    void open() throws Exception;

    /**
     * Parses a table identifier and schema from one raw message while the VVR metadata source runs.
     *
     * <p>{@code message} is normally non-null raw bytes and {@code defaultTableId} may be null when
     * the record is expected to carry its own identity. When the message carries a table identifier,
     * the result uses it and ignores the fallback; otherwise it uses the fallback. A non-empty
     * {@link Optional} contains a tuple
     * whose {@code f0}/{@code f1} are non-null table identifier/schema; an empty value means this
     * record cannot contribute a usable schema. Implementations may also return empty for
     * record-level dirty data so prefetch can continue. There is no checked exception; throw a
     * descriptive runtime exception only for failures that should enter VVR's ingestion error
     * handling instead of being skipped. Custom format authors must choose and document that policy
     * and implement this method.
     *
     * @param message raw record bytes to parse, normally non-null
     * @param defaultTableId possibly null fallback table when the message has no table identifier
     * @return optional non-null {@code (TableId, Schema)}, or empty when none can be inferred
     */
    Optional<Tuple2<TableId, Schema>> parseRecordSchema(byte[] message, TableId defaultTableId);
}
