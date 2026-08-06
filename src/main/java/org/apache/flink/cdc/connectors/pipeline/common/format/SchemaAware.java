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

import org.apache.flink.cdc.common.event.TableId;
import org.apache.flink.cdc.common.schema.Schema;

/**
 * State-access contract through which VVR reads and updates table schemas during deserialization.
 *
 * <p>VVR reads schema after record decoding, copies it into Kafka split checkpoint state, and uses
 * the setter to install startup or restored schemas. VVR does not checkpoint arbitrary fields of
 * the deserializer object. A custom deserializer must implement both methods and keep its row
 * conversion consistent with the schemas visible through these callbacks.
 */
public interface SchemaAware {

    /**
     * Returns the current schema VVR needs to process the specified table's records.
     *
     * <p>VVR calls this during deserialization and schema coordination. {@code tableId} is
     * non-null; an implementation may return {@code null} when no schema is known so that VVR can
     * continue inference. VVR may copy a non-null result into split checkpoint state. There is no
     * checked exception; access failures should be runtime exceptions. Custom format authors must
     * implement this method.
     *
     * @param tableId non-null logical table identifier being processed by VVR
     * @return current schema, or {@code null} when it has not been inferred
     */
    Schema getTableSchema(TableId tableId);

    /**
     * Stores the table schema VVR inferred or evolved for later message decoding.
     *
     * <p>VVR calls this to install metadata inference results or schemas restored from Kafka split
     * checkpoint state. Both arguments are non-null; the implementation must make the association
     * available to subsequent decoding according to its inference strategy. The method has no
     * return value or checked exception; failures should be runtime exceptions. Custom format
     * authors must implement it.
     *
     * @param tableId non-null logical table identifier to update
     * @param schema non-null table schema to store
     */
    void setTableSchema(TableId tableId, Schema schema);
}
