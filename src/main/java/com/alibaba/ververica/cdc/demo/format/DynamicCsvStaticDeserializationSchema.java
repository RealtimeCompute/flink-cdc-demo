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

package com.alibaba.ververica.cdc.demo.format;

import java.io.IOException;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import org.apache.flink.api.common.serialization.DeserializationSchema;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.cdc.common.event.CreateTableEvent;
import org.apache.flink.cdc.common.event.DataChangeEvent;
import org.apache.flink.cdc.common.event.Event;
import org.apache.flink.cdc.common.event.TableId;
import org.apache.flink.cdc.common.schema.Schema;
import org.apache.flink.cdc.connectors.pipeline.common.format.SchemaAwareDeserializationSchema;
import org.apache.flink.cdc.runtime.typeutils.EventTypeInfo;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.flink.util.Collector;

/** Deserializes dynamic-csv records with schemas installed by static metadata discovery. */
public class DynamicCsvStaticDeserializationSchema
    implements SchemaAwareDeserializationSchema<Event> {

  private static final long serialVersionUID = 1L;

  private final Map<TableId, Schema> tableSchemas = new HashMap<>();
  private final Set<TableId> emittedCreateTables = new HashSet<>();
  private transient ObjectMapper objectMapper;

  @Override
  public void open(DeserializationSchema.InitializationContext context) {
    objectMapper = new ObjectMapper();
  }

  @Override
  public Event deserialize(byte[] message) throws IOException {
    throw new IOException(
        "Dynamic CSV deserialization can emit multiple events; use a collector overload.");
  }

  @Override
  public void deserialize(byte[] message, Collector<Event> out) throws IOException {
    deserialize(message, null, out);
  }

  @Override
  public void deserialize(byte[] message, TableId defaultTableId, Collector<Event> out)
      throws IOException {
    if (message == null || message.length == 0) {
      return;
    }
    if (objectMapper == null) {
      throw new IOException("Dynamic CSV deserializer has not been opened.");
    }

    DynamicCsvFormatUtils.Envelope envelope =
        DynamicCsvFormatUtils.parseEnvelope(message, objectMapper);
    TableId tableId = envelope.tableId();
    Schema initialSchema = tableSchemas.get(tableId);
    if (initialSchema == null) {
      throw new IllegalStateException(
          String.format("Unknown initial schema for table <%s>.", tableId));
    }
    if (!initialSchema.equals(envelope.schema())) {
      throw new IOException(
          "Dynamic CSV source uses static schema inference and does not support schema "
              + "changes for table <"
              + tableId
              + ">.");
    }

    DataChangeEvent dataChangeEvent = DynamicCsvFormatUtils.parseDataChangeEvent(envelope);
    if (emittedCreateTables.add(tableId)) {
      out.collect(new CreateTableEvent(tableId, initialSchema));
    }
    out.collect(dataChangeEvent);
  }

  @Override
  public void deserializeEmptyMessage(TableId tableId, Collector<Event> out) {
    // This value format has no key image from which to build a delete event.
  }

  @Override
  public Schema getTableSchema(TableId tableId) {
    return tableSchemas.get(tableId);
  }

  @Override
  public void setTableSchema(TableId tableId, Schema schema) {
    tableSchemas.putIfAbsent(
        Objects.requireNonNull(tableId, "tableId"), Objects.requireNonNull(schema, "schema"));
  }

  @Override
  public boolean isEndOfStream(Event nextElement) {
    return false;
  }

  @Override
  public TypeInformation<Event> getProducedType() {
    return new EventTypeInfo();
  }
}
