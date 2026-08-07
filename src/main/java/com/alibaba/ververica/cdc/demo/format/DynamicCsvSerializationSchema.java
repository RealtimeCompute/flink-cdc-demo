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
import java.util.Map;
import org.apache.flink.api.common.serialization.SerializationSchema;
import org.apache.flink.cdc.common.event.CreateTableEvent;
import org.apache.flink.cdc.common.event.DataChangeEvent;
import org.apache.flink.cdc.common.event.DropTableEvent;
import org.apache.flink.cdc.common.event.Event;
import org.apache.flink.cdc.common.event.SchemaChangeEvent;
import org.apache.flink.cdc.common.event.TableId;
import org.apache.flink.cdc.common.schema.Schema;
import org.apache.flink.cdc.common.utils.SchemaUtils;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.ObjectMapper;

/** Serializes data changes while using schema events only to maintain per-table schema state. */
public class DynamicCsvSerializationSchema implements SerializationSchema<Event> {

  private static final long serialVersionUID = 1L;

  private final Map<TableId, Schema> tableSchemas = new HashMap<>();
  private transient ObjectMapper objectMapper;

  @Override
  public void open(InitializationContext context) {
    objectMapper = new ObjectMapper();
  }

  @Override
  public byte[] serialize(Event event) {
    if (event instanceof SchemaChangeEvent) {
      applySchemaChange((SchemaChangeEvent) event);
      return null;
    }
    if (!(event instanceof DataChangeEvent)) {
      throw new IllegalArgumentException(
          "dynamic-csv only serializes schema-change and data-change events.");
    }
    if (objectMapper == null) {
      throw new IllegalStateException("Dynamic CSV serializer has not been opened.");
    }

    DataChangeEvent dataChangeEvent = (DataChangeEvent) event;
    Schema schema = tableSchemas.get(dataChangeEvent.tableId());
    if (schema == null) {
      throw new IllegalStateException(
          "Unknown schema for table <" + dataChangeEvent.tableId() + ">.");
    }
    try {
      return DynamicCsvFormatUtils.serialize(dataChangeEvent, schema, objectMapper);
    } catch (IOException e) {
      throw new IllegalArgumentException("Unable to serialize dynamic-csv event.", e);
    }
  }

  private void applySchemaChange(SchemaChangeEvent event) {
    TableId tableId = event.tableId();
    if (event instanceof DropTableEvent) {
      tableSchemas.remove(tableId);
      return;
    }

    Schema oldSchema = tableSchemas.get(tableId);
    if (!(event instanceof CreateTableEvent) && oldSchema == null) {
      throw new IllegalStateException("Unknown schema for table <" + tableId + ">.");
    }
    Schema newSchema = SchemaUtils.applySchemaChangeEvent(oldSchema, event);
    try {
      DynamicCsvFormatUtils.validateSchema(newSchema);
    } catch (IOException e) {
      throw new IllegalArgumentException(
          "Unable to apply schema change for dynamic-csv table <" + tableId + ">.", e);
    }
    tableSchemas.put(tableId, newSchema);
  }
}
