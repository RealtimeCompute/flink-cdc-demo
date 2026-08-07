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

import java.util.HashSet;
import java.util.Optional;
import java.util.Set;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.cdc.common.event.TableId;
import org.apache.flink.cdc.common.schema.Schema;
import org.apache.flink.cdc.connectors.pipeline.common.format.RecordSchemaParser;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.ObjectMapper;

/** Extracts each table's initial schema from its first valid dynamic-csv data record. */
public class DynamicCsvRecordSchemaParser implements RecordSchemaParser {

  private static final long serialVersionUID = 1L;

  private final Set<TableId> discoveredTables = new HashSet<>();
  private transient ObjectMapper objectMapper;

  @Override
  public void open() {
    objectMapper = new ObjectMapper();
  }

  @Override
  public Optional<Tuple2<TableId, Schema>> parseRecordSchema(
      byte[] message, TableId defaultTableId) {
    if (message == null || message.length == 0 || objectMapper == null) {
      return Optional.empty();
    }
    try {
      DynamicCsvFormatUtils.Envelope envelope =
          DynamicCsvFormatUtils.parseEnvelope(message, objectMapper);
      DynamicCsvFormatUtils.parseDataChangeEvent(envelope);
      if (!discoveredTables.add(envelope.tableId())) {
        return Optional.empty();
      }
      return Optional.of(Tuple2.of(envelope.tableId(), envelope.schema()));
    } catch (Exception ignored) {
      return Optional.empty();
    }
  }
}
