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

import java.time.ZoneId;
import java.util.Collections;
import java.util.Set;
import org.apache.flink.api.common.serialization.SerializationSchema;
import org.apache.flink.cdc.common.configuration.ConfigOption;
import org.apache.flink.cdc.common.configuration.Configuration;
import org.apache.flink.cdc.common.event.Event;
import org.apache.flink.cdc.common.inference.SchemaInferenceStrategy;
import org.apache.flink.cdc.connectors.pipeline.common.format.DeserializationFormatFactory;
import org.apache.flink.cdc.connectors.pipeline.common.format.RecordSchemaParser;
import org.apache.flink.cdc.connectors.pipeline.common.format.SchemaAwareDeserializationSchema;
import org.apache.flink.cdc.connectors.pipeline.common.format.SerializationFormatFactory;

/** Factory for the five-part {@code dynamic-csv} Kafka Pipeline value format. */
public final class DynamicCsvFormatFactory
    implements SerializationFormatFactory, DeserializationFormatFactory {

  public static final String IDENTIFIER = "dynamic-csv";

  @Override
  public String identifier() {
    return IDENTIFIER;
  }

  @Override
  public Set<ConfigOption<?>> requiredOptions() {
    return Collections.emptySet();
  }

  @Override
  public Set<ConfigOption<?>> optionalOptions() {
    return Collections.emptySet();
  }

  @Override
  public SerializationSchema<Event> createSerializationSchema(
      Configuration formatOptions, ZoneId zoneId) {
    return new DynamicCsvSerializationSchema();
  }

  @Override
  public SchemaAwareDeserializationSchema<Event> createDeserializationSchema(
      SchemaInferenceStrategy schemaInferenceStrategy, Configuration formatOptions, ZoneId zoneId) {
    if (schemaInferenceStrategy != SchemaInferenceStrategy.STATIC) {
      throw new IllegalArgumentException(
          "dynamic-csv source only supports static schema inference.");
    }
    return new DynamicCsvStaticDeserializationSchema();
  }

  @Override
  public RecordSchemaParser createRecordSchemaParser(Configuration formatOptions, ZoneId zoneId) {
    return new DynamicCsvRecordSchemaParser();
  }

  @Override
  public boolean isParallelMetadataSource(Configuration formatOptions) {
    return false;
  }
}
