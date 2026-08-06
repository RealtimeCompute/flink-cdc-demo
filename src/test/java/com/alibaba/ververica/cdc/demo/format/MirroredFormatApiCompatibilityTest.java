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

import org.apache.flink.cdc.common.configuration.Configuration;
import org.apache.flink.cdc.common.event.TableId;
import org.apache.flink.cdc.common.factories.Factory;
import org.apache.flink.cdc.common.schema.Schema;
import org.apache.flink.api.common.serialization.SerializationSchema;
import org.apache.flink.util.Collector;

import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.time.ZoneId;
import java.util.Arrays;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Verifies the public VVR compatibility contracts that custom Kafka formats load reflectively.
 *
 * <p>The pipeline discovers these APIs by their fully qualified names after the user connector has
 * been packaged. Keeping this test reflection-based ensures the published binary surface, rather
 * than incidental source-level references, remains compatible.
 */
class MirroredFormatApiCompatibilityTest {

    /**
     * Ensures every mirrored API type, factory relationship, declared method signature, and schema
     * inference value matches the VVR contract used during format discovery and runtime callbacks.
     *
     * @throws Exception when an expected public type or declared method is absent from the runtime
     *     class path
     */
    @Test
    void exposesTheMirroredVvrFormatApi() throws Exception {
        Class<?> serializationFactory =
                load("org.apache.flink.cdc.connectors.pipeline.common.format.SerializationFormatFactory");
        Class<?> deserializationFactory =
                load("org.apache.flink.cdc.connectors.pipeline.common.format.DeserializationFormatFactory");
        Class<?> schemaAware =
                load("org.apache.flink.cdc.connectors.pipeline.common.format.SchemaAware");
        Class<?> schemaAwareDeserializationSchema =
                load(
                        "org.apache.flink.cdc.connectors.pipeline.common.format.SchemaAwareDeserializationSchema");
        Class<?> recordSchemaParser =
                load("org.apache.flink.cdc.connectors.pipeline.common.format.RecordSchemaParser");
        Class<?> schemaInferenceStrategy =
                load("org.apache.flink.cdc.common.inference.SchemaInferenceStrategy");

        assertThat(Factory.class.isAssignableFrom(serializationFactory)).isTrue();
        assertThat(Factory.class.isAssignableFrom(deserializationFactory)).isTrue();

        assertThat(serializationFactory.getDeclaredMethod(
                        "createSerializationSchema", Configuration.class, ZoneId.class).getReturnType())
                .isEqualTo(SerializationSchema.class);
        assertThat(deserializationFactory.getDeclaredMethod(
                        "createDeserializationSchema",
                        schemaInferenceStrategy,
                        Configuration.class,
                        ZoneId.class))
                .returns(schemaAwareDeserializationSchema, java.lang.reflect.Method::getReturnType);
        assertThat(deserializationFactory.getDeclaredMethod(
                        "createRecordSchemaParser", Configuration.class, ZoneId.class))
                .returns(recordSchemaParser, java.lang.reflect.Method::getReturnType);
        assertThat(deserializationFactory.getDeclaredMethod(
                        "isParallelMetadataSource", Configuration.class))
                .returns(boolean.class, java.lang.reflect.Method::getReturnType);
        assertThat(schemaAware.getDeclaredMethod("getTableSchema", TableId.class).getReturnType())
                .isEqualTo(Schema.class);
        assertThat(schemaAware.getDeclaredMethod("setTableSchema", TableId.class, Schema.class))
                .returns(void.class, java.lang.reflect.Method::getReturnType);
        java.lang.reflect.Method deserialize =
                schemaAwareDeserializationSchema.getDeclaredMethod(
                        "deserialize", byte[].class, TableId.class, Collector.class);
        java.lang.reflect.Method deserializeEmptyMessage =
                schemaAwareDeserializationSchema.getDeclaredMethod(
                        "deserializeEmptyMessage", TableId.class, Collector.class);
        assertThat(deserialize.getReturnType()).isEqualTo(void.class);
        assertThat(deserialize.isDefault()).isTrue();
        assertThat(deserialize.getExceptionTypes()).containsExactly(IOException.class);
        assertThat(deserializeEmptyMessage.getReturnType()).isEqualTo(void.class);
        assertThat(deserializeEmptyMessage.isDefault()).isTrue();
        assertThat(deserializeEmptyMessage.getExceptionTypes()).containsExactly(IOException.class);
        assertThat(recordSchemaParser.getDeclaredMethod("open").getReturnType()).isEqualTo(void.class);
        assertThat(recordSchemaParser.getDeclaredMethod("open").getExceptionTypes())
                .containsExactly(Exception.class);
        assertThat(recordSchemaParser.getDeclaredMethod(
                        "parseRecordSchema", byte[].class, TableId.class))
                .returns(java.util.Optional.class, java.lang.reflect.Method::getReturnType);

        assertThat(Arrays.stream(schemaInferenceStrategy.getEnumConstants())
                        .map(Object::toString))
                .containsExactly("continuous", "static");

    }

    /**
     * Loads a compatibility contract by the exact name VVR resolves at runtime.
     *
     * @param className fully qualified name used by the VVR format integration
     * @return loaded contract type; never {@code null}
     * @throws ClassNotFoundException when the custom format SDK omits the required public type
     */
    private static Class<?> load(String className) throws ClassNotFoundException {
        return Class.forName(className);
    }

}
