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

package org.apache.flink.cdc.connectors.kafka;

import java.io.Serializable;
import java.util.List;

/**
 * Interface for converting Kafka message payloads.
 *
 * <p>This interface defines a contract for payload conversion operations in Kafka CDC pipeline
 * connectors. Implementations of this interface should be serializable to support distributed
 * processing.
 */
public interface KafkaPayloadConverter extends Serializable {

    /**
     * Converts the input payload to multi tableRecords.
     *
     * @param payload the input payload as byte array
     * @return the converted payload as byte array
     */
    List<byte[]> convert(byte[] payload);
}
