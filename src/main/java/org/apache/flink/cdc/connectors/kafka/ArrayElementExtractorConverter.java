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

import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.JsonNode;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.node.ObjectNode;

import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.Map;

/**
 * Kafka payload converter that extracts array elements from the data field.
 * This converter processes JSON messages by:
 * 1. Extracting the "data" field from the root JSON object
 * 2. Finding all array-type fields within the data object
 * 3. Adding a "table" field to each array element with the array's field name as value
 * 4. Returning a list of byte arrays, one for each array element
 */
public class ArrayElementExtractorConverter implements KafkaPayloadConverter {

    /**
     * Jackson ObjectMapper for JSON serialization and deserialization
     */
    private final ObjectMapper objectMapper;

    /**
     * Constructor that initializes the object mapper.
     */
    public ArrayElementExtractorConverter() {
        this.objectMapper = new ObjectMapper();
    }

    /**
     * Converts Kafka message payload by extracting array elements from the data field.
     * 
     * @param payload the original Kafka message payload (JSON format byte array)
     * @return a list of byte arrays, each representing an array element with added "table" field
     * @throws RuntimeException if an exception occurs during JSON parsing or conversion
     */
    @Override
    public List<byte[]> convert(byte[] payload) {
        try {
            List<byte[]> results = new ArrayList<>();
            
            // Parse JSON byte array to JsonNode
            JsonNode rootNode = objectMapper.readTree(payload);
            
            // If the root node is not an object type, return empty list
            if (!rootNode.isObject()) {
                return results;
            }
            
            // Get the "data" field
            JsonNode dataNode = rootNode.get("data");
            
            // If data field doesn't exist or is not an object, return empty list
            if (dataNode == null || !dataNode.isObject()) {
                return results;
            }
            
            // Iterate through all fields in the data object
            Iterator<Map.Entry<String, JsonNode>> fields = dataNode.fields();
            while (fields.hasNext()) {
                Map.Entry<String, JsonNode> field = fields.next();
                String fieldName = field.getKey();
                JsonNode fieldValue = field.getValue();
                
                // Check if the field value is an array
                if (fieldValue.isArray()) {
                    // Process each element in the array
                    for (JsonNode element : fieldValue) {
                        // Only process object-type elements
                        if (element.isObject()) {
                            // Create a copy of the element to avoid modifying the original
                            ObjectNode elementCopy = element.deepCopy();
                            
                            // Add the "table" field with the array's field name as value
                            elementCopy.put("table", fieldName);
                            
                            // Convert to byte array and add to results
                            results.add(objectMapper.writeValueAsBytes(elementCopy));
                        }
                    }
                }
            }
            
            return results;
        } catch (Exception e) {
            throw new RuntimeException("Error in extracting array elements from Kafka message payload.", e);
        }
    }
}
