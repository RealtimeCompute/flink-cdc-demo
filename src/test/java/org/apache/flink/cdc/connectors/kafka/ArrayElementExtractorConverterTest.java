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
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * Unit test for ArrayElementExtractorConverter.
 */
public class ArrayElementExtractorConverterTest {

    private final ObjectMapper objectMapper = new ObjectMapper();
    private final ArrayElementExtractorConverter converter = new ArrayElementExtractorConverter();

    @Test
    public void testConvertWithMultipleArrays() throws Exception {
        // Prepare test input with multiple arrays in the data field
        String jsonInput = "{"
                + "\"data\": {"
                + "\"users\": ["
                + "{\"id\": 1, \"name\": \"Alice\"},"
                + "{\"id\": 2, \"name\": \"Bob\"}"
                + "],"
                + "\"orders\": ["
                + "{\"orderId\": 100, \"amount\": 250.5},"
                + "{\"orderId\": 101, \"amount\": 180.0}"
                + "]"
                + "}"
                + "}";

        byte[] payload = jsonInput.getBytes();

        // Execute conversion
        List<byte[]> results = converter.convert(payload);

        // Verify results
        assertEquals(4, results.size());

        // Verify first user element
        JsonNode user1 = objectMapper.readTree(results.get(0));
        assertEquals(1, user1.get("id").asInt());
        assertEquals("Alice", user1.get("name").asText());
        assertEquals("users", user1.get("table").asText());

        // Verify second user element
        JsonNode user2 = objectMapper.readTree(results.get(1));
        assertEquals(2, user2.get("id").asInt());
        assertEquals("Bob", user2.get("name").asText());
        assertEquals("users", user2.get("table").asText());

        // Verify first order element
        JsonNode order1 = objectMapper.readTree(results.get(2));
        assertEquals(100, order1.get("orderId").asInt());
        assertEquals(250.5, order1.get("amount").asDouble(), 0.001);
        assertEquals("orders", order1.get("table").asText());

        // Verify second order element
        JsonNode order2 = objectMapper.readTree(results.get(3));
        assertEquals(101, order2.get("orderId").asInt());
        assertEquals(180.0, order2.get("amount").asDouble(), 0.001);
        assertEquals("orders", order2.get("table").asText());
    }

    @Test
    public void testConvertWithEmptyArrays() throws Exception {
        String jsonInput = "{"
                + "\"data\": {"
                + "\"users\": [],"
                + "\"orders\": []"
                + "}"
                + "}";

        byte[] payload = jsonInput.getBytes();
        List<byte[]> results = converter.convert(payload);

        // Should return empty list when arrays are empty
        assertEquals(0, results.size());
    }

    @Test
    public void testConvertWithNoDataField() throws Exception {
        String jsonInput = "{\"message\": \"no data field\"}";

        byte[] payload = jsonInput.getBytes();
        List<byte[]> results = converter.convert(payload);

        // Should return empty list when data field is missing
        assertEquals(0, results.size());
    }

    @Test
    public void testConvertWithNonArrayFields() throws Exception {
        String jsonInput = "{"
                + "\"data\": {"
                + "\"stringField\": \"value\","
                + "\"numberField\": 123,"
                + "\"products\": ["
                + "{\"productId\": 1, \"productName\": \"Laptop\"}"
                + "]"
                + "}"
                + "}";

        byte[] payload = jsonInput.getBytes();
        List<byte[]> results = converter.convert(payload);

        // Should only process array fields, ignore non-array fields
        assertEquals(1, results.size());

        JsonNode product = objectMapper.readTree(results.get(0));
        assertEquals(1, product.get("productId").asInt());
        assertEquals("Laptop", product.get("productName").asText());
        assertEquals("products", product.get("table").asText());
    }

    @Test
    public void testConvertWithNonObjectArrayElements() throws Exception {
        String jsonInput = "{"
                + "\"data\": {"
                + "\"numbers\": [1, 2, 3],"
                + "\"products\": ["
                + "{\"productId\": 1, \"productName\": \"Laptop\"}"
                + "]"
                + "}"
                + "}";

        byte[] payload = jsonInput.getBytes();
        List<byte[]> results = converter.convert(payload);

        // Should only process object-type array elements
        assertEquals(1, results.size());

        JsonNode product = objectMapper.readTree(results.get(0));
        assertEquals(1, product.get("productId").asInt());
        assertEquals("products", product.get("table").asText());
    }

    @Test
    public void testConvertWithInvalidJson() {
        String invalidJson = "not a valid json";
        byte[] payload = invalidJson.getBytes();

        // Should throw RuntimeException for invalid JSON
        assertThrows(RuntimeException.class, () -> converter.convert(payload));
    }
}
