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

import java.util.ArrayList;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/** Tests for {@link FlexibleKafkaPayloadConverter}. */
public class FlexibleKafkaPayloadConverterTest {

    private final ObjectMapper objectMapper = new ObjectMapper();

    // ======================== Case-insensitive merge tests ========================

    @Test
    void testCaseInsensitiveMerge() throws Exception {
        FlexibleKafkaPayloadConverter converter =
                new FlexibleKafkaPayloadConverter(true, null, null, null, null);

        String input = "{\"Name\":\"Alice\",\"name\":\"Bob\",\"AGE\":25,\"age\":30}";
        List<byte[]> result = converter.convert(input.getBytes());

        assertThat(result).hasSize(1);
        JsonNode output = objectMapper.readTree(result.get(0));
        // Merged field name should be the first encountered name, value is first non-null
        assertThat(output.get("Name").asText()).isEqualTo("Alice");
        assertThat(output.get("AGE").asInt()).isEqualTo(25);
        // lowercase versions should not exist
        assertThat(output.get("name")).isNull();
        assertThat(output.get("age")).isNull();
    }

    @Test
    void testCaseInsensitiveMergeWithNullValue() throws Exception {
        FlexibleKafkaPayloadConverter converter =
                new FlexibleKafkaPayloadConverter(true, null, null, null, null);

        String input = "{\"Name\":null,\"name\":\"Bob\"}";
        List<byte[]> result = converter.convert(input.getBytes());

        assertThat(result).hasSize(1);
        JsonNode output = objectMapper.readTree(result.get(0));
        // First value is null, so should take "Bob", but merged name is "Name" (first encountered)
        assertThat(output.get("Name").asText()).isEqualTo("Bob");
    }

    @Test
    void testCaseInsensitiveMergeKeepsOriginalNameForNonDuplicates() throws Exception {
        FlexibleKafkaPayloadConverter converter =
                new FlexibleKafkaPayloadConverter(true, null, null, null, null);

        String input = "{\"UserName\":\"Alice\",\"AGE\":25,\"City\":\"NYC\"}";
        List<byte[]> result = converter.convert(input.getBytes());

        assertThat(result).hasSize(1);
        JsonNode output = objectMapper.readTree(result.get(0));
        // No duplicates, all field names should remain unchanged
        assertThat(output.get("UserName").asText()).isEqualTo("Alice");
        assertThat(output.get("AGE").asInt()).isEqualTo(25);
        assertThat(output.get("City").asText()).isEqualTo("NYC");
    }

    @Test
    void testCaseInsensitiveMergeDisabled() throws Exception {
        FlexibleKafkaPayloadConverter converter =
                new FlexibleKafkaPayloadConverter(false, null, null, null, null);

        String input = "{\"Name\":\"Alice\",\"name\":\"Bob\"}";
        List<byte[]> result = converter.convert(input.getBytes());

        assertThat(result).hasSize(1);
        JsonNode output = objectMapper.readTree(result.get(0));
        // Both fields should remain when merge is disabled
        assertThat(output.get("Name").asText()).isEqualTo("Alice");
        assertThat(output.get("name").asText()).isEqualTo("Bob");
    }

    // ======================== Prefix/suffix stripping tests ========================

    @Test
    void testPrefixStripping() throws Exception {
        FlexibleKafkaPayloadConverter converter =
                new FlexibleKafkaPayloadConverter(
                        false, List.of("pre_"), null, null, null);

        String input = "{\"pre_name\":\"Alice\",\"pre_age\":25,\"city\":\"NYC\"}";
        List<byte[]> result = converter.convert(input.getBytes());

        assertThat(result).hasSize(1);
        JsonNode output = objectMapper.readTree(result.get(0));
        assertThat(output.get("name").asText()).isEqualTo("Alice");
        assertThat(output.get("age").asInt()).isEqualTo(25);
        assertThat(output.get("city").asText()).isEqualTo("NYC");
    }

    @Test
    void testSuffixStripping() throws Exception {
        FlexibleKafkaPayloadConverter converter =
                new FlexibleKafkaPayloadConverter(
                        false, null, List.of("_old"), null, null);

        String input = "{\"name_old\":\"Alice\",\"age_old\":25,\"city\":\"NYC\"}";
        List<byte[]> result = converter.convert(input.getBytes());

        assertThat(result).hasSize(1);
        JsonNode output = objectMapper.readTree(result.get(0));
        assertThat(output.get("name").asText()).isEqualTo("Alice");
        assertThat(output.get("age").asInt()).isEqualTo(25);
        assertThat(output.get("city").asText()).isEqualTo("NYC");
    }

    @Test
    void testMultiplePrefixesAndSuffixes() throws Exception {
        FlexibleKafkaPayloadConverter converter =
                new FlexibleKafkaPayloadConverter(
                        false, List.of("src_", "old_"), List.of("_bak", "_tmp"), null, null);

        String input =
                "{\"src_name\":\"Alice\",\"old_age\":25,\"city_bak\":\"NYC\",\"code_tmp\":\"123\",\"id\":1}";
        List<byte[]> result = converter.convert(input.getBytes());

        assertThat(result).hasSize(1);
        JsonNode output = objectMapper.readTree(result.get(0));
        assertThat(output.get("name").asText()).isEqualTo("Alice");
        assertThat(output.get("age").asInt()).isEqualTo(25);
        assertThat(output.get("city").asText()).isEqualTo("NYC");
        assertThat(output.get("code").asText()).isEqualTo("123");
        assertThat(output.get("id").asInt()).isEqualTo(1);
    }

    @Test
    void testPrefixStrippingConflictKeepsFirstNonNull() throws Exception {
        FlexibleKafkaPayloadConverter converter =
                new FlexibleKafkaPayloadConverter(
                        false, List.of("pre_"), null, null, null);

        // After stripping, both become "name"
        String input = "{\"pre_name\":\"Alice\",\"name\":\"Bob\"}";
        List<byte[]> result = converter.convert(input.getBytes());

        assertThat(result).hasSize(1);
        JsonNode output = objectMapper.readTree(result.get(0));
        // First non-null value should win
        assertThat(output.get("name").asText()).isEqualTo("Alice");
    }

    // ======================== Static field name mapping tests ========================

    @Test
    void testFieldNameMapping() throws Exception {
        FlexibleKafkaPayloadConverter converter =
                new FlexibleKafkaPayloadConverter(
                        false,
                        null,
                        null,
                        Map.of("user_name", "name", "user_age", "age"),
                        null);

        String input = "{\"user_name\":\"Alice\",\"user_age\":25,\"city\":\"NYC\"}";
        List<byte[]> result = converter.convert(input.getBytes());

        assertThat(result).hasSize(1);
        JsonNode output = objectMapper.readTree(result.get(0));
        assertThat(output.get("name").asText()).isEqualTo("Alice");
        assertThat(output.get("age").asInt()).isEqualTo(25);
        assertThat(output.get("city").asText()).isEqualTo("NYC");
    }

    @Test
    void testFieldNameMappingConflictKeepsFirstNonNull() throws Exception {
        FlexibleKafkaPayloadConverter converter =
                new FlexibleKafkaPayloadConverter(
                        false,
                        null,
                        null,
                        Map.of("old_name", "name"),
                        null);

        // "old_name" maps to "name", but "name" already exists
        String input = "{\"old_name\":\"Alice\",\"name\":\"Bob\"}";
        List<byte[]> result = converter.convert(input.getBytes());

        assertThat(result).hasSize(1);
        JsonNode output = objectMapper.readTree(result.get(0));
        assertThat(output.get("name").asText()).isEqualTo("Alice");
    }

    // ======================== Regex merge tests ========================

    @Test
    void testRegexMerge() throws Exception {
        FlexibleKafkaPayloadConverter converter =
                new FlexibleKafkaPayloadConverter(
                        false,
                        null,
                        null,
                        null,
                        Map.of("name_v\\d+", "name", "addr_.*", "address"));

        String input =
                "{\"name_v1\":\"Alice\",\"name_v2\":\"Bob\",\"addr_home\":\"NYC\",\"addr_work\":\"LA\",\"id\":1}";
        List<byte[]> result = converter.convert(input.getBytes());

        assertThat(result).hasSize(1);
        JsonNode output = objectMapper.readTree(result.get(0));
        // First non-null match wins
        assertThat(output.get("name").asText()).isEqualTo("Alice");
        assertThat(output.get("address").asText()).isEqualTo("NYC");
        assertThat(output.get("id").asInt()).isEqualTo(1);
    }

    @Test
    void testRegexMergeWithNullFirstMatch() throws Exception {
        FlexibleKafkaPayloadConverter converter =
                new FlexibleKafkaPayloadConverter(
                        false,
                        null,
                        null,
                        null,
                        Map.of("val_\\d+", "value"));

        String input = "{\"val_1\":null,\"val_2\":\"hello\"}";
        List<byte[]> result = converter.convert(input.getBytes());

        assertThat(result).hasSize(1);
        JsonNode output = objectMapper.readTree(result.get(0));
        // First is null, should take "hello"
        assertThat(output.get("value").asText()).isEqualTo("hello");
    }

    // ======================== Combined transformation tests ========================

    @Test
    void testAllTransformationsCombined() throws Exception {
        FlexibleKafkaPayloadConverter converter =
                new FlexibleKafkaPayloadConverter(
                        true,
                        List.of("raw_"),
                        List.of("_ext"),
                        Map.of("user", "username"),
                        Map.of("score_\\d+", "total_score"));

        // raw_user -> user (prefix strip) -> username (mapping)
        // city_ext -> city (suffix strip)
        // score_1, score_2 -> total_score (regex merge, takes first non-null)
        // City -> city (case-insensitive merge with "city" from suffix strip)
        String input =
                "{\"raw_user\":\"Alice\",\"city_ext\":\"NYC\",\"City\":\"LA\",\"score_1\":90,\"score_2\":80,\"id\":1}";
        List<byte[]> result = converter.convert(input.getBytes());

        assertThat(result).hasSize(1);
        JsonNode output = objectMapper.readTree(result.get(0));
        assertThat(output.get("username").asText()).isEqualTo("Alice");
        // "city_ext" -> "city" (first), "City" stays as "City" after prefix/suffix/mapping steps
        // then case-insensitive merge: "city" and "city" (from "City") -> "city" takes "NYC"
        assertThat(output.get("city").asText()).isEqualTo("NYC");
        assertThat(output.get("total_score").asInt()).isEqualTo(90);
        assertThat(output.get("id").asInt()).isEqualTo(1);
    }

    @Test
    void testArrayInputProcessesEachElement() throws Exception {
        FlexibleKafkaPayloadConverter converter =
                new FlexibleKafkaPayloadConverter(
                        false, List.of("pre_"), null, null, null);

        String input =
                "[{\"pre_name\":\"Alice\",\"age\":25},{\"pre_name\":\"Bob\",\"age\":30}]";
        List<byte[]> result = converter.convert(input.getBytes());

        assertThat(result).hasSize(2);

        JsonNode first = objectMapper.readTree(result.get(0));
        assertThat(first.get("name").asText()).isEqualTo("Alice");
        assertThat(first.get("age").asInt()).isEqualTo(25);

        JsonNode second = objectMapper.readTree(result.get(1));
        assertThat(second.get("name").asText()).isEqualTo("Bob");
        assertThat(second.get("age").asInt()).isEqualTo(30);
    }

    @Test
    void testArrayInputWithCaseInsensitiveMerge() throws Exception {
        FlexibleKafkaPayloadConverter converter =
                new FlexibleKafkaPayloadConverter(true, null, null, null, null);

        String input =
                "[{\"Name\":\"Alice\",\"name\":\"Bob\"},{\"AGE\":25,\"age\":30}]";
        List<byte[]> result = converter.convert(input.getBytes());

        assertThat(result).hasSize(2);

        JsonNode first = objectMapper.readTree(result.get(0));
        assertThat(first.get("Name").asText()).isEqualTo("Alice");

        JsonNode second = objectMapper.readTree(result.get(1));
        assertThat(second.get("AGE").asInt()).isEqualTo(25);
    }

    @Test
    void testNonObjectAndNonArrayInputReturnsOriginal() throws Exception {
        FlexibleKafkaPayloadConverter converter =
                new FlexibleKafkaPayloadConverter(true, null, null, null, null);

        String input = "\"just a string\"";
        List<byte[]> result = converter.convert(input.getBytes());

        assertThat(result).hasSize(1);
        assertThat(new String(result.get(0))).isEqualTo(input);
    }

    @Test
    void testNoTransformations() throws Exception {
        FlexibleKafkaPayloadConverter converter =
                new FlexibleKafkaPayloadConverter(false, null, null, null, null);

        String input = "{\"name\":\"Alice\",\"age\":25}";
        List<byte[]> result = converter.convert(input.getBytes());

        assertThat(result).hasSize(1);
        JsonNode output = objectMapper.readTree(result.get(0));
        assertThat(output.get("name").asText()).isEqualTo("Alice");
        assertThat(output.get("age").asInt()).isEqualTo(25);
    }

    // ======================== Field order preservation tests ========================

    @Test
    void testPrefixStrippingPreservesFieldOrder() throws Exception {
        FlexibleKafkaPayloadConverter converter =
                new FlexibleKafkaPayloadConverter(
                        false, List.of("pre_"), null, null, null);

        String input = "{\"z\":1,\"pre_a\":2,\"m\":3,\"pre_b\":4,\"c\":5}";
        List<byte[]> result = converter.convert(input.getBytes());

        // Verify field order: z, a, m, b, c (same positions as original)
        List<String> fieldNames = getFieldNames(result.get(0));
        assertThat(fieldNames).containsExactly("z", "a", "m", "b", "c");
    }

    @Test
    void testSuffixStrippingPreservesFieldOrder() throws Exception {
        FlexibleKafkaPayloadConverter converter =
                new FlexibleKafkaPayloadConverter(
                        false, null, List.of("_old"), null, null);

        String input = "{\"x\":1,\"name_old\":2,\"y\":3,\"age_old\":4}";
        List<byte[]> result = converter.convert(input.getBytes());

        List<String> fieldNames = getFieldNames(result.get(0));
        assertThat(fieldNames).containsExactly("x", "name", "y", "age");
    }

    @Test
    void testFieldNameMappingPreservesFieldOrder() throws Exception {
        // Use LinkedHashMap to guarantee mapping iteration order (though it doesn't matter here)
        Map<String, String> mapping = new LinkedHashMap<>();
        mapping.put("old_name", "name");
        mapping.put("old_age", "age");

        FlexibleKafkaPayloadConverter converter =
                new FlexibleKafkaPayloadConverter(false, null, null, mapping, null);

        String input = "{\"z\":1,\"old_name\":\"Alice\",\"m\":3,\"old_age\":25,\"c\":5}";
        List<byte[]> result = converter.convert(input.getBytes());

        // Verify field order: z, name, m, age, c (renamed fields stay in original positions)
        List<String> fieldNames = getFieldNames(result.get(0));
        assertThat(fieldNames).containsExactly("z", "name", "m", "age", "c");
    }

    @Test
    void testCombinedPrefixAndMappingPreservesFieldOrder() throws Exception {
        Map<String, String> mapping = new LinkedHashMap<>();
        mapping.put("user", "username");

        FlexibleKafkaPayloadConverter converter =
                new FlexibleKafkaPayloadConverter(
                        false, List.of("raw_"), null, mapping, null);

        // raw_user -> user (prefix strip) -> username (mapping)
        String input = "{\"id\":1,\"raw_user\":\"Alice\",\"city\":\"NYC\"}";
        List<byte[]> result = converter.convert(input.getBytes());

        // Verify field order: id, username, city
        List<String> fieldNames = getFieldNames(result.get(0));
        assertThat(fieldNames).containsExactly("id", "username", "city");
    }

    /** Helper method to extract field names from a JSON byte array in iteration order. */
    private List<String> getFieldNames(byte[] json) throws Exception {
        JsonNode node = objectMapper.readTree(json);
        List<String> names = new ArrayList<>();
        Iterator<String> it = node.fieldNames();
        while (it.hasNext()) {
            names.add(it.next());
        }
        return names;
    }
}
