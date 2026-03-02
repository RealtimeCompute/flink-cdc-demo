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
import java.util.Collections;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.regex.Pattern;

/**
 * A flexible Kafka payload converter that supports multiple field transformation operations.
 *
 * <p>This converter performs the following transformations in order:
 * <ol>
 *   <li>Strip prefixes/suffixes from field names based on provided lists</li>
 *   <li>Apply static field name mapping</li>
 *   <li>Merge fields matching regex patterns into a single field</li>
 *   <li>Merge fields with the same case-insensitive name (optional)</li>
 * </ol>
 *
 * <p>Each transformation step creates a deep copy of the ObjectNode to ensure rule isolation.
 */
public class FlexibleKafkaPayloadConverter implements KafkaPayloadConverter {

    private final ObjectMapper objectMapper;

    /** Whether to merge fields with the same lowercase name. */
    private final boolean mergeCaseInsensitive;

    /** List of prefixes to strip from field names. */
    private final List<String> prefixes;

    /** List of suffixes to strip from field names. */
    private final List<String> suffixes;

    /** Static field name mapping: key = original name, value = target name. */
    private final Map<String, String> fieldNameMapping;

    /** Regex-based field merge mapping: key = regex pattern, value = merged field name. */
    private final Map<String, String> regexMergeMapping;

    /** Pre-compiled regex patterns for performance. */
    private transient Map<Pattern, String> compiledRegexPatterns;

    /**
     * Creates a new FlexibleKafkaPayloadConverter with settings.
     *
     * <p>Settings include:
     * <ul>
     *   <li>Merge fields with the same lowercase name</li>
     *   <li>Strip "prefix_" from field names</li>
     *   <li>Strip "_suffix" from field names</li>
     *   <li>Map "id" to "id_new" and "name" to "name_new"</li>
     *   <li>Merge fields matching "name_v\\d+" into "name"</li>
     *   <li>Merge fields matching "addr_.*" into "address"</li>
     * </ul>
     */
    public FlexibleKafkaPayloadConverter() {
        this(
                true,
                List.of("prefix_"),
                List.of("_suffix"),
                Map.of("id", "id_new", "name", "name_new"),
                Map.of("name_v\\d+", "name", "addr_.*", "address")
        );
    }

    /**
     * Creates a new FlexibleKafkaPayloadConverter.
     *
     * @param mergeCaseInsensitive whether to merge fields with the same lowercase name
     * @param prefixes list of prefixes to strip from field names, can be null
     * @param suffixes list of suffixes to strip from field names, can be null
     * @param fieldNameMapping static field name mapping, can be null
     * @param regexMergeMapping regex-based field merge mapping, can be null
     */
    public FlexibleKafkaPayloadConverter(
            boolean mergeCaseInsensitive,
            List<String> prefixes,
            List<String> suffixes,
            Map<String, String> fieldNameMapping,
            Map<String, String> regexMergeMapping) {
        this.objectMapper = new ObjectMapper();
        this.mergeCaseInsensitive = mergeCaseInsensitive;
        this.prefixes = prefixes != null ? new ArrayList<>(prefixes) : Collections.emptyList();
        this.suffixes = suffixes != null ? new ArrayList<>(suffixes) : Collections.emptyList();
        this.fieldNameMapping =
                fieldNameMapping != null
                        ? new LinkedHashMap<>(fieldNameMapping)
                        : Collections.emptyMap();
        this.regexMergeMapping =
                regexMergeMapping != null
                        ? new LinkedHashMap<>(regexMergeMapping)
                        : Collections.emptyMap();
    }

    /**
     * Lazily initializes and returns the compiled regex patterns. This method ensures patterns are
     * compiled only once, and handles re-initialization after deserialization.
     */
    private Map<Pattern, String> getCompiledRegexPatterns() {
        if (compiledRegexPatterns == null) {
            compiledRegexPatterns = new LinkedHashMap<>();
            for (Map.Entry<String, String> entry : regexMergeMapping.entrySet()) {
                compiledRegexPatterns.put(Pattern.compile(entry.getKey()), entry.getValue());
            }
        }
        return compiledRegexPatterns;
    }

    @Override
    public List<byte[]> convert(byte[] payload) {
        try {
            JsonNode rootNode = objectMapper.readTree(payload);

            if (rootNode.isArray()) {
                // Process each element in the array
                List<byte[]> results = new ArrayList<>();
                for (JsonNode element : rootNode) {
                    if (element.isObject()) {
                        results.add(
                                objectMapper.writeValueAsBytes(
                                        applyTransformations((ObjectNode) element)));
                    }
                }
                return results;
            }

            if (!rootNode.isObject()) {
                return List.of(payload);
            }

            return List.of(
                    objectMapper.writeValueAsBytes(
                            applyTransformations((ObjectNode) rootNode)));
        } catch (Exception e) {
            throw new RuntimeException("Error in converting Kafka message payload.", e);
        }
    }

    /**
     * Applies all configured transformations to an ObjectNode.
     *
     * @param objectNode the input ObjectNode
     * @return the transformed ObjectNode
     */
    private ObjectNode applyTransformations(ObjectNode objectNode) {
        // Step 1: Strip prefixes and suffixes
        objectNode = applyPrefixSuffixStripping(objectNode);

        // Step 2: Apply static field name mapping
        objectNode = applyFieldNameMapping(objectNode);

        // Step 3: Apply regex-based field merging
        objectNode = applyRegexMerge(objectNode);

        // Step 4: Merge case-insensitive fields
        if (mergeCaseInsensitive) {
            objectNode = applyCaseInsensitiveMerge(objectNode);
        }

        return objectNode;
    }

    /**
     * Strips configured prefixes and suffixes from field names while preserving the original field
     * order. Uses a LinkedHashMap intermediary to explicitly guarantee insertion-order preservation.
     *
     * @param source the source ObjectNode
     * @return a new ObjectNode with stripped field names in original order
     */
    private ObjectNode applyPrefixSuffixStripping(ObjectNode source) {
        if (prefixes.isEmpty() && suffixes.isEmpty()) {
            return source;
        }

        // Collect renamed fields into a LinkedHashMap to explicitly preserve original order
        LinkedHashMap<String, JsonNode> orderedFields = new LinkedHashMap<>();
        Iterator<Map.Entry<String, JsonNode>> fields = source.fields();

        while (fields.hasNext()) {
            Map.Entry<String, JsonNode> field = fields.next();
            String fieldName = field.getKey();

            // Try to strip prefixes
            for (String prefix : prefixes) {
                if (!prefix.isEmpty() && fieldName.startsWith(prefix)) {
                    fieldName = fieldName.substring(prefix.length());
                    break;
                }
            }

            // Try to strip suffixes
            for (String suffix : suffixes) {
                if (!suffix.isEmpty() && fieldName.endsWith(suffix)) {
                    fieldName = fieldName.substring(0, fieldName.length() - suffix.length());
                    break;
                }
            }

            // Keep the first non-null value for duplicate field names
            if (!orderedFields.containsKey(fieldName)
                    || orderedFields.get(fieldName) == null
                    || orderedFields.get(fieldName).isNull()) {
                orderedFields.put(fieldName, field.getValue().deepCopy());
            }
        }

        // Build result ObjectNode from the ordered map, preserving original field order
        ObjectNode result = objectMapper.createObjectNode();
        orderedFields.forEach(result::set);
        return result;
    }

    /**
     * Applies static field name mapping while preserving the original field order. Uses a
     * LinkedHashMap intermediary to explicitly guarantee insertion-order preservation.
     *
     * @param source the source ObjectNode
     * @return a new ObjectNode with mapped field names in original order
     */
    private ObjectNode applyFieldNameMapping(ObjectNode source) {
        if (fieldNameMapping.isEmpty()) {
            return source;
        }

        // Collect mapped fields into a LinkedHashMap to explicitly preserve original order
        LinkedHashMap<String, JsonNode> orderedFields = new LinkedHashMap<>();
        Iterator<Map.Entry<String, JsonNode>> fields = source.fields();

        while (fields.hasNext()) {
            Map.Entry<String, JsonNode> field = fields.next();
            String fieldName = field.getKey();

            // Apply mapping if exists
            String mappedName = fieldNameMapping.getOrDefault(fieldName, fieldName);

            // Keep the first non-null value for duplicate field names
            if (!orderedFields.containsKey(mappedName)
                    || orderedFields.get(mappedName) == null
                    || orderedFields.get(mappedName).isNull()) {
                orderedFields.put(mappedName, field.getValue().deepCopy());
            }
        }

        // Build result ObjectNode from the ordered map, preserving original field order
        ObjectNode result = objectMapper.createObjectNode();
        orderedFields.forEach(result::set);
        return result;
    }

    /**
     * Applies regex-based field merging. Fields matching the same regex pattern are merged into a
     * single field, with the value being the first non-null matched value.
     *
     * @param source the source ObjectNode
     * @return a new ObjectNode with merged fields
     */
    private ObjectNode applyRegexMerge(ObjectNode source) {
        if (regexMergeMapping.isEmpty()) {
            return source;
        }

        ObjectNode result = objectMapper.createObjectNode();

        // Collect all fields first
        Map<String, JsonNode> sourceFields = new LinkedHashMap<>();
        Iterator<Map.Entry<String, JsonNode>> fields = source.fields();
        while (fields.hasNext()) {
            Map.Entry<String, JsonNode> field = fields.next();
            sourceFields.put(field.getKey(), field.getValue());
        }

        Map<Pattern, String> patterns = getCompiledRegexPatterns();

        for (Map.Entry<String, JsonNode> entry : sourceFields.entrySet()) {
            String fieldName = entry.getKey();
            JsonNode fieldValue = entry.getValue();

            boolean matched = false;
            for (Map.Entry<Pattern, String> patternEntry : patterns.entrySet()) {
                if (patternEntry.getKey().matcher(fieldName).matches()) {
                    String mergedName = patternEntry.getValue();
                    // Keep the first non-null value
                    if (!result.has(mergedName) || result.get(mergedName).isNull()) {
                        result.set(mergedName, fieldValue.deepCopy());
                    }
                    matched = true;
                    break;
                }
            }

            // If no regex matched, keep the field as-is
            if (!matched) {
                if (!result.has(fieldName) || result.get(fieldName).isNull()) {
                    result.set(fieldName, fieldValue.deepCopy());
                }
            }
        }

        return result;
    }

    /**
     * Merges fields with the same case-insensitive name. Only fields that actually have
     * case-insensitive duplicates are merged; the merged field name is the name of the first
     * encountered field in that group, and the value is the first non-null value. Fields without
     * duplicates keep their original name unchanged.
     *
     * @param source the source ObjectNode
     * @return a new ObjectNode with merged fields
     */
    private ObjectNode applyCaseInsensitiveMerge(ObjectNode source) {
        // First pass: count occurrences per lowercase name and record the first encountered name
        LinkedHashMap<String, String> lowerToFirstName = new LinkedHashMap<>();
        Map<String, Integer> lowerNameCount = new LinkedHashMap<>();

        Iterator<Map.Entry<String, JsonNode>> fields = source.fields();
        while (fields.hasNext()) {
            Map.Entry<String, JsonNode> field = fields.next();
            String lowerName = field.getKey().toLowerCase();
            lowerNameCount.merge(lowerName, 1, Integer::sum);
            lowerToFirstName.putIfAbsent(lowerName, field.getKey());
        }

        // Second pass: build result preserving order
        LinkedHashMap<String, JsonNode> orderedFields = new LinkedHashMap<>();
        fields = source.fields();
        while (fields.hasNext()) {
            Map.Entry<String, JsonNode> field = fields.next();
            String fieldName = field.getKey();
            String lowerName = fieldName.toLowerCase();

            if (lowerNameCount.get(lowerName) > 1) {
                // Has case-insensitive duplicates: merge using the first encountered name
                String mergedName = lowerToFirstName.get(lowerName);
                if (!orderedFields.containsKey(mergedName)
                        || orderedFields.get(mergedName) == null
                        || orderedFields.get(mergedName).isNull()) {
                    orderedFields.put(mergedName, field.getValue().deepCopy());
                }
            } else {
                // No duplicates: keep original name
                orderedFields.put(fieldName, field.getValue().deepCopy());
            }
        }

        ObjectNode result = objectMapper.createObjectNode();
        orderedFields.forEach(result::set);
        return result;
    }
}
