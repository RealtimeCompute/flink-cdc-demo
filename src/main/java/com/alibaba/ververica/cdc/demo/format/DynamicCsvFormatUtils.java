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

import static org.apache.flink.cdc.common.types.DataTypeChecks.getPrecision;
import static org.apache.flink.cdc.common.types.DataTypeChecks.getScale;

import java.io.IOException;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZonedDateTime;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.apache.flink.cdc.common.data.DecimalData;
import org.apache.flink.cdc.common.data.LocalZonedTimestampData;
import org.apache.flink.cdc.common.data.RecordData;
import org.apache.flink.cdc.common.data.TimestampData;
import org.apache.flink.cdc.common.data.ZonedTimestampData;
import org.apache.flink.cdc.common.data.binary.BinaryStringData;
import org.apache.flink.cdc.common.event.DataChangeEvent;
import org.apache.flink.cdc.common.event.OperationType;
import org.apache.flink.cdc.common.event.TableId;
import org.apache.flink.cdc.common.schema.Column;
import org.apache.flink.cdc.common.schema.MetadataColumn;
import org.apache.flink.cdc.common.schema.Schema;
import org.apache.flink.cdc.common.types.BinaryType;
import org.apache.flink.cdc.common.types.CharType;
import org.apache.flink.cdc.common.types.DataType;
import org.apache.flink.cdc.common.types.DataTypeRoot;
import org.apache.flink.cdc.common.types.DataTypes;
import org.apache.flink.cdc.runtime.typeutils.BinaryRecordDataGenerator;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.JsonNode;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.node.ArrayNode;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.node.ObjectNode;

/** Shared wire-format and dynamic row conversion utilities for {@code dynamic-csv}. */
public final class DynamicCsvFormatUtils {

  private static final String MESSAGE_DELIMITER = "|";
  private static final String FIELD_DELIMITER = ",";
  private static final String NULL_LITERAL = "\\N";

  private DynamicCsvFormatUtils() {}

  public static byte[] serialize(DataChangeEvent event, Schema schema, ObjectMapper objectMapper)
      throws IOException {
    validateSchema(schema);
    String before = "";
    String after = "";
    switch (event.op()) {
      case INSERT:
      case REPLACE:
        after = serializeRecord(event.after(), schema);
        break;
      case UPDATE:
        before = serializeRecord(event.before(), schema);
        after = serializeRecord(event.after(), schema);
        break;
      case DELETE:
        before = serializeRecord(event.before(), schema);
        break;
      default:
        throw new IOException("Unsupported dynamic-csv operation: " + event.op());
    }

    String tableId = event.tableId().identifier();
    validateMessageValue(tableId, "tableId");
    final TableId parsedTableId;
    try {
      parsedTableId = TableId.parse(tableId);
    } catch (RuntimeException e) {
      throw new IOException(
          "Dynamic CSV tableId cannot be represented without losing identifier parts: "
              + event.tableId(),
          e);
    }
    if (!parsedTableId.equals(event.tableId())) {
      throw new IOException(
          "Dynamic CSV tableId cannot be represented without losing identifier parts: "
              + event.tableId());
    }
    String message =
        tableId
            + MESSAGE_DELIMITER
            + encodeSchema(schema, objectMapper)
            + MESSAGE_DELIMITER
            + event.op().name()
            + MESSAGE_DELIMITER
            + before
            + MESSAGE_DELIMITER
            + after;
    return message.getBytes(StandardCharsets.UTF_8);
  }

  public static Envelope parseEnvelope(byte[] message, ObjectMapper objectMapper)
      throws IOException {
    if (message == null || message.length == 0) {
      throw new IOException("Dynamic CSV message must not be empty.");
    }
    String raw = new String(message, StandardCharsets.UTF_8);
    String[] parts = raw.split("\\|", -1);
    if (parts.length != 5) {
      throw new IOException(
          "Dynamic CSV message must contain tableId|schema|operation|before|after.");
    }
    if (parts[0].isEmpty()) {
      throw new IOException("Dynamic CSV message requires a tableId.");
    }

    final TableId tableId;
    final OperationType operation;
    try {
      tableId = TableId.parse(parts[0]);
      operation = OperationType.valueOf(parts[2]);
    } catch (RuntimeException e) {
      throw new IOException("Invalid dynamic-csv tableId or operation.", e);
    }
    Schema schema = decodeSchema(parts[1], objectMapper);
    validateOperationImages(operation, parts[3], parts[4]);
    return new Envelope(tableId, schema, operation, parts[3], parts[4]);
  }

  public static DataChangeEvent parseDataChangeEvent(Envelope envelope) throws IOException {
    switch (envelope.operation) {
      case INSERT:
        return DataChangeEvent.insertEvent(
            envelope.tableId, parseRecord(envelope.after, envelope.schema));
      case REPLACE:
        return DataChangeEvent.replaceEvent(
            envelope.tableId, parseRecord(envelope.after, envelope.schema));
      case UPDATE:
        return DataChangeEvent.updateEvent(
            envelope.tableId,
            parseRecord(envelope.before, envelope.schema),
            parseRecord(envelope.after, envelope.schema));
      case DELETE:
        return DataChangeEvent.deleteEvent(
            envelope.tableId, parseRecord(envelope.before, envelope.schema));
      default:
        throw new IOException("Unsupported dynamic-csv operation: " + envelope.operation);
    }
  }

  public static void validateSchema(Schema schema) throws IOException {
    if (schema == null) {
      throw new IOException("Dynamic CSV schema must not be null.");
    }
    for (Column column : schema.getColumns()) {
      DataTypeRoot root = column.getType().getTypeRoot();
      if (root == DataTypeRoot.ARRAY || root == DataTypeRoot.MAP || root == DataTypeRoot.ROW) {
        throw new IOException(
            "Dynamic CSV only supports scalar column types, but column '"
                + column.getName()
                + "' uses "
                + column.getType().asSerializableString()
                + ".");
      }
    }
  }

  private static String serializeRecord(RecordData record, Schema schema) throws IOException {
    if (record == null || record.getArity() != schema.getColumnCount()) {
      throw new IOException(
          "Dynamic CSV record arity does not match schema column count "
              + schema.getColumnCount()
              + ".");
    }
    List<String> fields = new ArrayList<>(schema.getColumnCount());
    for (int i = 0; i < schema.getColumnCount(); i++) {
      DataType type = schema.getColumns().get(i).getType();
      Object value = RecordData.createFieldGetter(type, i).getFieldOrNull(record);
      if (value == null) {
        if (!type.isNullable()) {
          throw new IOException(
              "Dynamic CSV non-null column '"
                  + schema.getColumns().get(i).getName()
                  + "' contains null.");
        }
        fields.add(NULL_LITERAL);
        continue;
      }
      String field = formatValue(value, type);
      validateFieldValue(field);
      fields.add(field);
    }
    return String.join(FIELD_DELIMITER, fields);
  }

  private static RecordData parseRecord(String encoded, Schema schema) throws IOException {
    int columnCount = schema.getColumnCount();
    String[] fields;
    if (columnCount == 0) {
      if (!encoded.isEmpty()) {
        throw new IOException("Dynamic CSV empty schema requires an empty row image.");
      }
      fields = new String[0];
    } else {
      fields = encoded.split(FIELD_DELIMITER, -1);
    }
    if (fields.length != columnCount) {
      throw new IOException(
          "Dynamic CSV row contains "
              + fields.length
              + " fields, but schema contains "
              + columnCount
              + " columns.");
    }

    Object[] values = new Object[columnCount];
    for (int i = 0; i < columnCount; i++) {
      DataType type = schema.getColumns().get(i).getType();
      if (NULL_LITERAL.equals(fields[i])) {
        if (!type.isNullable()) {
          throw new IOException(
              "Dynamic CSV non-null column '"
                  + schema.getColumns().get(i).getName()
                  + "' contains null.");
        }
        values[i] = null;
      } else {
        values[i] = parseValue(fields[i], type);
      }
    }
    DataType[] fieldTypes = schema.getColumnDataTypes().toArray(new DataType[0]);
    return new BinaryRecordDataGenerator(fieldTypes).generate(values);
  }

  private static String formatValue(Object value, DataType type) throws IOException {
    switch (type.getTypeRoot()) {
      case CHAR:
      case VARCHAR:
      case BOOLEAN:
      case DECIMAL:
      case TINYINT:
      case SMALLINT:
      case INTEGER:
      case BIGINT:
      case FLOAT:
      case DOUBLE:
      case DATE:
      case TIME_WITHOUT_TIME_ZONE:
      case TIMESTAMP_WITHOUT_TIME_ZONE:
        return value.toString();
      case BINARY:
      case VARBINARY:
        return Base64.getUrlEncoder().withoutPadding().encodeToString((byte[]) value);
      case TIMESTAMP_WITH_LOCAL_TIME_ZONE:
        return ((LocalZonedTimestampData) value).toInstant().toString();
      case TIMESTAMP_WITH_TIME_ZONE:
        return ((ZonedTimestampData) value).getZonedDateTime().toString();
      default:
        throw new IOException(
            "Unsupported dynamic-csv column type: " + type.asSerializableString());
    }
  }

  private static Object parseValue(String value, DataType type) throws IOException {
    try {
      switch (type.getTypeRoot()) {
        case CHAR:
        case VARCHAR:
          return BinaryStringData.fromString(value);
        case BOOLEAN:
          if (!"true".equalsIgnoreCase(value) && !"false".equalsIgnoreCase(value)) {
            throw new IllegalArgumentException("Boolean must be true or false.");
          }
          return Boolean.parseBoolean(value);
        case BINARY:
        case VARBINARY:
          return Base64.getUrlDecoder().decode(value);
        case DECIMAL:
          DecimalData decimal =
              DecimalData.fromBigDecimal(new BigDecimal(value), getPrecision(type), getScale(type));
          if (decimal == null) {
            throw new IllegalArgumentException("Decimal precision overflow.");
          }
          return decimal;
        case TINYINT:
          return Byte.parseByte(value);
        case SMALLINT:
          return Short.parseShort(value);
        case INTEGER:
          return Integer.parseInt(value);
        case BIGINT:
          return Long.parseLong(value);
        case FLOAT:
          return Float.parseFloat(value);
        case DOUBLE:
          return Double.parseDouble(value);
        case DATE:
        case TIME_WITHOUT_TIME_ZONE:
          return Integer.parseInt(value);
        case TIMESTAMP_WITHOUT_TIME_ZONE:
          return TimestampData.fromLocalDateTime(LocalDateTime.parse(value));
        case TIMESTAMP_WITH_LOCAL_TIME_ZONE:
          return LocalZonedTimestampData.fromInstant(Instant.parse(value));
        case TIMESTAMP_WITH_TIME_ZONE:
          return ZonedTimestampData.fromZonedDateTime(ZonedDateTime.parse(value));
        default:
          throw new IllegalArgumentException("Unsupported type " + type.asSerializableString());
      }
    } catch (RuntimeException e) {
      throw new IOException(
          "Unable to parse dynamic-csv value '"
              + value
              + "' as "
              + type.asSerializableString()
              + ".",
          e);
    }
  }

  private static String encodeSchema(Schema schema, ObjectMapper objectMapper) throws IOException {
    ObjectNode root = objectMapper.createObjectNode();
    ArrayNode columns = root.putArray("columns");
    for (Column column : schema.getColumns()) {
      ObjectNode encodedColumn = columns.addObject();
      encodedColumn.put("name", column.getName());
      encodeDataType(encodedColumn.putObject("type"), column.getType());
      encodedColumn.put("physical", column.isPhysical());
      putNullableText(encodedColumn, "comment", column.getComment());
      putNullableText(encodedColumn, "defaultValue", column.getDefaultValueExpression());
      if (column instanceof MetadataColumn) {
        putNullableText(encodedColumn, "metadataKey", ((MetadataColumn) column).getMetadataKey());
      }
    }
    writeStringArray(root.putArray("primaryKeys"), schema.primaryKeys());
    writeStringArray(root.putArray("partitionKeys"), schema.partitionKeys());
    ObjectNode options = root.putObject("options");
    schema.options().forEach(options::put);
    putNullableText(root, "comment", schema.comment());
    return Base64.getUrlEncoder()
        .withoutPadding()
        .encodeToString(objectMapper.writeValueAsBytes(root));
  }

  private static Schema decodeSchema(String encoded, ObjectMapper objectMapper) throws IOException {
    if (encoded.isEmpty()) {
      throw new IOException("Dynamic CSV message requires a schema.");
    }
    final JsonNode root;
    try {
      root = objectMapper.readTree(Base64.getUrlDecoder().decode(encoded));
    } catch (RuntimeException e) {
      throw new IOException("Dynamic CSV schema is not valid URL-safe Base64.", e);
    }
    if (root == null || !root.isObject()) {
      throw new IOException("Dynamic CSV schema payload must be a JSON object.");
    }

    JsonNode columns = root.get("columns");
    if (columns == null || !columns.isArray()) {
      throw new IOException("Dynamic CSV schema requires a columns array.");
    }
    List<Column> decodedColumns = new ArrayList<>();
    for (JsonNode column : columns) {
      if (!column.isObject()) {
        throw new IOException("Dynamic CSV schema column must be an object.");
      }
      String name = requiredText(column, "name");
      DataType type = decodeDataType(column.get("type"));
      JsonNode physical = column.get("physical");
      if (physical == null || !physical.isBoolean()) {
        throw new IOException("Dynamic CSV schema column requires physical boolean.");
      }
      String comment = nullableText(column, "comment");
      if (physical.booleanValue()) {
        decodedColumns.add(
            Column.physicalColumn(name, type, comment, nullableText(column, "defaultValue")));
      } else {
        decodedColumns.add(
            Column.metadataColumn(name, type, nullableText(column, "metadataKey"), comment));
      }
    }

    Schema.Builder builder =
        Schema.newBuilder()
            .setColumns(decodedColumns)
            .primaryKey(readStringArray(root, "primaryKeys"))
            .partitionKey(readStringArray(root, "partitionKeys"))
            .options(readOptions(root));
    String comment = nullableText(root, "comment");
    if (comment != null) {
      builder.comment(comment);
    }
    Schema schema = builder.build();
    validateSchema(schema);
    return schema;
  }

  private static void encodeDataType(ObjectNode target, DataType type) throws IOException {
    target.put("root", type.getTypeRoot().name());
    target.put("nullable", type.isNullable());
    switch (type.getTypeRoot()) {
      case CHAR:
      case VARCHAR:
      case BINARY:
      case VARBINARY:
        target.put("length", DataTypes.getLength(type).orElseThrow(IllegalStateException::new));
        break;
      case DECIMAL:
        target.put(
            "precision", DataTypes.getPrecision(type).orElseThrow(IllegalStateException::new));
        target.put("scale", DataTypes.getScale(type).orElseThrow(IllegalStateException::new));
        break;
      case TIME_WITHOUT_TIME_ZONE:
      case TIMESTAMP_WITHOUT_TIME_ZONE:
      case TIMESTAMP_WITH_LOCAL_TIME_ZONE:
      case TIMESTAMP_WITH_TIME_ZONE:
        target.put(
            "precision", DataTypes.getPrecision(type).orElseThrow(IllegalStateException::new));
        break;
      case BOOLEAN:
      case TINYINT:
      case SMALLINT:
      case INTEGER:
      case BIGINT:
      case FLOAT:
      case DOUBLE:
      case DATE:
        break;
      default:
        throw new IOException(
            "Unsupported dynamic-csv column type: " + type.asSerializableString());
    }
  }

  private static DataType decodeDataType(JsonNode encoded) throws IOException {
    if (encoded == null || !encoded.isObject()) {
      throw new IOException("Dynamic CSV schema column requires a type object.");
    }
    JsonNode nullableNode = encoded.get("nullable");
    if (nullableNode == null || !nullableNode.isBoolean()) {
      throw new IOException("Dynamic CSV data type requires nullable boolean.");
    }
    final DataTypeRoot root;
    try {
      root = DataTypeRoot.valueOf(requiredText(encoded, "root"));
    } catch (RuntimeException e) {
      throw new IOException("Dynamic CSV schema contains an unsupported data type root.", e);
    }

    final DataType type;
    try {
      switch (root) {
        case CHAR:
          int charLength = requiredInt(encoded, "length");
          type = charLength == 0 ? CharType.ofEmptyLiteral() : DataTypes.CHAR(charLength);
          break;
        case VARCHAR:
          int varcharLength = requiredInt(encoded, "length");
          type =
              varcharLength == Integer.MAX_VALUE
                  ? DataTypes.STRING()
                  : DataTypes.VARCHAR(varcharLength);
          break;
        case BOOLEAN:
          type = DataTypes.BOOLEAN();
          break;
        case BINARY:
          int binaryLength = requiredInt(encoded, "length");
          type = binaryLength == 0 ? BinaryType.ofEmptyLiteral() : DataTypes.BINARY(binaryLength);
          break;
        case VARBINARY:
          int varBinaryLength = requiredInt(encoded, "length");
          type =
              varBinaryLength == Integer.MAX_VALUE
                  ? DataTypes.BYTES()
                  : DataTypes.VARBINARY(varBinaryLength);
          break;
        case DECIMAL:
          type =
              DataTypes.DECIMAL(requiredInt(encoded, "precision"), requiredInt(encoded, "scale"));
          break;
        case TINYINT:
          type = DataTypes.TINYINT();
          break;
        case SMALLINT:
          type = DataTypes.SMALLINT();
          break;
        case INTEGER:
          type = DataTypes.INT();
          break;
        case BIGINT:
          type = DataTypes.BIGINT();
          break;
        case FLOAT:
          type = DataTypes.FLOAT();
          break;
        case DOUBLE:
          type = DataTypes.DOUBLE();
          break;
        case DATE:
          type = DataTypes.DATE();
          break;
        case TIME_WITHOUT_TIME_ZONE:
          type = DataTypes.TIME(requiredInt(encoded, "precision"));
          break;
        case TIMESTAMP_WITHOUT_TIME_ZONE:
          type = DataTypes.TIMESTAMP(requiredInt(encoded, "precision"));
          break;
        case TIMESTAMP_WITH_LOCAL_TIME_ZONE:
          type = DataTypes.TIMESTAMP_LTZ(requiredInt(encoded, "precision"));
          break;
        case TIMESTAMP_WITH_TIME_ZONE:
          type = DataTypes.TIMESTAMP_TZ(requiredInt(encoded, "precision"));
          break;
        default:
          throw new IOException("Dynamic CSV only supports scalar column types.");
      }
    } catch (IllegalArgumentException e) {
      throw new IOException("Dynamic CSV schema contains invalid data type parameters.", e);
    }
    return nullableNode.booleanValue() ? type.nullable() : type.notNull();
  }

  private static void validateOperationImages(OperationType operation, String before, String after)
      throws IOException {
    switch (operation) {
      case INSERT:
      case REPLACE:
        if (!before.isEmpty()) {
          throw new IOException(operation + " must not contain a before row.");
        }
        break;
      case DELETE:
        if (!after.isEmpty()) {
          throw new IOException("DELETE must not contain an after row.");
        }
        break;
      case UPDATE:
        break;
      default:
        throw new IOException("Unsupported dynamic-csv operation: " + operation);
    }
  }

  private static void validateFieldValue(String value) throws IOException {
    if (value.contains(FIELD_DELIMITER)
        || value.contains(MESSAGE_DELIMITER)
        || value.contains("\n")
        || value.contains("\r")
        || NULL_LITERAL.equals(value)) {
      throw new IOException(
          "Dynamic CSV scalar values must not contain ',', '|', line breaks, or equal \\N.");
    }
  }

  private static void validateMessageValue(String value, String field) throws IOException {
    if (value.isEmpty() || value.contains(MESSAGE_DELIMITER)) {
      throw new IOException("Dynamic CSV " + field + " must be non-empty and not contain '|'.");
    }
  }

  private static void putNullableText(ObjectNode target, String field, String value) {
    if (value == null) {
      target.putNull(field);
    } else {
      target.put(field, value);
    }
  }

  private static void writeStringArray(ArrayNode target, List<String> values) {
    values.forEach(target::add);
  }

  private static List<String> readStringArray(JsonNode root, String field) throws IOException {
    JsonNode array = root.get(field);
    if (array == null || !array.isArray()) {
      throw new IOException("Dynamic CSV schema requires a " + field + " array.");
    }
    List<String> result = new ArrayList<>();
    for (JsonNode value : array) {
      if (!value.isTextual()) {
        throw new IOException("Dynamic CSV schema " + field + " values must be strings.");
      }
      result.add(value.textValue());
    }
    return result;
  }

  private static Map<String, String> readOptions(JsonNode root) throws IOException {
    JsonNode options = root.get("options");
    if (options == null || !options.isObject()) {
      throw new IOException("Dynamic CSV schema requires an options object.");
    }
    Map<String, String> result = new LinkedHashMap<>();
    Iterator<Map.Entry<String, JsonNode>> fields = options.fields();
    while (fields.hasNext()) {
      Map.Entry<String, JsonNode> field = fields.next();
      if (!field.getValue().isTextual()) {
        throw new IOException("Dynamic CSV schema option values must be strings.");
      }
      result.put(field.getKey(), field.getValue().textValue());
    }
    return result;
  }

  private static String requiredText(JsonNode root, String field) throws IOException {
    String value = nullableText(root, field);
    if (value == null || value.isEmpty()) {
      throw new IOException("Dynamic CSV schema requires non-empty text field '" + field + "'.");
    }
    return value;
  }

  private static String nullableText(JsonNode root, String field) throws IOException {
    JsonNode value = root.get(field);
    if (value == null || value.isNull()) {
      return null;
    }
    if (!value.isTextual()) {
      throw new IOException("Dynamic CSV schema field '" + field + "' must be text or null.");
    }
    return value.textValue();
  }

  private static int requiredInt(JsonNode root, String field) throws IOException {
    JsonNode value = root.get(field);
    if (value == null || !value.isIntegralNumber() || !value.canConvertToInt()) {
      throw new IOException("Dynamic CSV schema field '" + field + "' must be an integer.");
    }
    return value.intValue();
  }

  /** Parsed five-part dynamic-csv message. */
  public static final class Envelope {
    private final TableId tableId;
    private final Schema schema;
    private final OperationType operation;
    private final String before;
    private final String after;

    private Envelope(
        TableId tableId, Schema schema, OperationType operation, String before, String after) {
      this.tableId = tableId;
      this.schema = schema;
      this.operation = operation;
      this.before = before;
      this.after = after;
    }

    public TableId tableId() {
      return tableId;
    }

    public Schema schema() {
      return schema;
    }
  }
}
