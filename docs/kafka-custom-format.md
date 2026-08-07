# Kafka Pipeline 自定义 Format 对接指南

本文档介绍如何通过本仓库公开的接口为 VVR Kafka Pipeline 开发自定义 Format。仓库只提供一个可运行示例：`dynamic-csv`。它支持 Kafka Sink 和 Static Kafka Source，Kafka 消息只包含数据变更，不写入建表、加列、删列等 DDL 事件。

## 1. 使用范围与版本

- Java 源码级别：11。
- 编译 API：Flink 1.20.0、Flink CDC 3.4.0。
- `flink-core`、`flink-cdc-common`、`flink-cdc-runtime` 使用 `provided`，运行时由 VVR 提供。
- Source 只支持 `schema.inference.strategy: static`。
- Sink 接收并应用完整的 Schema 变更，但 Schema 事件不会写入 Kafka。
- 每条数据消息都携带当前完整 Schema，数据行按 Schema 列顺序使用逗号连接。
- 示例只支持标量列类型，不支持 `ARRAY`、`MAP`、`ROW`。

## 2. 项目结构

```text
src/main/java/
├── org/apache/flink/cdc/connectors/pipeline/common/format/
│   ├── SerializationFormatFactory.java
│   ├── DeserializationFormatFactory.java
│   ├── SchemaAwareDeserializationSchema.java
│   ├── SchemaAware.java
│   └── RecordSchemaParser.java
├── org/apache/flink/cdc/common/inference/
│   └── SchemaInferenceStrategy.java
└── com/alibaba/ververica/cdc/demo/format/
    ├── DynamicCsvFormatFactory.java
    ├── DynamicCsvSerializationSchema.java
    ├── DynamicCsvStaticDeserializationSchema.java
    ├── DynamicCsvRecordSchemaParser.java
    └── DynamicCsvFormatUtils.java
src/main/resources/META-INF/services/
└── org.apache.flink.cdc.common.factories.Factory
```

## 3. 对外接口

以下接口源码需要与用户实现一起打包。它们的包名、继承关系、方法签名和默认方法体是与 VVR 对接的二进制边界，不应自行修改。

| 类型 | 方向 | 作用 |
| --- | --- | --- |
| `SerializationFormatFactory` | Sink | 创建 `SerializationSchema<Event>`，供 Kafka Sink 序列化 Pipeline 事件。 |
| `DeserializationFormatFactory` | Source | 创建 Source 反序列化器和启动阶段的 Schema parser。 |
| `SchemaAwareDeserializationSchema<T>` | Source | 解码 Kafka value，可在一条消息中输出多个 Pipeline 事件。 |
| `SchemaAware` | Source | 读取或安装每张表的 Schema 状态。 |
| `RecordSchemaParser` | Source | 从 Kafka 预取记录中解析 `TableId` 和初始 `Schema`。 |
| `SchemaInferenceStrategy` | Source | 表示 `CONTINUOUS` 或 `STATIC`；`dynamic-csv` 仅接受 `STATIC`。 |

### 3.1 `SerializationFormatFactory`

| 方法 | 作用与对接要求 |
| --- | --- |
| `identifier()` | 返回格式唯一标识。`dynamic-csv` 返回 `dynamic-csv`，YAML 的 `value.format` 必须使用相同值。 |
| `requiredOptions()` | 声明必填格式参数。示例无格式参数，因此返回空集。 |
| `optionalOptions()` | 声明允许出现的可选格式参数。示例返回空集。 |
| `createSerializationSchema(options, zoneId)` | Kafka Sink 初始化时调用，返回可序列化的事件 serializer。不可序列化或 task-local 的资源应在 serializer 的 `open` 中创建。 |

### 3.2 `DeserializationFormatFactory`

| 方法 | 作用与对接要求 |
| --- | --- |
| `createDeserializationSchema(strategy, options, zoneId)` | Kafka Source 初始化时调用。`dynamic-csv` 在策略不是 `STATIC` 时直接失败，避免作业运行后才发现不支持。 |
| `createRecordSchemaParser(options, zoneId)` | 创建启动阶段的记录 Schema parser。metadata parser 与 reader deserializer 是不同实例，不能依赖共享内存。 |
| `isParallelMetadataSource(options)` | 指示 metadata Schema 探测能否并行。示例需要确定每张表第一条有效记录，因此返回 `false`。 |

### 3.3 `SchemaAwareDeserializationSchema<T>` 与 `SchemaAware`

| 方法 | 作用与对接要求 |
| --- | --- |
| `deserialize(message, tableId, out)` | VVR reader 的主要入口。`out` 允许一条 Kafka 消息输出多个事件。首条数据需要先输出 `CreateTableEvent`，再输出 `DataChangeEvent`。 |
| `deserializeEmptyMessage(tableId, out)` | Kafka value 为 null 且启用 tombstone 路径时调用。示例没有 key-row 协议，因此不产生事件。 |
| `getTableSchema(tableId)` | 返回 reader 当前使用的 Schema，VVR 会把它保存进 Kafka split 状态。 |
| `setTableSchema(tableId, schema)` | VVR 把启动探测结果或恢复状态注入 reader。Static Source 只保留首次安装的 Schema。 |
| `getProducedType()` | 必须返回兼容 Pipeline Event serializer 的类型信息。示例返回 `EventTypeInfo`。 |

### 3.4 `RecordSchemaParser`

| 方法 | 作用与对接要求 |
| --- | --- |
| `open()` | metadata task 部署后调用，用于创建可恢复的 task-local 资源。 |
| `parseRecordSchema(message, defaultTableId)` | 从预取记录中返回 `Optional<Tuple2<TableId, Schema>>`。示例解析消息内的 TableId 和 Schema，每张表只接受第一条完整、有效的数据记录。无效记录返回 `Optional.empty()`。 |

## 4. `dynamic-csv` 消息协议

每个 Kafka value 都是 UTF-8 文本，固定为五段：

```text
tableId|schema|operation|before|after
```

| 段 | 说明 |
| --- | --- |
| `tableId` | 一至三段 Flink CDC 表标识，例如 `products`、`inventory.products` 或 `catalog.inventory.products`。标识必须能被 `TableId.identifier()` 和 `TableId.parse()` 无损往返。 |
| `schema` | 当前完整 Schema JSON 的 URL-safe Base64 编码，不包含 padding。每条数据消息都必须携带。 |
| `operation` | 大小写敏感，只接受 `INSERT`、`UPDATE`、`REPLACE`、`DELETE`。 |
| `before` | 变更前行，字段按 Schema 顺序用逗号连接。INSERT/REPLACE 必须为空。 |
| `after` | 变更后行，字段按 Schema 顺序用逗号连接。DELETE 必须为空。 |

四种操作：

```text
inventory.products|<schema-base64>|INSERT||101,scooter,new
inventory.products|<schema-base64>|UPDATE|101,scooter,old|101,scooter,new
inventory.products|<schema-base64>|REPLACE||101,scooter,replacement
inventory.products|<schema-base64>|DELETE|101,scooter,old|
```

Schema Base64 解码后是结构化 JSON。例如：

```json
{
  "columns": [
    {
      "name": "id",
      "type": {"root": "INTEGER", "nullable": false},
      "physical": true,
      "comment": null,
      "defaultValue": null
    },
    {
      "name": "name",
      "type": {"root": "VARCHAR", "nullable": true, "length": 2147483647},
      "physical": true,
      "comment": null,
      "defaultValue": null
    }
  ],
  "primaryKeys": ["id"],
  "partitionKeys": [],
  "options": {},
  "comment": null
}
```

Schema 编码保留以下信息：

- 列名、列顺序、物理列或 metadata 列。
- 数据类型、长度、精度、scale 和 nullability。
- 列注释、默认值、metadata key。
- 主键、分区键、表 options 和表注释。

## 5. 行数据编码

- 字段顺序必须与消息 Schema 的列顺序完全一致。
- null 使用 `\N`。
- 空字符串使用空字段表示，与 null 不同。
- 字符串值不能包含 `,`、`|`、换行，也不能等于 `\N`。该示例有意保持简单，不实现 CSV quoting 或 escaping。
- `BINARY`、`VARBINARY` 使用 URL-safe Base64。
- `DATE` 使用 epoch day 整数，`TIME` 使用当天毫秒数。
- `TIMESTAMP`、`TIMESTAMP_LTZ`、`TIMESTAMP_TZ` 使用可往返解析的 ISO 时间文本。
- 支持 `CHAR`、`VARCHAR`、`BOOLEAN`、`BINARY`、`VARBINARY`、`DECIMAL`、整数、浮点、`DATE`、`TIME` 和三种 TIMESTAMP 标量类型。
- 不支持 `ARRAY`、`MAP`、`ROW`。

## 6. 五个实现类

### 6.1 `DynamicCsvFormatFactory`

- 同时实现 `SerializationFormatFactory` 和 `DeserializationFormatFactory`。
- `identifier()` 返回 `dynamic-csv`。
- `createSerializationSchema` 创建 Sink serializer。
- `createDeserializationSchema` 只接受 `STATIC`，其他策略在创建阶段报错。
- `createRecordSchemaParser` 创建初始 Schema parser。
- `isParallelMetadataSource` 返回 `false`，保证首次 Schema 选择有确定顺序。

### 6.2 `DynamicCsvSerializationSchema`

- `open` 创建 task-local `ObjectMapper`。
- 收到 `CreateTableEvent`、`AddColumnEvent`、`DropColumnEvent`、`RenameColumnEvent`、`AlterColumnTypeEvent`、`TruncateTableEvent` 等 Schema 事件时，仅更新每表 Schema map 并返回 null。
- 收到 `DropTableEvent` 时删除该表 Schema 并返回 null。
- 收到 `DataChangeEvent` 时查找当前 Schema，写出五段消息。
- DataChangeEvent 到达前没有对应 Schema 时失败，避免生成无法解析的消息。

### 6.3 `DynamicCsvRecordSchemaParser`

- 从每张表第一条有效五段消息中解析 TableId 和完整 Schema。
- 同时验证 operation 和行数据能否按该 Schema 转换。
- 同一 parser 实例后续再次看到该表时返回 empty，不参与 Schema 合并。

### 6.4 `DynamicCsvStaticDeserializationSchema`

- 只使用 VVR 通过 `setTableSchema` 注入的首次 Schema。
- 每条消息都会解码内嵌 Schema，并与初始 Schema 比较。
- Schema 不一致时明确失败，因为 Static Source 不支持运行期演进。
- reader 实例首次输出某表数据前，在 Pipeline 内部发送一次 `CreateTableEvent`；该事件不是 Kafka 消息中的 DDL。
- 随后根据 operation 输出对应 `DataChangeEvent`。
- 使用 `BinaryRecordDataGenerator` 生成 CDC 3.4.0 可跨算子序列化的 `BinaryRecordData`，并通过 `EventTypeInfo` 声明输出类型。

### 6.5 `DynamicCsvFormatUtils`

- 定义五段消息的解析和写出规则。
- 使用结构化 JSON 和 URL-safe Base64 编解码完整 Schema。
- 按 Schema 动态创建字段 getter，并完成所有支持标量类型的文本转换。
- 校验 TableId 是否可以无损往返。
- 校验字段数量、nullability、类型参数和保留分隔符。

## 7. Kafka Sink 配置示例

```yaml
source:
  type: mysql
  name: products-source
  hostname: mysql.example.com
  port: 3306
  username: cdc_user
  password: change-me
  tables: inventory.products
  server-id: 5400-5404
  server-time-zone: UTC

sink:
  type: kafka
  name: dynamic-csv-sink
  properties.bootstrap.servers: kafka.example.com:9092
  topic: dynamic-csv-output
  value.format: dynamic-csv
  sink.delivery-guarantee: at-least-once

pipeline:
  name: dynamic-csv-sink-pipeline
  parallelism: 1
```

上游 Schema 发生变化时，Sink 更新内部 Schema；下一条 DataChangeEvent 会携带变化后的完整 Schema。Kafka 中不会出现单独的 DDL 消息。

## 8. Static Kafka Source 配置示例

```yaml
source:
  type: kafka
  name: dynamic-csv-source
  properties.bootstrap.servers: kafka.example.com:9092
  properties.group.id: dynamic-csv-reader
  properties.auto.offset.reset: earliest
  topic: dynamic-csv-input
  scan.startup.mode: earliest-offset
  scan.max.pre.fetch.records: 50
  schema.inference.strategy: static
  value.format: dynamic-csv

sink:
  type: kafka
  name: source-check-output
  properties.bootstrap.servers: kafka.example.com:9092
  topic: dynamic-csv-source-output
  value.format: debezium-json

pipeline:
  name: dynamic-csv-source-pipeline
  parallelism: 1
```

Static Source 要求：

- `scan.max.pre.fetch.records` 必须大于 0。
- 预取范围内必须包含每张表至少一条有效数据消息。
- 首条有效消息中的 Schema 作为该表初始 Schema。
- 后续消息必须携带完全相同的 Schema；发生变化时作业失败，而不是静默改变 Pipeline Schema。
- 配置 `continuous` 会在工厂创建阶段失败。

## 9. SPI 注册

资源文件必须为：

```text
src/main/resources/META-INF/services/org.apache.flink.cdc.common.factories.Factory
```

内容为：

```text
com.alibaba.ververica.cdc.demo.format.DynamicCsvFormatFactory
```

工厂必须为 public、可由无参构造器创建，并且 identifier 在当前 classloader 内唯一。复制示例后，应同步修改工厂类名、`IDENTIFIER`、SPI provider 和 YAML 的 `value.format`。

## 10. 构建与上传

```bash
mvn -DskipTests package
jar tf target/flink-cdc-demo-1.0-SNAPSHOT.jar
```

产物：

```text
target/flink-cdc-demo-1.0-SNAPSHOT.jar
```

这是 thin JAR：

- `flink-core`、`flink-cdc-common`、`flink-cdc-runtime` 由 VVR 提供，不应重复打入 JAR。
- 同包名镜像 API 会打入本项目 JAR，用于与目标 VVR 的自定义 Format 扩展点对接。
- `BinaryRecordDataGenerator` 和 `EventTypeInfo` 来自 `flink-cdc-runtime`，是 CDC Event 跨算子序列化所必需的运行时类型。
- 不要 relocation 或重复打包 Flink/Flink CDC 类。

## 11. 常见问题

| 现象 | 检查项 |
| --- | --- |
| `Invalid value for option 'value.format'` | JAR 是否上传；SPI 文件名和 provider 是否正确；是否配置 `dynamic-csv`。 |
| `Unsupported schema inference strategy` | Source 必须配置 `schema.inference.strategy: static`。 |
| Static 启动找不到 Schema | `scan.max.pre.fetch.records > 0`；预取范围内是否存在合法五段消息。 |
| `Unknown initial schema for table` | 预取是否覆盖了该 TableId；消息内 TableId 是否一致。 |
| Static Source 报 Schema changed | Sink 端已经发生 Schema 演进；Static Source 不能继续读取变化后的同一表。 |
| Sink 报字段数量不一致 | DataChangeEvent 的 RecordData 宽度是否与当前 Schema 相同。 |
| Sink 报字段包含保留字符 | 简单示例不支持逗号、竖线、换行或字面量 `\N`；业务格式应增加可逆 escaping。 |
| `NoClassDefFoundError` | 确认目标 VVR 包含匹配版本的 Flink CDC runtime 和本仓库公开的 Format API。 |
| `LinkageError` / `NoSuchMethodError` | 检查是否错误打入另一套 Flink/Flink CDC，或镜像 API 与目标 VVR 不一致。 |

## 12. 许可证

项目使用 Apache License 2.0，详见 `LICENSE`。
