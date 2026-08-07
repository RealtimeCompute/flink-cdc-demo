# Kafka Payload Converter

这是一个 Flink CDC 演示项目，提供了多种数据处理和转换的实现示例。

## 1 项目概述

本项目是 Flink CDC (Change Data Capture) 的演示项目，展示了各种数据处理、转换和集成的实现方式。项目采用 Java 11 开发，使用 Maven 进行构建管理。

## 2 项目打包

```bash
mvn clean package
```

打包完成后，将生成 `target/flink-cdc-demo-1.0-SNAPSHOT.jar`。该制品是普通 Maven **thin JAR**，只包含本项目的类和资源，不包含第三方依赖。

将主 JAR 上传到 VVR 作业附加依赖。目标 VVR 若未提供兼容的 `flink-shaded-jackson`，还需要把匹配版本作为附加依赖上传；Flink 和 Flink CDC 依赖由 VVR 提供，不要打入或上传另一套不兼容版本。

## 3 代码详情

### Kafka 消息转换器

#### 3.1 KafkaPayloadConverter 接口

KafkaPayloadConverter 是定义了 Kafka 消息转换的统一接口，通过实现该接口可以在 Kafka 消息被 Flink CDC 处理前进行修改，比如添加、删除或修改消息字段。该接口支持将一条 Kafka 消息转换为多条消息，从而实现消息的拆分。

```java
public interface KafkaPayloadConverter extends Serializable {
    List<byte[]> convert(byte[] payload);
}
```

**注意事项：**

- 接口实现类必须包含无参构造函数，Flink CDC 运行时使用无参构造函数创建对象

#### 3.2 Demo：ArrayElementExtractorConverter

ArrayElementExtractorConverter 从 JSON 消息的 `data` 字段中提取数组元素，并为每个元素添加 `table` 字段标识来源。

**功能特性：**

- 提取 `data` 字段中的所有数组类型字段，每个数组类型的字段会被看作一张表
- 为每个数组中元素添加 `table` 字段，值为数组字段名，表示所属 table
- 仅处理对象类型的数组元素
- 支持多个数组字段同时处理

**使用示例：**

输入：

```json
{
  "data": {
    "users": [
      {"id": 1, "name": "Alice"},
      {"id": 2, "name": "Bob"}
    ],
    "orders": [
      {"orderId": 100, "amount": 250.5}
    ]
  }
}
```

输出（3 条记录）：

记录 1：

```json
{"id": 1, "name": "Alice", "table": "users"}
```

记录 2：

```json
{"id": 2, "name": "Bob", "table": "users"}
```

记录 3：

```json
{"orderId": 100, "amount": 250.5, "table": "orders"}
```

#### 3.3 Demo：FlexibleKafkaPayloadConverter

FlexibleKafkaPayloadConverter 提供灵活的字段转换功能，支持多种转换操作。

**功能特性：**

- **前缀/后缀剥离**：从字段名中移除指定的前缀或后缀
- **静态字段映射**：将字段名映射到新的名称
- **正则表达式合并**：将匹配正则模式的字段合并为一个字段
- **大小写不敏感合并**：合并大小写不同的同名字段

**转换顺序：**

1. 剥离前缀/后缀
2. 应用静态字段映射
3. 应用正则表达式合并
4. 合并大小写不敏感字段

**使用示例：**

输入：

```json
{
  "prefix_id": 1,
  "prefix_name_v1": "Alice",
  "prefix_name_v2": "Bob",
  "prefix_addr_home": "Beijing",
  "prefix_addr_work": "Shanghai"
}
```

配置：

- 前缀：`prefix_`
- 字段映射：`{"id": "id_new", "name": "name_new"}`
- 正则合并：`{"name_v\\d+": "name", "addr_.*": "address"}`

输出：

```json
{
  "id_new": 1,
  "name": "Alice",
  "address": "Beijing"
}
```

FlexibleKafkaPayloadConverter 中多个转换规则之间有先后顺序关系，用户可以根据需求进行调整。
