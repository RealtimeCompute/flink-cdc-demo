# Flink CDC Demo

本仓库包含以下两部分示例，详细说明请进入对应文档。

## 文档目录

- [Kafka Payload Converter](docs/kafka-payload-converter.md)：在 Kafka 消息交给 Flink CDC 解析前，对消息字段进行转换或将一条消息拆分为多条消息。
- [Kafka Pipeline 自定义 Format](docs/kafka-custom-format.md)：为 VVR Kafka Pipeline 开发自定义 Source/Sink Format，并完成 Schema 推断、序列化、反序列化和 SPI 对接。
