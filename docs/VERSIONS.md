# 版本矩阵

| 组件 | 固定版本 | 依据 |
|---|---|---|
| Java | 编译目标 21 | Spring Boot 系统要求允许在本机 JDK 26 上构建 |
| Spring Boot | 4.0.10 | 父 POM 管理依赖和插件，Kafka Java client 为 4.1.2 |
| Kafka | 4.0.0 | KRaft，单节点开发配置 |
| Debezium MySQL | 3.2.5.Final，Maven Central 插件压缩包固定 SHA-256 | 官方发布说明列明以 Kafka Connect 4.0.0 构建和验证 |
| MySQL | 8.4.9，固定镜像摘要 | 本地容器，ROW/FULL binlog |
| Schema Registry | 8.0.4 | Confluent 8.0 基于 Kafka 4.0；开发配置独立服务 |

- [Spring Boot 系统要求](https://docs.spring.io/spring-boot/4.0/system-requirements.html)
- [Debezium 3.2 发行说明](https://debezium.io/releases/3.2/release-notes.html)
- [Confluent 8.0 发行说明](https://docs.confluent.io/platform/8.0/release-notes/index.html)

Source EOS 实验用独立 Kafka Connect 4.1.0 + Debezium MySQL 3.3.2.Final，插件镜像已构建通过，EOS 与至少一次故障对照均已实测。标准开发 Worker 保持现有版本。Debezium 从 3.3 起列出 MySQL 的 Source EOS 支持，3.3 发布说明列出 Kafka 4.1.0 验证版本。 [Debezium 3.3 发布说明](https://debezium.io/releases/3.3/release-notes.html)
