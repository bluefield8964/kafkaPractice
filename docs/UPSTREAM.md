# 上游复用评估

- [Confluent Examples](https://github.com/confluentinc/examples) 提交 cc1c8c74c88817e9ecca3d6dfc2f8f47b2109d59 的根 LICENSE 为 Apache-2.0，订单示例的多消费者拓扑可作为架构参考。
- [Debezium Examples](https://github.com/debezium/debezium-examples) 提交 197134686e130c1666fe1f882d93f9e0902e62e4 的根 LICENSE.txt 为 Apache-2.0，提供 Outbox 示例。本项目采用相同的 Outbox 事件路由约定，针对 MySQL 独立编写配置。
- [ZaTribune Spring Boot 示例](https://github.com/ZaTribune/springboot-kafka-streams-microservices-demo) 已克隆并检查提交 `ad86e37a4a85c47961c186febe3a22c07394e255`。根目录未发现许可证，未复制源码。
- [Confluent cp-demo](https://github.com/confluentinc/cp-demo) 标示 Apache-2.0，后续可参考安全和监控配置。

先使用自建 Maven 父模块承载 MySQL Outbox 路径。支付、库存、Streams、格式契约及故障实验按独立模块或配置扩展，避免旧示例依赖影响基础构建。

Debezium Outbox 原项目的 Maven validate 已通过。该示例使用 Quarkus 和 PostgreSQL，本项目参考其 EventRouter 约定，在 Spring Boot 和 MySQL 上独立实现。
