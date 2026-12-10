# Kafka Commerce Lab

项目位于桌面 `kafkaPractice`。当前版本提供订单写入、Outbox 与原始 CDC 的配置，以及 Kafka 原生 Java 分区回放和事务隔离实验。实现和实测进度见 [覆盖表](docs/COVERAGE.md) 与 [测试记录](docs/TEST-RESULTS.md)。

## Windows PowerShell 启动

需要 Docker Desktop Linux 引擎、Maven 和 JDK 21 或经兼容验证的 JDK。以下命令在项目根目录执行。

```powershell
Set-Location 'C:\Users\Administrator\Desktop\kafkaPractice'
pwsh -NoProfile -ExecutionPolicy Bypass -File .\scripts\start-dev.ps1
pwsh -NoProfile -ExecutionPolicy Bypass -File .\scripts\start-apps.ps1
```

订单服务在前台运行。在另一个 PowerShell 窗口进入同一目录，运行验收：

```powershell
pwsh -NoProfile -ExecutionPolicy Bypass -File .\scripts\verify-order.ps1
mvn -q -pl producer-consumer-labs compile exec:java "-Dexec.args=partitions"
mvn -q -pl producer-consumer-labs compile exec:java "-Dexec.args=transactions"
```

| 服务 | 默认本机端口 | 环境变量 |
|---|---:|---|
| Kafka | 19092 | KAFKA_PORT |
| MySQL | 13306 | MYSQL_PORT |
| Connect | 18083 | CONNECT_PORT |
| Schema Registry | 18081 | REGISTRY_PORT |
| 订单服务 | 18080 | ORDER_PORT |

原生 Java 实验使用 `LAB_BOOTSTRAP_SERVERS`。如果调整了 Kafka 端口，也为实验设置该变量。Compose 端口绑定到 loopback。本地教学服务使用固定实验凭据。

订单与 Outbox 在同一 MySQL 事务提交。Debezium 分别在 `commerce.orders.events` 发布领域事件，在 `mysql.shop.orders` 发布表变更。开发 Topic 使用 3 个分区和单副本。领域事件以订单 ID 为 Key。

按 Ctrl+C 停止前台订单服务，执行 `pwsh -NoProfile -ExecutionPolicy Bypass -File .\scripts\stop.ps1` 停止基础设施，保留实验数据卷。

项目设计见 [架构决策](docs/ADR.md)，正常验收和故障定位见 [运维手册](docs/OPERATIONS.md)。

## 其他实验

- Streams 订单投递计数使用内存状态库。单元测试运行 `mvn -pl streams-analytics test`。启动真实拓扑运行 `mvn -q -pl streams-analytics compile exec:java`。
- Schema Registry 兼容性检查运行 `pwsh -File scripts/schema-evolution.ps1`。
- 订单链路的分区、Key、消费者组和保留设置见 [Topic 目录](docs/TOPIC-CATALOG.md)。
- 跨集群复制、MirrorMaker 2 重启追平和消费组位点切换见 [灾难恢复实验](labs/12-disaster-recovery/README.md)。
- 三节点 KRaft 集群使用独立的 Compose 项目。实验见 [CH05](labs/05-replication/README.md)。
- `pwsh -File scripts/test-all.ps1 -Live` 从构建到运行时检查，需先启动开发环境和订单服务。
- 原始 CDC 的 Java 下游写入 MySQL 的 order_projection 表。运行 `pwsh -File scripts/cdc-demo.ps1` 检查插入、更新和删除。

## 订单状态与补偿

- 付款与库存由独立 Kafka 消费组处理，结果各写入独立 Topic。教学实现共享一个 Spring Boot 进程和 MySQL。
- 默认金额 1000.00 以下可预留库存，5000.00 以下可模拟支付，两条规则都包含边界值。库存拒绝且支付成功时，Saga 会将模拟支付标记为 REVERSED。
- 使用 `GET /orders/{id}/status` 查询状态。运行 `pwsh -File scripts/verify-saga.ps1` 验证成功订单和补偿订单。
- Connect 镜像使用 Apache Kafka 4.0.0 基础镜像，启动前在本地构建并验证 Debezium MySQL 插件压缩包的 SHA-256。

- 消费重试、死信隔离与修复重放见 [CH07](labs/07-reliability/README.md)。

## 持续集成

GitHub Actions 在 push 和 pull request 时运行 Maven verify、Compose 配置检查和真实 Schema Registry 上的 Avro、JSON Schema、Protobuf 兼容性实验。每种格式都验证两版可注册、第三版被 Registry 以 HTTP 409 拒绝。

需要运行完整业务链路时，在工作流 Kafka Commerce Lab CI 中手动启用 live。该作业启动开发服务与订单应用，运行 scripts/test-all.ps1 -Live，再逐个启动隔离环境验证 Avro、JSON Schema 和 Protobuf CDC 转换器。失败时输出日志并清理 CI 环境。使用 PowerShell 也可本地运行相同验证入口。
