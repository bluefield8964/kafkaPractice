# 架构决策记录

这些决策针对 Kafka Commerce Lab 的开发与隔离实验环境。

## 001 订单与 Outbox 共用事务

**状态** 已实施。订单 API 将订单和领域事件写入同一个 MySQL 事务。独立的 Debezium Connector 从 binlog 转发 Outbox，Raw CDC 用于行变更投影。

**比较** 先写数据库再直接发 Kafka 会留下发送前崩溃的窗口。Outbox 将发布意图和订单一起持久化，发布会有延迟，重复投递需要下游吸收。Raw CDC 保留表级变更语义，领域事件可以独立维护消息契约。

**验证** 查看 [订单实现](../order-service/src/main/java/lab/commerce/orders/Orders.java)、[Connector 配置](../connectors/outbox.json)，运行 [订单验收](../scripts/verify-order.ps1) 与 [Outbox 恢复演练](../scripts/verify-outbox-recovery.ps1)。

## 002 业务副作用用本地事务与 Inbox 保护

**状态** 已实施实验。Kafka 内转发可在一个事务内提交输入位点及输出事件。涉及 MySQL 时，业务写入与 Inbox 共用数据库事务，数据库成功后才提交 Kafka 位点。

**比较** 先提交 Kafka 位点会在处理前崩溃时跳过消息。先写数据库会在提交位点前崩溃时重投，Inbox 吸收重复业务副作用。Kafka 事务的原子性覆盖 Kafka 资源。

**验证** 运行 [独立 JVM 崩溃实验](../labs/dossier-p0/README.md) 与 [Kafka 事务实验](../labs/09-transactions/README.md)。

## 003 单节点开发与独立故障实验

**状态** 已实施。常规业务用单节点 KRaft；同集群副本、角色分离和双集群灾备用独立 Compose 项目。

**比较** 单节点让本地业务链路占用更少资源。独立拓扑能重复演练 Controller 多数派、分区 ISR 以及跨集群目标接管，同时避免共享开发数据卷。跨集群异步复制允许存在未复制窗口，切换和回切都要核对业务位点与事件身份。

**验证** 看 [副本与 Controller 实验](../labs/05-replication/README.md) 和 [跨集群灾备实验](../labs/12-disaster-recovery/README.md)。
