# 订单链路 Topic 目录

[start-dev.ps1](../scripts/start-dev.ps1) 启动服务后调用 [init-topics.ps1](../scripts/init-topics.ps1)，再注册 Debezium Connector。下表覆盖普通开发环境的业务及投影 Topic。Owner 是项目内维护组件。默认环境使用 PLAINTEXT，生产者没有独立认证 Principal。各 Topic 当前均无 Registry subject，Schema Registry 另有独立实验。实时 SLO 尚未设定，容量与吞吐看对应压测记录。

| Topic | 用途和 Owner | 生产者 | Consumer Group | Key 和值契约 | 重放 |
|---|---|---|---|---|---|
| `commerce.orders.events` | 订单领域事件，订单服务 | Debezium Outbox。订单服务提交订单和 Outbox | `commerce-payment`、`commerce-inventory`、`commerce-order-observer`、`commerce-audit-observer`、`commerce-order-deliveries-v1` | Outbox `aggregateid`，订单 ID。值为 JSON 字符串 | 排查用独立组。业务重放沿用事件 ID 与 Saga 幂等门闩 |
| `commerce.payments.events` | 模拟支付结果，Saga 支付处理器 | Debezium Outbox。支付处理器写结果 Outbox | `commerce-saga` | 订单 ID。值为 JSON 字符串 | 与订单状态和支付动作记录对账后再重放 |
| `commerce.inventory.events` | 模拟库存结果，Saga 库存处理器 | Debezium Outbox。库存处理器写结果 Outbox | `commerce-saga` | 订单 ID。值为 JSON 字符串 | 重放时保留事件身份，核对 Saga 状态 |
| `commerce.analytics.order-deliveries` | 订单投递累计计数，Streams | `commerce-order-deliveries-v1` | 无固定下游组 | 订单 ID。值为 Kafka Long 序列化的累计计数 | 在隔离输出重建。上游重复投递也计数 |
| `mysql.shop.orders` | 订单表行级变更，CDC 投影 | Debezium Raw CDC | `commerce-raw-cdc-projection` | 表主键 JSON。值为 Debezium 行变更 JSON | 通过隔离投影回填，对账后切换 |

五个 Topic 的开发环境基线均为 3 分区、RF1、minISR 1、`cleanup.policy=delete`、`retention.ms=604800000`、`retention.bytes=-1`、`max.message.bytes=1048588`。保留时间为七天，容量保留策略无字节上限。RF1 的三个分区可以都在同一个 Broker 上。基线用于学习，不承载生产容量承诺。

从峰值输入速率和实测单分区处理能力倒推分区数，再用预期积压量和净追赶速度检验恢复窗口。估算热日志空间时，至少要乘以平均存储字节数、保留时长及副本数，并给索引和磁盘余量留空间。增加分区前核对 Key 路由变化与版本补齐。领域消息仅保留业务处理所需字段，排查及导出 Raw CDC 前检查行镜像字段和访问权限。

默认开发环境已启动时，在项目根目录执行只读核对：

```powershell
pwsh -NoProfile -File scripts/verify-topic-catalog.ps1
```

代码入口见 [Outbox Connector](../connectors/outbox.json)、[Raw CDC Connector](../connectors/raw-cdc.json)、[Saga 消费者](../order-service/src/main/java/lab/commerce/orders/OrderSaga.java) 和 [Streams 拓扑](../streams-analytics/src/main/java/lab/commerce/streams/OrderAnalytics.java)。
