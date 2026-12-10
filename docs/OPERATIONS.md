# Kafka Commerce Lab 运维手册

命令从仓库根目录运行。开发环境启动与端口配置见 [项目入口](../README.md)。

## 正常链路

1. 执行 `pwsh -File scripts/start-dev.ps1`，等待服务健康并注册 Connector。
2. 在独立终端执行 `pwsh -File scripts/start-apps.ps1`。
3. 执行 `pwsh -File scripts/verify-order.ps1`，验收订单写入及事件可见。
4. 执行 `pwsh -File scripts/verify-saga.ps1`，验收订单成功与库存拒绝触发的支付补偿。

## 从订单缺失定位到发生故障的环节

| 现象 | 操作 |
|---|---|
| Broker 连接失败 | `docker compose -f infra/compose.yaml ps kafka`，核对端口和健康状态，再按 [Topic 目录](TOPIC-CATALOG.md) 做只读核验。 |
| 订单已入库而投影缺失 | `pwsh -File scripts/check-cdc-health.ps1 -OrderId <UUID> -ReportOnly`，同时看 Connector 任务、Kafka Lag 和 MySQL 投影。 |
| Connect 任务持续失败 | 读取 `docker compose -f infra/compose.yaml logs --tail 100 connect`，记录失败信息及源位点，按 [Connect 实验](../labs/11-connect/README.md) 选择重试或隔离重建。 |
| 毒消息无法处理 | 按 [重试与 DLT 实验](../labs/07-reliability/README.md) 核对原分区、Offset、事件 ID 和失败原因，修复后受控重放。 |
| Broker 或 Controller 停机 | 用独立 [HA 实验](../labs/05-replication/README.md) 观察 Controller 多数派、分区 Leader、ISR 和写入拒绝。 |
| 跨集群切换 | 按 [灾备实验](../labs/12-disaster-recovery/README.md) 核对目标提交位点和事件缺口，回切前完成对账。 |

如果 Connector 顶层状态为 RUNNING，仍要检查每个 task。如果 task 为 FAILED 且报告保存的 binlog 不再可用，先执行 `pwsh -File scripts/check-cdc-binlog.ps1` 对照 MySQL 的 SHOW BINARY LOGS 和 Connect 保存的 Source Offset，并保留 Connector 状态、源位点和历史 Topic。选择恢复时要确认是隔离重建投影、回填历史，还是恢复原日志。缺失日志的恢复和对账流程见 [CDC 恢复脚本](../scripts/verify-cdc-binlog-recovery.ps1)。

## 验证与停止

`pwsh -File scripts/test-all.ps1` 检查 Maven 和 Compose。启动业务服务后加 `-Live` 执行本地业务与运行时实验。

结束实验时先停止前台订单应用，再执行 `pwsh -File scripts/stop.ps1`。开发数据卷会保留。独立故障脚本负责清理各自创建的项目资源。
