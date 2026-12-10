# 学习档案验收进度

按《Kafka 完整学习档案》§15.4 追踪。章内更细的条目见 COVERAGE.md，命令及运行证据见 TEST-RESULTS.md。下面的未完成项包括已经有入口但验收证据只覆盖部分场景的功能。

| 优先级 | 验收项 | 已实测 | 尚缺 |
|---|---|---|---|
| P0 | 幂等与连续提交 | 101 阻断时重读 101–103；独立 JVM 在 DB commit 后退出，重投后余额只加一次，双分区并发计算及独立提交实测 | 真实业务调用边界继续按各章追踪 |
| P0 | 分区扩容与顺序 | 8→16 使 v3 迁往新分区，v1 留在原分区；同次运行验证 MySQL Pending、补齐和防重 | 生产扩容切换与长时间版本缺口按业务要求另行演练 |
| P0 | Kafka 事务 | Abort/Commit、原子输入提交、LSO、fencing、独立 JVM 超时恢复。记录已写入但 ACK 丢失的重试对照，以及 PID/epoch/sequence 日志字段均已实测 | — |
| P0 | Streams 恢复 | 改 Key 后 repartition/changelog，终止 A 后 B 冷恢复累计值；RocksDB standby 追平后无回放接管，干净重启复用原 RocksDB 目录，实测单实例在线 1→3→1 | 四类 Join、四类窗口与 suppression 已由 TestDriver 验证；真实 Broker 分区错配已实测 |
| P0 | 3 Broker HA | RF3/minISR2，双故障拒写、旧数据可读、ISR 恢复。独立实验验证跨机架放置、URP、副本重分配、首选 Leader 和 Controller 多数派丢失 | 故障期间吞吐、延迟与恢复耗时见 Benchmark / N-1 |
| P0 | 支付结果未知 | Mock 响应丢失和请求未到达，同键对账与补发，定时扫描两种未知结果均确认，明确拒绝结束待确认且无扣款，双 JVM 并发对账一笔扣款 | 外部支付服务联调 |
| P0 | Offset Reset / Retention | 三种策略、过期告警、Outbox 批量隔离恢复，周期采集及告警恢复实测，固定回填边界和 MySQL 重跑防重及独立新组接续实测 | 生产流量联调 |
| P1 | 数据库背压 | 单分区和三分区并发慢写，有界队列、独立 pause/resume、持续 poll、InnoDB 锁超时及写入前单连接断开恢复；MySQL 容器停止后全分区背压并恢复 | 资源饱和、写入事务执行中的服务中断 |
| P1 | Retry / Pending / DLQ | 阻塞重试、DB Pending、毒消息与受控重放；非阻塞 Retry Topic 与事务转移、抖动和同 Key 乱序已实测 | 多级重试与崩溃恢复；DLT 不可写与恢复已实测 |
| P1 | Outbox / Debezium | 双 Worker 故障切换、续跑与 Source Offset；缺失 binlog 导致旧任务失败，新快照及实时事件逐行对账，MySQL 投影切换通过 | 并发生产切流和历史归档恢复 |
| P1 | Schema V1/V2 与 DDL | 真实 DDL、Generic/Specific、双向读取、拒绝不兼容，Connect AvroConverter 直接输出和同组 Reader 顺序及重叠交接，Protobuf/JSON Schema 直出、解码及 BACKWARD 校验实测，Avro 跨 JVM 重叠交接通过 | 生产环境发布 |
| P1 | Source EOS | 独立 Kafka 4.1.0 + Debezium MySQL 3.3.2，协调器日志验证数据和 Source Offset 同一事务。SIGKILL 恢复及至少一次重复重放对照均通过 | — |
| P1 | ACL | TLS + SASL/PLAIN，Topic、group、transactional ID 最小权限 | SCRAM/mTLS 及轮换属于扩展实验 |
| P2 | Storage 与 Cleanup | segment/index，时间与容量 retention，compact 与 tombstone 到期 | Page Cache 与零拷贝观测 |
| P2 | Benchmark / N-1 | 固定速率四组 Producer 参数。同次实验测健康、N-1、恢复后的 ACK 吞吐/P99/资源，验证双故障拒写并计时恢复 | 故障切换窗口连续流量、持续错误率、长时间端到端 Lag 恢复 |
| P2 | 跨集群灾备 | MirrorMaker 2 单向复制、进程恢复追平、消费组位点同步与接续已实测。源 Broker 强制停止后目标端读写通过，实测接管约 11.1 秒且缺一条未复制记录 | 反向回切、Schema/ACL 和生产 RPO/RTO |
| P2 | 全链路可观测 | FAILED + Lag=0，Prometheus 真实触发与清除，Grafana | 自动探针、告警投递与长期采集 |

其他章节缺口包括 Producer 其余错误类型、Streams 时间窗口/Join、跨集群灾备回切和 HA 运维、GitHub 托管 CI 实跑、补齐复现实验目录。可选项以档案原有标记为准。
