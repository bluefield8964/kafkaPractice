# Kafka 知识点覆盖表

状态记录各编号的整项验收。部分实现列出对应入口，实测记录见 TEST-RESULTS.md。

| 编号 | 知识点 | 实现类型 | 代码 / 配置 | 执行命令 | 预期 | 实际 | 状态 | 限制 |
|---|---|---|---|---|---|---|---|---|
| 01.01 | 同步与异步、解耦、削峰填谷、事件驱动、发布订阅与工作队列；消息是事实或命令，明确事件所有权。 | 业务 | OrderObservers.java | start-apps.ps1 + verify-order.ps1 | 同一订单可被两个独立组处理 | 见测试记录 | NOT RUN | 部分覆盖 |
| 01.02 | Kafka 分布式持久日志；Producer、Broker、Consumer、Topic、Partition、Offset；消费不等于删除；独立消费组可回放。 | 业务 | OrderObservers.java | start-apps.ps1 + verify-order.ps1 | 同一订单可被两个独立组处理 | 见测试记录 | NOT RUN | 部分覆盖 |
| 01.03 | 传统 MQ 与 Kafka 对比：路由、确认、重放、顺序、吞吐；Aeron 是低延迟传输方案，非 Kafka 内置功能。可选 RabbitMQ/Aeron 独立比较实验，不强制混入业务。 | 待实现 | — | — | 见需求书 | — | NOT RUN | 待实现 |
| 02.01 | Topic 生命周期、分区并行度、Key 哈希、显式和自定义路由、无 Key 行为。 | 实验 | KafkaLab.java、PartitionRoutingLab.java、TopicAdminLab.java | labs/02-partition/README.md | 比较同 Key 三种路由并记录无 Key 批次 | 默认分区 0，自定义分区 1，显式回到 0；无 Key 小批次观察到相邻记录同分区 | PASS | — |
| 02.02 | 分区内 Offset、日志起止、seek、assign、subscribe、按时间定位和 reset 策略。 | 实验 | OffsetLookupLab.java、ConsumerGroupLab.java | labs/02-partition/README.md | 两分区范围、时间定位、重读和已提交位点对照 | 起点 0/0、末端 2/1，时间命中 1/0，已提交 1 优先于两种 reset | PASS | — |
| 02.03 | AdminClient 创建、描述、修改 Topic；扩分区路由变化及不可缩减；保留与压缩设置。 | 实验 | TopicAdminLab.java、DossierLab.java | labs/02-partition/README.md | 创建、增量改配置、2→4、尝试缩减 | Broker 拒绝缩减，保留时间不变；8→16 路由另有 P0 实验 | PASS | — |
| 03.01 | 组内分区独占、组间独立、消费者数超过分区会空闲；group coordinator、成员身份、心跳、会话超时、max.poll.interval.ms。 | 业务 | OrderObservers.java | start-apps.ps1 + verify-order.ps1 | 同一订单可被两个独立组处理 | 见测试记录 | NOT RUN | 部分覆盖 |
| 03.02 | poll/处理/提交关系，自动与手动提交、commitSync/commitAsync、提交下一条待消费 offset；并行连续提交。 | 实验 | ConsumerCommitLab.java、DossierLab.java | labs/03-consumer-groups/README.md | Admin 核对 Broker 位点，对比连续完成和自动提交 | 手动未提交→1→3，自动未完成业务处理即提交 3；并行断点由 P0 验证 | PASS | — |
| 03.03 | Range、RoundRobin、Sticky、CooperativeSticky 分配策略；静态成员 group.instance.id；传统协议与新 consumer group protocol 依版本分别验证，不混用配置。 | 实验 | ConsumerGroupLab.java | labs/03-consumer-groups/README.md | 对比分配策略、隔离验证两种协议 | 四种分配策略、classic 静态重连、consumer uniform 均通过。两 Topic 观察 2/4 对 3/3，Sticky 第三成员加入仅移动两个分区 | NOT RUN | 会话超时及回调持久化另测 |
| 03.04 | RebalanceListener 撤销、分配及丢失，wakeup 停机和线程所有权。 | 实验 | ConsumerGroupLab.java | labs/03-consumer-groups/README.md | 正常交接、会话过期及跨线程唤醒 | 撤销时提交 1；会话过期触发 Lost 且没有提交；拥有线程关闭 Consumer | PASS | — |
| 04.01 | 分区日志、Segment、offset index/time index、append-only、Page Cache、批次、顺序 IO；零拷贝适用条件（TLS 等可影响）。 | 实验 | scripts/verify-storage.ps1 | labs/04-storage/README.md | segment 滚动并检查索引和日志 | 多 segment，索引检查及 offset 0 读证据 | NOT RUN | Page Cache 和零拷贝待测 |
| 04.02 | segment.bytes/ms、retention.ms/bytes、cleanup.policy=delete/compact、tombstone、压缩异步性；压缩保留每 Key 最新状态的语义，非立即删除旧记录。 | 实验 | infra/compose.storage.yaml、scripts/verify-storage.ps1 | labs/04-storage/README.md | Retention 推进起点，Compaction 移除旧值 | 按时间滚动已做对照，失效 offset 被拒，容量保留推进 log-start，tombstone 到期后二次清理 | NOT RUN | — |
| 04.03 | KRaft controller quorum、metadata log、broker/controller 角色、advertised.listeners；日志目录与磁盘容量。 | 配置 | infra/compose.yaml | start-dev.ps1 | 单节点 KRaft 启动 | 见测试记录 | NOT RUN | 部分覆盖 |
| 05.01 | Leader/Follower、replication factor、ISR、LEO、HW；Follower Fetch，Leader Election、Controller 与故障转移。 | 配置 / 实验 | infra/compose.ha.yaml | labs/05-replication/README.md | 三副本与 ISR 变化 | 见测试记录 | NOT RUN | 组合节点教学配置，部分覆盖 |
| 05.02 | acks=0/1/all、min.insync.replicas、unclean leader election、可用性与持久性权衡；acks=all 是当前 ISR 确认，不是所有配置副本，也不等于每条同步刷盘。 | 配置 / 实验 | infra/compose.ha.yaml | labs/05-replication/README.md | 三副本与 ISR 变化 | 见测试记录 | NOT RUN | 组合节点教学配置，部分覆盖 |
| 05.03 | 分区重分配、preferred leader、机架感知、URP；KRaft quorum 故障与 broker 故障区别。 | 实验 | scripts/verify-rack-reassignment.ps1、scripts/verify-controller-quorum.ps1 | labs/05-replication/README.md | 跨机架分配、URP、分区迁移、首选 Leader、独立 Controller 多数派故障 | 显式切回首选 Leader，元数据创建被拒时仍可读已提交记录，恢复后创建成功 | NOT RUN | 多数派故障期间的数据写入与再选主未覆盖 |
| 06.01 | 分区日志顺序、Key 和序列化、跨分区独立位置与异步业务顺序。 | 实验 | KafkaLab.java、PartitionRoutingLab.java | labs/02-partition/README.md | 同 Key 顺序读取后对照并行和串行完成 | Broker 读取 0/1，两个线程逆序完成，单线程恢复原顺序 | PASS | — |
| 06.02 | at-most-once、at-least-once、exactly-once 的作用域；重试和提交故障窗口。 | 实验 | DatabaseCommitCrashLab.java、KafkaLab.java | labs/dossier-p0/README.md、labs/09-transactions/README.md | 两种提交顺序、ACK 丢失重试、Kafka 事务 | 先提位点跳过处理；先写 DB 重读但 Inbox 防重；ACK 和事务另有实测 | PASS | — |
| 06.03 | eventId、业务唯一键、数据库唯一约束、Inbox/Dedup、版本号防止过期更新；幂等与去重区别。 | 业务 | OrderSaga.java、03-saga.sql | scripts/verify-saga.ps1 | 相同订单和动作只有一条模拟副作用 | 重复投递两次后无新增动作或 Outbox | NOT RUN | 乱序场景待验收 |
| 07.01 | Producer 重试、请求与投递超时、退避、回调和错误分类。 | 实验 | ProducerLimitsLab.java、ProducerRetryLab.java | labs/07-reliability/README.md | 成功、尺寸和元数据失败、丢 ACK、双退避计时 | 50/350 ms 退避首次请求间隔 1172/1459 ms，投递超时约 4200 ms，落盘各一条 | PASS | 隔离环境观测 |
| 07.02 | Consumer 阻塞重试、非阻塞 retry topic、退避与抖动、毒消息、反序列化失败；非阻塞重试可能破坏原 Key 的处理顺序。 | 实验 | ReliabilityLab.java、ReliabilityTransport.java | scripts/verify-reliability.ps1 | 临时错误恢复，永久错误隔离 | 第三次成功，永久错误、非法 JSON 和非法 UTF-8 进入 DLT | NOT RUN | 非阻塞 retry topic 和抖动待实现 |
| 07.03 | DLT/DLQ、原 topic/partition/offset、eventId、失败原因、重放权限和防循环；Spring DefaultErrorHandler、DeadLetterPublishingRecoverer、ErrorHandlingDeserializer。 | 实验 | ReliabilityReplay.java、ReliabilityTransport.java | scripts/replay-dlt.ps1 | 修复重放保留 UUID，重复重放无重复副作用 | 多种失败消息已修复重放，循环保护返回 HTTP 409 | NOT RUN | ACL、DLT 不可用和 ErrorHandlingDeserializer 待单独验证 |
| 08.01 | Producer batching、batch.size、linger.ms、buffer.memory、compression.type、max.in.flight、吞吐/延迟权衡。 | 实验 | scripts/perf-test.ps1 | labs/08-performance/README.md | 固定负载下对比 Producer 批次和压缩 | 四组各写入 5000 条并输出 P95/P99 | NOT RUN | 饱和与跨节点基准待验证 |
| 08.02 | Consumer fetch.min.bytes/fetch.max.wait.ms、max.poll.records、fetch.max.bytes、max.partition.fetch.bytes；bounded queue、pause/resume、持续 poll/heartbeat、慢下游背压。 | 实验 | BackpressureLab.java、07-backpressure.sql | labs/08-performance/README.md | 队列有界，暂停期间持续 poll | 单分区和三分区均实测每分区峰值 4/4，三写线程重叠，按分区核对 DB 行数和提交位置 | NOT RUN | Fetch 五项与隔离 MySQL 停机时全分区暂停、恢复并逐分区对账均已实测 |
| 08.03 | 分区数、消费者并发、热点 Key、批量数据库写入、网络/磁盘/CPU/GC/连接池瓶颈；消息尺寸及 broker/topic/client 限制。 | 实验 | ProducerLimitsLab.java | labs/08-performance/README.md | 客户端和 Topic 大小限制对照 | 两种拒绝均零重试，正常记录完整 | NOT RUN | 热点 Key 与 MySQL 逐条/批量写入已实测；各资源瓶颈待验 |
| 08.04 | 指标：records-lag-max、消费速率、请求时延、ISR/URP、生产错误、队列深度、P50/P95/P99；JMX、Prometheus/Grafana、JFR（可选）。 | 待实现 | — | — | 见需求书 | — | NOT RUN | 待实现 |
| 09.01 | 幂等 Producer、PID/epoch/sequence、重试去重；enable.idempotence 与 acks/retries/max.in.flight 约束；不是应用层 eventId 去重。 | 实验 | scripts/verify-producer-retry.ps1 | labs/09-transactions/README.md | 丢弃已落入日志的 Produce ACK，让同一 Producer 自动重试 | 关闭幂等时写两条，启用时仅一条，两组各重试一次 | NOT RUN | Broker 批次验证 PID、epoch 与 sequence；epoch 变化另见事务 fencing |
| 09.02 | transactional.id、事务协调器、事务标记、initTransactions/begin/commit/abort、producer fencing；每个并发生产实例需合理唯一 transactional.id。 | 实验 | KafkaLab.java | labs/09-transactions/README.md | 两种隔离级别读取结果不同 | 见测试记录 | NOT RUN | 部分覆盖 |
| 09.03 | read_committed/read_uncommitted、LSO、未提交事务阻塞可见性；跨 Kafka 分区原子提交；sendOffsetsToTransaction + consumer group metadata 实现 consume-transform-produce。 | 实验 | KafkaLab.java | labs/09-transactions/README.md | 两种隔离级别读取结果不同 | 见测试记录 | NOT RUN | 部分覆盖 |
| 09.04 | Kafka EOS 不自动覆盖外部数据库、HTTP 或支付；Outbox/Inbox 与幂等副作用；Streams EOS 与普通事务 API。 | 业务 | Orders.java、connectors/outbox.json | verify-order.ps1 | 订单写入后产生领域事件 | 见测试记录 | NOT RUN | 部分覆盖 |
| 10.01 | Topology、Source/Processor/Sink、application.id、Task、StreamThread、分区驱动的并行；Streams 是客户端库不是独立 broker。 | 实验 | OrderAnalytics.java / OrderAnalyticsTest.java | mvn verify | 按订单 ID 聚合并过滤空值 | 见测试记录 | NOT RUN | 部分覆盖 |
| 10.02 | KStream、KTable、GlobalKTable；map/mapValues/filter/flatMap/branch、Serde、null/tombstone 语义。 | 实验 | OrderAnalytics.java / OrderAnalyticsTest.java | mvn verify | 按订单 ID 聚合并过滤空值 | 见测试记录 | NOT RUN | 部分覆盖 |
| 10.03 | groupBy/groupByKey、count/reduce/aggregate、repartition topic、key 改变；表流转换与聚合更新。 | 实验 | OrderAnalytics.java / OrderAnalyticsTest.java | mvn verify | 按订单 ID 聚合并过滤空值 | 见测试记录 | NOT RUN | 部分覆盖 |
| 10.04 | Stream-Stream、Stream-Table、Table-Table、GlobalKTable join；co-partition、窗口、外连接、迟到数据，版本相关语义。 | 实验 | EventTimeLab.java、EventTimeLabTest.java | labs/10-streams/README.md | 四类连接 | TopologyTestDriver 四类连接通过 | NOT RUN | Broker 多分区错配和 Stream–Stream 外连接待验收 |
| 10.05 | Event time、processing time、stream time、TimestampExtractor、tumbling/hopping/sliding/session windows、grace、suppression（适用时）。 | 实验 | EventTimeLabTest.java、WindowTypesLabTest.java | labs/10-streams/README.md | 事件时间提取，窗口与宽限期、收窗输出 | 四类窗口、迟到处理、会话合并、suppression 均通过 TestDriver | PASS | 单任务拓扑语义测试 |
| 10.06 | State Store、RocksDB、changelog、restore、standby replica、缓存与本地状态；Interactive Queries 与远端实例路由。 | 实验 | OrderAnalytics.java / OrderAnalyticsTest.java | mvn verify | 按订单 ID 聚合并过滤空值 | 见测试记录 | NOT RUN | 部分覆盖 |
| 10.07 | processing.guarantee=exactly_once_v2、任务迁移、状态恢复、异常处理、内部 Topic、应用重置（停应用后执行）。 | 实验 | OrderAnalytics.java / OrderAnalyticsTest.java | mvn verify | 按订单 ID 聚合并过滤空值 | 见测试记录 | NOT RUN | 部分覆盖 |
| 10.08 | Processor API、自定义处理与 punctuation、TopologyTestDriver、真实 Kafka 集成测试。 | 实验 | OrderAnalytics.java / OrderAnalyticsTest.java | mvn verify | 按订单 ID 聚合并过滤空值 | 见测试记录 | NOT RUN | 部分覆盖 |
| 11.1 | Connect 架构：Connector 定义任务；Task 实际执行；Worker 运行环境；SourceRecord/SinkRecord、Source/Sink、Converter 与 SMT。实现自定义轻量 Source/Sink 或 FileStream 隔离实验，勿把 FileStream 当生产方案。 | 配置 | infra/compose.yaml、connectors/ | start-dev.ps1 + verify-order.ps1 | Connect 以独立 Topic 发布原始 CDC 与 Outbox | 见测试记录 | NOT RUN | 部分覆盖 |
| 11.2 | Standalone/Distributed、group.id、config/offset/status 内部 compacted topics、REST 管理、plugin.path 与插件隔离、任务迁移。两 Worker 安装相同插件；测试注册/暂停/恢复/重启/状态查询。 | 配置 | infra/compose.yaml、connectors/ | start-dev.ps1 + verify-order.ps1 | Connect 以独立 Topic 发布原始 CDC 与 Outbox | 见测试记录 | NOT RUN | 部分覆盖 |
| 11.3 | CDC：MySQL Binlog ROW/FULL、事务边界、Snapshot 一致性、position/GTID、保留期、缺失日志后的恢复限制；对比 PostgreSQL WAL 概念。 | 配置 | infra/compose.yaml、connectors/ | start-dev.ps1 + verify-order.ps1 | Connect 以独立 Topic 发布原始 CDC 与 Outbox | 见测试记录 | NOT RUN | 部分覆盖 |
| 11.4 | Debezium：MySQL Connector 通常单 Task；配置 database.server.id、topic.prefix、snapshot.mode、schema history；before/after/source/op/ts_ms、r/c/u/d、tombstone；Source Offset 与 Kafka Consumer Offset 区别；恢复及 replay 风险。配置 CDC MySQL→Kafka→JDBC sink/Java sink，验证 insert/update/delete/snapshot 及 worker failover。 | 配置 | infra/compose.yaml、connectors/ | start-dev.ps1 + verify-order.ps1 | Connect 以独立 Topic 发布原始 CDC 与 Outbox | 见测试记录 | NOT RUN | 部分覆盖 |
| 11.5 | Registry：独立 REST 服务、_schemas、subject/version/id、TopicNameStrategy、缓存；BACKWARD/FORWARD/FULL 与 TRANSITIVE/NONE；新读旧/旧读新；数据库 schema history 不是消息 Registry。验证兼容和不兼容注册、缓存与不可达情况。 | 实验 | scripts/schema-evolution.ps1 | pwsh -File scripts/schema-evolution.ps1 | 兼容版本可注册，不兼容版本返回 409 | 见测试记录 | NOT RUN | 部分覆盖 |
| 11.6.1–5 | Avro/Protobuf/JSON Schema：Avro writer/reader resolution/default、ZigZag/Varint、GenericRecord/SpecificRecord、Maven .avsc 生成；Protobuf field number/wire type/reserved/unknown fields、.proto 生成；JSON Schema required/properties/additionalProperties、验证不等于编码。经典 Confluent framing 为 magic byte + 4 字节 ID + payload（Protobuf 还含 message indexes）；使用实际版本验证。三种格式用不同 Topic，不混写。对比压缩前后字节、吞吐、CPU/GC，不预设谁最快。 | 待实现 | — | — | 见需求书 | — | NOT RUN | 待实现 |
| 11.7.1 | 整体数据流：MySQL→Binlog→Debezium Task→SourceRecord→Converter→Producer→Kafka→Deserializer→Consumer；Registry 是 schema 查询/注册服务，不转发业务数据。 | 配置 | infra/compose.yaml、connectors/ | start-dev.ps1 + verify-order.ps1 | Connect 以独立 Topic 发布原始 CDC 与 Outbox | 见测试记录 | NOT RUN | 部分覆盖 |
| 11.7.2 | 完整配置：my.cnf、KRaft broker/controller、schema-registry.properties、connect-distributed.properties、mysql-connector.json、Java Properties；区分 Worker 与 Connector 配置。 | 配置 | infra/compose.yaml、connectors/ | start-dev.ps1 + verify-order.ps1 | Connect 以独立 Topic 发布原始 CDC 与 Outbox | 见测试记录 | NOT RUN | 部分覆盖 |
| 11.7.3 | （待学）DDL 全流程：新增可兼容字段、Registry 新版本、GenericRecord 动态解析、SpecificRecord 更新本地 .avsc/重新生成 Class/部署；旧消息回放与默认值验证；不兼容 DDL 需隔离迁移，不盲目重试。 | 实验 | SchemaDdlLab.java、LabOrder.avsc、scripts/verify-cdc-ddl.ps1 | labs/11-connect/README.md | DDL 传播、两版 Avro 双向读取、不兼容拒绝 | 已实测 CDC、Registry、Kafka 字节回放和生成的 SpecificRecord | NOT RUN | Connect AvroConverter 见独立实测，滚动部署待验收 |
| 11.7.4 | （待学）生产可靠性：binlog 保留、schema history、Source Offset 恢复、Registry HA/cache、Connect failover、监控、幂等 sink；Source EOS 仅在版本与插件支持时单独验证，不把普通配置误当 EOS。 | 待实现 | — | — | 见需求书 | — | NOT RUN | 待实现 |
| 11.7.5 | （待学）综合验收：执行 SQL→检查序列化消息和 Registry→消费→写入目标库；故障恢复后对比源/目标状态与事件重复次数。 | 待实现 | — | — | 见需求书 | — | NOT RUN | 待实现 |
| 12.01 | 事件驱动微服务、事件与命令、领域事件、CQRS、Saga/补偿、Outbox/Inbox；明确业务一致性边界。 | 业务 | Orders.java、OrderSaga.java、connectors/outbox.json | scripts/verify-saga.ps1 | 成功订单确认，库存拒绝时模拟支付回退 | CONFIRMED 和 CANCELLED / REVERSED 已实测 | NOT RUN | 共享进程与数据库，章节余项待验收 |
| 12.02 | Topic/Key/分区容量规划，保留与压缩、事件契约、Schema 版本、数据隐私、重放与数据修复。 | 部分实现 | docs/TOPIC-CATALOG.md | scripts/verify-topic-catalog.ps1 | 核对五个业务和投影 Topic 的有效配置 | 五个 Topic 均符合开发基线 | 部分通过 | 生产 SLO 与容量验收待定义 |
| 12.03 | HA、跨集群复制、灾难恢复 RPO/RTO、监控告警、容量与性能压测。 | 部分实现 | CH05/CH12 | scripts/verify-mirror-maker.ps1 | 复制追平、源 Broker 停机、目标接管、冻结写入后按 ID 对账及手动回切 | docs/TEST-RESULTS.md | 部分通过 | 跨故障域、持续反向复制、Schema/ACL、生产 RPO/RTO 待验证 |
| 12.04 | 安全：TLS、SASL/SCRAM（或经验证的机制）、ACL、最小权限、密钥环境变量、独立安全 profile；不得暴露无认证端口至公网。 | 实验 | infra/compose.security.yaml、scripts/verify-security.ps1 | labs/12-security/README.md | TLS、认证和资源 ACL 成功及拒绝路径 | 主机名、密码、Topic、Group 和事务 ID 拒绝均已实测；授权事务可读 | PASS | 独立单节点，SASL/PLAIN over TLS |
| 12.05 | 测试、CI、Compose、运维手册、架构 ADR、正常和故障演练。 | 配置 / 实验 | .github/workflows/ci.yml、docs/ADR.md | docs/OPERATIONS.md | Maven、Compose、Registry 与业务演练 | 本机验证及诊断见 TEST-RESULTS.md | 部分通过 | GitHub 托管执行待验；Kubernetes/Strimzi 可选 |

## 学习档案补充验收

| 档案条目 | 实验入口 | 当前边界 |
|---|---|---|
| §2.3、§15.4 分区扩容 | labs/dossier-p0/README.md | 验证 8→16 路由和旧记录留存；持久化版本保护见 scripts/verify-ordered.ps1 |
| §3.5、§15.4 Offset Reset | labs/dossier-p0/README.md | 验证有效提交与三种过期重置策略，已验证 Outbox 两条批量恢复及 offset-health 过期告警，持续采集与生产回填待实现 |

| 档案补充条目 | 实验入口 | 当前证据及限制 |
|---|---|---|
| §9.5、§9.7、§15.4 事务 Pipeline | labs/09-transactions/README.md | Kafka 实测 LSO 阻塞、原子 offset、Abort 重放、producer fencing，以及独立 JVM 强制退出后由 Broker 超时恢复 |

| 档案补充条目 | 实验入口 | 当前证据及限制 |
|---|---|---|
| §5.4、§15.4 两 Broker 故障与 minISR | scripts/verify-min-isr.ps1 | RF=3、minISR=2 的分离角色实验通过：ISR=2 可靠写入，ISR=1 拒绝、旧数据可读，ISR=3 恢复 |

| 档案补充条目 | 实验入口 | 当前证据及限制 |
|---|---|---|
| §10.3、§10.6、§15.4 Streams 状态迁移 | scripts/verify-streams-restore.ps1 | 改 Key 后验证 repartition 和 changelog，杀死 A 后 B 接管并将同一客户累计值从 2 增到 3；RocksDB standby 接管和干净重启可用 -Standby / -Restart 实测，目标分区无二次回放 |

| 档案补充条目 | 实验入口 | 当前证据及限制 |
|---|---|---|
| §7.1、§12.B、§15.4 支付结果未知 | scripts/verify-payment-outcome.ps1 | Mock 扣款后丢响应保留 PENDING，Kafka 重投不重复扣款，查询后转 CONFIRMED；Provider 未收到请求时按原键补发 |

| 档案补充条目 | 实验入口 | 当前证据及限制 |
|---|---|---|
| §11.2、§11.4、§15.4 Connect Worker failover | scripts/verify-connect-failover.ps1 | 强制终止任务所在 Worker，raw-cdc 迁移，停机后写入的测试订单通过 binlog 插入事件进入投影，持久化 Source Offset 前进；binlog 清理后恢复与 Source EOS 见独立验收 |

| 档案补充条目 | 实验入口 | 当前证据及限制 |
|---|---|---|
| §12.11.4、§15.4 CDC 假健康检测 | scripts/check-cdc-health.ps1、scripts/verify-cdc-health.ps1 | 实测 FAILED + Lag=0 + 投影逾期，恢复后 RUNNING、投影一致、告警消失；持续采集和仪表板待验证 |

| 档案补充条目 | 实验入口 | 当前证据及限制 |
|---|---|---|
| §12.11.4 CDC 持续采样与仪表板 | infra/compose.monitor.yaml、scripts/monitor-cdc.ps1 | Prometheus 对真实故障触发并清除两条告警，Grafana 已配置并读到投影指标；通知与自动探针待实现 |

| 档案补充条目 | 实验入口 | 当前证据及限制 |
|---|---|---|
| §3.1、§3.2、§3.6 消费组与 Rebalance | labs/03-consumer-groups/README.md | 实测组内分区独占、四成员三分区、组间回放独立、Range 撤销三个与 CooperativeSticky 撤销一个，以及接手时从提交位置继续 |
| §6.3、§6.4、§15.4 DB 提交后崩溃 | labs/dossier-p0/README.md | 独立 JVM 崩溃与 Kafka 重投实测，单次 DB 副作用；单分区实验 |
| §10.4 Join 分区对齐 | labs/10-streams/README.md | 真实 Broker：拒绝数量不匹配，等数量错路由无法合并，同 Key 同分区成功 |
| §7.3–7.5 Retry Topic | labs/07-reliability/README.md | Abort 保留源提交位置，Commit 原子转移，同 Key 在抖动延迟下 v2 先完成 |
| §7.4、§7.6 DLT 不可写 | scripts/verify-dlt-outage.ps1 | Spring 发布失败未提交；恢复后相同消息进 DLT 并提交 |
| §11.7.4、§15.4 Source EOS | scripts/verify-source-eos.ps1 | EOS 与 -AtLeastOnce 均实测通过。订单和 Source Offset 同一事务，Worker 崩溃后续跑对照展示至少一次模式的重复。详见 labs/11-connect/README.md |
| §8.4、§15.4 N-1 故障分段压测 | scripts/verify-min-isr.ps1 -Benchmark | 同一次实验跑健康、ISR=2 和恢复三个固定速率样本，输出 ACK 吞吐、P95/P99 和资源快照。双故障探测被拒，恢复完整 ISR 并收到 ACK 后结束计时。切换过程中连续压测待实测。 |
| §3.5–3.6 撤销回调与会话过期 | KafkaLab consumer-recovery | Broker 上核对撤销前无提交、撤销后 Offset 1 和接手重读。静态成员超过 poll 上限后保留分配，随后会话过期才移交。 |
| §10.9、num.stream.threads 在线调整 | scripts/verify-streams-restore.ps1 -Scale | 同一实例 1→3→1，组元数据证实分区独占并回收，RocksDB 上的三个客户计数继续 2→3→4。 |
| §11.7.4、§15.4 binlog 清理后重建 | scripts/verify-cdc-binlog-recovery.ps1 | PURGE 后旧 Source Offset 无法续跑。新 Connector 快照恢复当前状态，追加实时 CDC，结果与 MySQL 的主键、金额、币种、版本逐行一致。 |
| §11.7.4 CDC 投影切换 | scripts/verify-cdc-binlog-recovery.ps1 | MySQL 双版本投影，缺数据时拒绝切换，对账后切换，实时 CDC 继续推进。 |
| §15.4 支付定时对账 | scripts/verify-payment-outcome.ps1 -Scheduled | 扫描 MySQL 的 PENDING 意图，已有扣款和未扣款两种均自动确认，每个键只有一笔扣款。 |
| §15.4 支付明确拒绝 | scripts/verify-payment-outcome.ps1 -Scheduled | 定时对账将明确拒绝的意图置为 REJECTED，重复对账保持终态，扣款为零。 |
| §15.4 跨进程支付对账 | scripts/verify-payment-outcome.ps1 -PeerPort | 两个 JVM 并发收到同键请求，均确认，MySQL 一笔扣款。 |
| §15.4 Offset 周期采集 | KafkaLab offset-watch | 本机实测日志起点 1、提交 0 触发告警，提交移到末端 2 后报告恢复。 |
| §15.4 固定回填边界 | KafkaLab dossier-p0 | 两分区固定末端、排除后续实时记录、独立组无提交，均已实测。 |
| §15.4 回填落库 | KafkaLab dossier-backfill | 固定范围重复回放两次，MySQL 持久化去重且排除实时追加。 |
| §15.4 回填切换 | KafkaLab dossier-backfill | 新消费组从双分区回填边界接手，实测写后提交和四行对账。 |
| §15.4 回填接续重投 | KafkaLab dossier-backfill | 关闭未提交的实时消费者后从边界重读，MySQL 防重后再更新组提交。 |
| §15.4 多分区连续提交 | KafkaLab dossier-p0 | 双工作线程分开计算，Broker 保存 1/3，重读仅限失败分区，恢复为 3/3。 |
| §11.7.3 Connect AvroConverter | scripts/verify-cdc-avro-converter.ps1 | 独立环境实测两版 Schema 注册、Kafka Avro 消费、新字段默认值，以及真实不兼容 DDL 触发 HTTP 409 且未追加记录。 |
| §11.7.3 不兼容 DDL 重启 | scripts/verify-cdc-avro-converter.ps1 | 实测保存进度后 Task 重启重新收到 409，原 Topic 和 Schema 版本数核对通过。 |
| §11.7.3 Reader 版本交接 | scripts/verify-cdc-ddl.ps1 | 同组 V1 提交 2，V2 SpecificRecord 接手续读并提交 4，双 Writer 版本继续兼容。 |
| §11.7.3 Reader 重叠发布 | scripts/verify-cdc-ddl.ps1 | 双分区同组同时运行 V1/V2，确认混合版本读取和提交后接管。 |
| §11 JSON Schema / Protobuf | scripts/verify-cdc-avro-converter.ps1 -Format | 两个格式均实测 Connect 序列化、两版注册和消费读回。格式特有兼容性规则待实测。 |
| §11 非 Avro 兼容性 | scripts/schema-evolution.ps1 -Format | JSON 与 Protobuf 的新增字段及字段类型变更对照均经 Registry 实测。 |
| §11.7.3 独立进程 Reader 接续 | scripts/verify-cdc-ddl.ps1 | V2 新 JVM 从 V1 提交位置接续并验证 Broker 提交；跨 JVM 重叠仍待验。 |
| §11.7.3 跨 JVM 重叠发布 | scripts/verify-cdc-ddl.ps1 | 两进程组内重叠，V2 在 V1 退出前提交，退出后接管并提交。 |
