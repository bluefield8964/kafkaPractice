# 本机验证记录

日期：2026-11-24。环境为 Windows 11、PowerShell 7、Oracle JDK 26、Maven 3.9.15 和 Docker Desktop Linux 引擎 29.2.1。Maven 编译目标是 Java 21。

| 检查 | 实际结果 | 状态 |
|---|---|---|
| `mvn -B -ntp -pl order-service,producer-consumer-labs -am clean verify` | 订单、事件契约、原生 Kafka 实验模块编译及打包成功 | PASS |
| 启动 MySQL 单服务 | MySQL 8.4.9 容器 healthy，订单表初始化完成 | PASS |
| 订单 API 无效金额 | 初测在连接数据库之前启动事务，缺少数据库时返回 500。将事务入口移到参数验证之后，复测返回 HTTP 400 | PASS |
| `POST /orders` 创建订单 | HTTP 201；按返回的订单 ID、事件 ID 和金额关联查询，MySQL 中有一条匹配的订单和 Outbox 记录 | PASS |
| 开发与 HA Compose 配置解析 | `docker compose -f <file> config --quiet` 返回 0 | PASS |
| `pwsh -NoProfile -File scripts/test-all.ps1` | 全 Maven reactor 成功，Streams TopologyTestDriver 测试 1 项通过，开发 Compose 配置有效 | PASS |
| CDC 目标表 UPSERT SQL | MySQL 返回金额 2.00、版本 2，随后回滚测试行 | PASS |
| 开发环境与 Connect 注册 | 四个服务 healthy，outbox 和 raw-cdc 的 connector 与 task 均 RUNNING。本地构建 Connect 镜像，并修复注册后状态短暂返回 404 的竞态 | PASS |
| Kafka CH02 分区回放 | 两条同 Key 消息在分区 2、offset 0–1，连续回放两次结果一致 | PASS |
| Kafka CH09 事务隔离 | read_uncommitted 读到 aborted 和 committed；read_committed 只读到 committed | PASS |
| Schema Registry Avro 兼容性 | 注册两个兼容版本，拒绝新增无默认值字段的版本，HTTP 409 | PASS |
| 订单与 CDC | 在领域事件和原始 CDC Topic 都找到同一新订单；目标表验证插入、更新和删除 | PASS |
| Saga 成功与补偿 | 12.34 TWD 确认为 CONFIRMED，两项 ACCEPTED；1000.01 TWD 为 CANCELLED，库存 REJECTED，支付 REVERSED | PASS |
| 重复投递 | 将同一取消订单的原始事件再发送两次，等待支付与库存组 lag 清零。仍只有两条动作记录和三条 Outbox 记录，支付仍为 REVERSED | PASS |
| CH07 重试、DLT、修复重放 | 临时错误两次失败后成功，永久错误、无效 JSON 和错误 UTF-8 字节进入 DLT，修复重放两次均完成 offset 提交，每个 UUID 仍只有一条 MySQL 记录。带重放标记的死信被拒绝，返回 HTTP 409 | PASS |
| 真实 Streams | 以 read_committed 从 commerce.analytics.order-deliveries 读到订单 ID 和计数 1 | PASS |
| 三节点 KRaft 故障与恢复 | 停止 broker2，quorum leader 从 2 变 1，分区 1 leader 从 2 变 3；各分区 ISR 从 3 缩至 2，启动 broker2 后恢复至 3 | PASS |

"pwsh -NoProfile -File scripts/test-all.ps1 -Live" 含 CH07 的完整开发环境验收以退出码 0 完成。CH07 的重复重放 offset 检查也通过了单项复测。

仍待实现或扩展的需求包括拆分独立支付和库存进程、跨服务补偿命令、非阻塞 retry topic、性能实验、双 Connect Worker、独立数据库 CDC 下游同步、Schema 格式对比及 TLS/SASL/ACL。逐条范围见 COVERAGE.md。

## 学习档案 P0 补充

mvn -q -pl producer-consumer-labs compile exec:java "-Dexec.args=dossier-p0" 在本机 Kafka 通过。8→16 后同一 Key 从分区 4 改投分区 12，两条记录各自独立读回。新 latest 组从末尾开始，有效提交优先于 latest，无提交的 none 组抛出预期异常。此次验收运行了新增实验，完整 -Live 套件待复跑。

## 2026-12-05 学习档案 P0 回归

scripts/test-all.ps1 -Live 完整复跑退出码为 0。v3、v2、v3 到达时只应用 v2、v3 各一次；过期提交 0 低于日志起点 1，earliest、latest、none 均符合预期。从原 MySQL Outbox 向独立 Topic 恢复单条事件，读回验证订单 Key、事件 ID 和原始 payload。版本暂存为内存教学实现，保留窗口告警与批量恢复尚未验收。

## 2026-12-05 后续 P0 验收

- 持久化版本暂存：v1 后收到 v3，MySQL 中 v3 为 Pending；结束 worker 进程后 Pending 仍在，启动新进程并发送 v2 与重复 v3，最终应用版本为 3，三个版本各一条记录。首次 40 秒超时，消费组仍在重平衡；调整验收预算至 75 秒后复测通过。
- 完整 -Live 套件包括上述持久化实验的常规路径，退出码 0。
- Offset 监测：实测 commit=0、start=1、end=4，输出 headroom=-1 与 EXPIRED，命令退出非零。
- 批量 Outbox：两笔订单分别从原 Outbox 读出，在隔离恢复 Topic 验证 Key、事件 ID、原内容和条数。
- 连续提交：101 失败时提交停在 101；重开消费后见到 101–103，补齐后推进至 103 之后。此实验验证 Kafka offset 边界，尚待结合真实数据库提交后、Kafka 提交前的崩溃窗口。

## CH09 Consume–Transform–Produce

- 本机 Kafka 上打开事务时，LSO=29，read_uncommitted end=31，后写记录 offset=30。Abort 后该记录可见，事务输出不可见。
- 事务中止保留已提交的输入 offset，重建消费者会读回源记录。重试提交后，输出可见，输入 offset 前进一条。
- 复用 transactional.id 的新 Producer 接管后，旧 epoch 的提交被拒绝；read_committed 只读到新 Producer 提交的记录。
包含 transactional-pipeline 的完整 Live 套件退出码为 0。复跑观察到 LSO=42，read_uncommitted end=44，后写记录 offset=43。
独立 JVM 登记输出与输入 offset 后强制结束，Broker 超时回收时 LSO 从 60 推进到 63。遗留输出不可见，后写记录恢复可见，消费组重新读到 input offset 8。
包含独立 JVM 超时恢复的完整 -Live 套件退出码 0，复跑观察到 LSO 76 → 79，并重读输入 offset 12。

## CH05 RF=3 和 minISR=2

scripts/verify-min-isr.ps1 -ConfirmLab 退出码 0。三个 Controller 不停机，停止 broker1 后观察到新 Leader 和 ISR=2，acks=all 写入成功；再停 broker3，ISR=1 时返回副本不足，幸存 Leader 可读两条已提交记录。恢复两台 Broker 后 ISR=3，写入恢复，读回三条预期记录，未见被拒绝的写入。故障期间观察到 AdminClient 对已停止 Broker 的 DNS 查询警告。

## CH10 多进程 Streams Task 迁移

scripts/verify-streams-restore.ps1 已单独通过并加入 test-all.ps1 -Live。完整回归退出码 0。两个 JVM 使用相同 application.id，改 Key 后创建三分区 repartition 和 changelog。A 持有聚合分区 1 时计数为 2，强制停止 A 后，B 的 StateRestoreListener 记录该分区从 changelog 读回 2 条状态记录。再发一条新订单，read_committed 输出为 3。此实验使用内存 Store。
支付结果未知验收通过：扣款提交后丢响应，重新发布同一 Kafka Key 且等待组提交，业务仍为 PENDING，账本金额 42.00、只有一笔。重复对账得到 CONFIRMED。仅保存意图、尚未扣款的分支也以同键补发一笔并确认。
包含支付结果未知验收脚本的完整 -Live 套件退出码 0。
CH08 MySQL 背压实测：32 条记录，队列峰值 4/4，暂停/恢复各 8 次，暂停时 80 次 poll，最大间隔 81 ms，消费写入耗时 9741 ms。MySQL 查到 32 条已提交记录，Kafka 的下一消费 offset 为 32。

包含背压实验的完整 -Live 套件退出码 0，复跑峰值 4/4，最大 poll 间隔 82 ms，业务写入耗时 9961 ms。

CH08 固定速率 Producer 基准独立复跑退出码 0。每组 5000 条、512 字节、目标 2000 条/秒、3 分区、acks=all：

| batch / linger | compression | 条/秒 | 平均 ms | P95 ms | P99 ms |
|---|---|---:|---:|---:|---:|
| 16384 / 0 ms | none | 1994.4 | 1.71 | 10 | 15 |
| 16384 / 0 ms | lz4 | 1992.8 | 1.90 | 12 | 15 |
| 65536 / 10 ms | none | 1985.7 | 8.04 | 14 | 16 |
| 65536 / 10 ms | lz4 | 1994.4 | 8.19 | 14 | 17 |
Connect 双 Worker 实测退出码 0：强制终止 connect，raw-cdc 迁移至 connect-peer；停机后创建的订单进入 MySQL 目标投影，对应原始 Kafka 事件 op=c。持久化 Source Offset 从 mysql-bin.000004:257575 推进至 :261671。初测分别遇到 Kafka 读取超时、Connect 延迟重分配和错误地将 resume pos 与消息 source.pos 比较的问题，修正后复跑通过。
停掉实验 peer 并恢复标准单 Worker 后，两个 Connector 及 Task 均 RUNNING，cdc-demo.ps1 复测插入、更新、删除通过。
CH11 DDL：独立 Connector 发出 V1 snapshot (op=r) 与加列后的 V2 binlog insert (op=c, source=mobile)。Avro schema IDs 5/6；Kafka 字节回放后 GenericRecord 双向读取通过，生成的 V2 SpecificRecord 读两版通过，旧版使用默认 source=web，不兼容注册返回 HTTP 409。包含该实验的 -Live 回归退出码 0。
CH12 隔离安全验收退出码 0。授权 worker 生产和消费成功，read_committed 读回已提交事务。错误 TLS 主机名、错误密码及未授权 Topic、Group、事务 ID 分别触发预期错误。容器与临时证书、凭据文件已清理。
CH04 日志存储脚本使用独立 Broker 实测退出码 0。16 条同步写入滚出多个 4 KiB segment，offset/time index 通过只读检查，确认首条 offset=0。调整保留期后 Broker 将 log-start 推进到 16，offset 0 被明确拒绝。压缩后两个 Key 的旧值被移除，updated 保留 latest，deleted 保留 tombstone。
CDC 假健康验收通过：源 Task=FAILED、Kafka Lag=0、9 秒龄订单未投影，检测脚本报 SOURCE_STOPPED 和 PROJECTION_OVERDUE、退出 2。还原配置后 Task=RUNNING，同订单在 17 秒龄时对账匹配，退出 0。初测发现异步配置变更与写入竞争，改为先等待 STOPPED、安装故障配置、重新 RUNNING 后才写入，复测通过。
CDC 监控验收退出码 0：真实 FAILED 且 Lag=0 时 Prometheus 两条告警均 firing，恢复后清除。Grafana Dashboard API 和 Prometheus 数据源代理查询均实测成功。Windows CRLF 导致第一次抓取解析失败，改为 LF 后复测通过。
CH03 consumer-groups 实测退出码 0。三分区 A/B 分配互斥；Range 最大撤销三个分区，CooperativeSticky 撤销一个。A 关闭后 B 接手并从 Offset 1 读取，独立组读取 Offset 0 和 1。两种策略均实测四成员时一成员空闲。初测在接手稳定前发布，观察到未提交记录重读；验收改为等待稳定后再发布，以隔离提交位置验证。
CH03 协议扩展重新执行，退出码 0。Kafka 4.0 Broker 下，consumer group 使用服务端 uniform 分配三个分区给两个成员。独立 classic group 的静态非 leader stable-b 重连后仍在 generation 2，保留原分区，leader 未收到撤销回调。
P0 db-commit-crash 单项退出码 0：独立 JVM 在 MySQL 事务提交后主动以退出码 23 强制结束；余额为 10，Kafka 提交位置为 0。重建消费者再次读取 offset 0，Inbox 防重保持余额 10，随后 Kafka 提交位置为 1。
P0 verify-ordered.ps1 -ExpandLab 退出码 0。8→16 后 v1 留在分区 3，v3 移至分区 11。v2 缺失时 MySQL 保持 applied_version=1 和 v3 Pending；发布 v2 和重复 v3 后应用版本到 3，三个版本各一条。初测新分区发现受默认 metadata 刷新周期影响，隔离 Worker 设置为 1 秒后通过。
CH10 EventTimeLabTest：五条测试通过，覆盖滚动窗口 10 秒边界与 2 秒宽限期、Stream–Stream、Stream–Table、Table–Table 和 GlobalKTable。全项目 Maven verify 退出码 0。
CH10 WindowTypesLabTest 四项通过：业务时间提取与跳跃重叠、滑动时间差、迟到会话桥接合并、墙钟不触发 suppression 而 stream time 收窗后发最终计数。
CH10 CopartitionLab 真实 Broker 退出码 0：Admin 启动前检查拒绝 3 对 2；3 对 3 但人为拆分同 Key 时，两侧输入均提交且输出为零；默认路由同分区后读到 created:paid。首次尝试未观察到 Streams 原生启动拒绝，改为显式预检，并等待扩容元数据传播。
CH07 nonblocking-retry 本机 Kafka 实测退出码 0：中止转移的消息不可见、源 Offset 保持 0；提交后 Offset=1，源组先处理 v2，延时 3827 ms 后 Retry 处理 v1，read_committed 核对输出 v2、v1。
CH07 verify-dlt-outage.ps1 实测退出码 0。独立 worker 的 DLT 不存在，观察到死信发布失败且源提交仍是 1；创建 DLT 后原事件 Key 可读，源提交推进到 2。
含 DLT 不可写、非阻塞 Retry、DB 崩溃、扩容顺序及 Join 分区实验的完整 test-all.ps1 -Live 本机复跑退出码 0。
CH11 Source EOS 与 -AtLeastOnce 对照均退出 0。Kafka 4.1.0 的协调器日志在恢复前后均能读取到 PrepareCommit 同时包含订单和 Source Offset Topic。SIGKILL 后恢复按序读到预期的两个订单，binlog 位置 513→592。至少一次组保留旧 checkpoint 后强杀，恢复读到 4 条记录，第二个订单连续出现两次。两组均完成隔离环境清理。
CH04 扩展存储实验实测退出码 0。关闭时间保留后将 retention.bytes 设为 8192，分区 log-start 从 0 推进到 12，offset 15 最新记录仍可读。首次 compaction 保留 tombstone，经过 15 秒保留期并补写新 segment 后，读回仅有 updated=latest，deleted 的 tombstone 和旧值均已清除。隔离 Broker 已清理。
CH04 加入 segment.ms 对照后全脚本退出码 0。两组均使用 1 MiB segment，只缩短实验组的 segment.ms，追加第二条记录后仅实验组新增以 offset 1 为基准的 segment。容量保留与 tombstone 到期回归通过。
CH05 机架感知及分区重分配实测退出码 0。四个 RF2 分区均跨两个逻辑机架。分区 0 初始副本为 3、2，停止 broker2 后 ISR=3 且分区 0 出现在 URP 查询，重启后退出 URP。重分配后副本和 ISR 为 3、1，原首条记录相同。首次脚本用错 CLI 完成文案，改为匹配 Kafka 4.0 实际输出后完整复测通过，隔离项目已清理。
CH05 首选 Leader 实测退出码 0，机架感知和副本重分配同次回归通过。初始三个分区分别由 broker1、broker2、broker3 领导。分区 0 的 broker1 停机后，Leader=2、ISR=2,3。broker1 恢复后 Leader 仍是 2、ISR=2,3,1。显式 preferred 选举后 Leader 回到 1，ISR 保持三副本。
CH05 独立 Controller 多数派实验实测退出码 0。关闭 controller1、controller2 后，三 Broker 容器仍运行，quorum 查询超时，新 Topic 创建被拒；显式分区/offset 仍能读回停机前提交的记录。重启 Controller 后选出 quorum Leader，新建 Topic 并再次读回基线。排查中发现 Broker 可能返回缓存的旧 Leader ID，且故障窗口内 Topic describe 也可能超时，脚本改用存活容器、创建请求和直接消费验收。
CH08 N-1 分段压测实测退出码 0。每阶段 8000 条、目标 1000 条/秒、512 字节、acks=all、幂等。健康 999.0 条/秒，P99 239 ms。单 Broker 停机后 998.8 条/秒，P99 51 ms。恢复 999.0 条/秒，P99 24 ms。三个阶段均记录 CPU、内存、累计网络和块 I/O；双故障单次探测 0 ACK、1 拒绝，客户端总时长 3011 ms。从启动节点到 ISR=3 且探测收到 ACK 耗时 15756 ms。压测 Topic 末端 offset=24000，另一个探测 Topic 确认被拒写入没有出现。单次本机数据含启动与热身影响。
CH03 四种分配策略整套实测退出码 0。单 Topic 三分区，Range、RoundRobin、Sticky 最大撤销 3，CooperativeSticky 最大撤销 1。两个 Topic 各 3 分区，Range=2/4，RoundRobin=3/3，Sticky=3/3。Sticky 增加第三成员后为 2/2/2，正好两个分区转给新成员。consumer uniform 与 classic 静态重连一并回归通过。
CH03 consumer-recovery 本机实测退出码 0。Revocation checkpoint: offsets 1 persisted for all partitions; new owner read [1:pending] Static session expired: survivor took all partitions after 7799 ms, generation 1 -> 2
CH08 producer-limits 实测退出码 0。8 KiB 记录在 max.request.size=2 KiB 的客户端和 max.message.bytes=4 KiB 的 Topic 分别触发 RecordTooLargeException，两者 record-retry-total 均为 0。两套 Producer 后续各写一条正常记录，读回 offset 0、1，末端为 2。
CH09 ACK 丢失实验实测退出码 0。两组在转发器断连接前确认 log end=1 且 send 未完成，断开后各自动重试 1 次。关闭幂等时 ACK offset=1，日志含 offset 0 和 1 两条，开启后 ACK offset=0，日志只有 offset 0。隔离 Broker 和卷已清理。
CH09 幂等批次头实测退出码 0。两组 ACK 丢失对照回归通过。关闭幂等的两个批次 PID/epoch/sequence 均为 -1；开启幂等组在重试后发送下一条独立消息，以 Broker 日志核对两个批次的 PID 和 epoch 相同，sequence 为 0、1。
CH12 CI 配置在本机通过 actionlint 1.7.12。默认 test-all.ps1 退出码 0，Maven verify 和九组 Compose 配置检查通过；安全配置结构检查使用 --no-interpolate，因为实跑时由安全脚本生成临时环境。独立空 Kafka/Registry 启动后注册两版 Avro Schema，再确认不兼容版本 HTTP 409，退出码 0 并清理。GitHub 托管 Runner 未执行，本地仓库无远端。
本机 test-all.ps1 -Live 完整清单复跑退出码 0，覆盖新增的 consumer-recovery、producer-limits，以及订单、CDC、Saga、重试、Streams 恢复、事务和背压等现有场景。独立故障脚本的结果按各章记录。
CH10 RocksDB standby 与冷恢复模式均实测退出码 0。目标分区 1 仍归 A 时，B 已加载 standby changelog 并建好本地 RocksDB。强杀 A 后 B 接管分区 1，无该分区主动回放即把计数从 2 推到 3。默认内存 Store 冷恢复回归仍读 changelog 并输出 3。
CH10 RocksDB -Restart 模式本机退出码 0。首个 JVM 正常关闭后，三个分区的 RocksDB CURRENT 文件均仍在。第二个 JVM 使用相同 application.id 和 state.dir，接管三个分区并将三个客户计数从 2 增到 3，未记录主动 changelog 回放。
CH10 -Scale 实测退出码 0。通过 Broker 消费组成员和 repartition assignment 核对，同一 JVM 由一个线程领三个分区，扩到三个线程各领一个，再缩回一个线程接管三个分区。三个客户在各阶段输出 2、3、4。
CH08 三分区并发慢写及单分区回归均退出码 0。三分区各提交 32 行和下一 Offset 32，共 96 行，三个 MySQL 写线程同时在途。每分区队列峰值 4/4，合计暂停和恢复各 24 次，最大 poll 间隔 161 ms，总耗时 10274 ms。
CH08 backpressure-lock 及两种正常模式回归均退出码 0。MySQL 分区 0 首条记录出现一次 1205，同窗口其余两个分区已提交数据库行，Kafka 组提交为空。释放锁后各分区持久化 32 行，下一 Offset 均为 32。故障轮单分区队列峰值 4/4，最大 poll 间隔 105 ms。
CH08 backpressure-disconnect 退出码 0。仅终止分区 0 的写线程连接，写前探测实际返回 08S01；其余两个分区的 MySQL 进度已前进，Kafka 组提交仍为空。重连后恢复，三分区各 32 行且下一 Offset 均为 32；队列峰值 4/4，最大 poll 间隔 86 ms。锁超时、三分区正常以及单分区正常模式均回归通过。
CH11 binlog 缺失重建实验退出码 0。隔离 MySQL 清除旧 Source Offset 引用的日志，旧 Connector 因缺日志失败。新快照反映更新和新增，已删除订单未进入新投影；后续实时 insert 到达后，新投影三行与 MySQL 逐行对账成功。首次运行碰到新 Connector 状态尚未发布的短暂 404，加入轮询处理后完整复测通过，隔离资源已清理。
CH11 持久化投影切流实测。缺少一条实时记录时条件更新拒绝切流，活动投影保持两行。补齐后切换到与源表一致的三行投影，后续实时 CDC 使活动投影增至四行。旧投影可独立查询，隔离容器已清理。
支付定时对账实测。单独启动启用扫描的订单服务，禁用该实例的 Kafka Listener。脚本写入两种 PENDING 状态，扫描自动确认两笔，MySQL 核对每个键正好一笔 42.00。Maven package 和脚本均退出 0。
支付拒绝分支实测通过。应用 MySQL 迁移后打包，启动启用扫描的订单服务。已扣款和未收到请求两条意图均确认，每个键各一笔扣款。明确拒绝的意图进入 REJECTED，重复调用对账仍为终态，扣款为零。
支付跨进程对账实测退出码 0。两个独立订单 JVM 连接同一 MySQL，脚本为没有扣款的意图并发发起两次对账。两个请求均返回 CONFIRMED，核对流水仅有一笔 42.00。测试 JVM 已停止。
Offset Watch 健康采样退出 0。独立 Topic 实测提交 0、日志起点 1 时输出 ALERT EXPIRED，实验组重置到末端 2 后下一轮输出 RECOVERED，后续健康采样未重复告警。保存日志包含 6 轮，试验收尾状态未保留。
P0 固定回填边界实测退出码 0。两个分区各收录一条历史记录，排除快照后追加的实时记录，独立回填组无提交。初次测试提前写入回填数据影响了连续提交实验的固定记录数，调整执行顺序后整套 dossier-p0 通过。
P0 dossier-backfill 本机实测双分区重复回放，MySQL 恰有两条历史记录，无实时记录或重复行。dossier-p0 单独回归退出码 0。
P0 回填接续实测。历史结果确认后才初始化新组，两个分区均从边界接续。写入 MySQL 后提交，Broker 记录下一 Offset，最终历史与实时各两行。
P0 回填接续的写后未提交实测。关闭首个实时消费者后，两分区提交仍在回填末端。新消费者重读相同范围，MySQL 仍为历史两行、实时两行，Broker 保存新的下一 Offset。
P0 多分区连续提交实测。dossier-p0 退出 0，Broker 初次提交分别为 1 和 3，重启后只读到失败分区的 middle、last，恢复后两分区均为 3。
CH11 Connect AvroConverter 实测退出 0。修正 Avro 命名空间前缀后注册 Schema ID 1 和 2，消费端解码旧快照及 DDL 后的新记录，Registry 新字段默认值为 web，隔离资源清理完成。
CH11 真实不兼容 DDL 实测。必填 id 改名 order_id 后的插入触发 Registry HTTP 409，Connect Task FAILED。Registry 仍只有 ID 1、2 两版，Kafka 末端 Offset 仍为 2。此前两条 Avro 记录均已解码，隔离容器及卷已清理。
CH11 不兼容 DDL 重启实测退出 0。先保存 Source Offset 再引入不兼容写入，Task 重启后新日志仍出现 409，Registry 版本数保持 2，Kafka 末端 Offset 保持 2。重启请求补充 application/json 后通过。
CH11 Reader 版本交接实测退出 0。真实 CDC DDL 生成两版 Avro，V1 Reader 消费两版后提交 2。V2 Reader 接手同组从 2 读到两版消息，验证 web/mobile 后提交 4。
CH11 两个 Reader 重叠上线实测退出 0。同组 V1/V2 分配到不同分区，各自读取两版 Writer Schema。退出 V1 后 V2 在分区 1 从 Offset 2 接续。顺序替换回归同次通过。
CH11 JSON Schema 和 Protobuf 直出均实测退出 0。各自注册 ID 1 和 2，消费工具读回两条 CDC 消息，Registry 类型分别为 JSON 和 PROTOBUF。两种格式的兼容检查在本实验配置为 NONE。
三格式参数化后的 Avro 回归退出 0。另一次复测中，首次 Registry 拒绝后，重启在重放改名 DDL 时因恢复的 schema history 已含改名而抛出解析错误。验收核对限定为该 DDL 的两种失败路径，同时检查 Registry 版本与 Kafka 末端均保持为 2。
Registry 兼容性脚本 AVRO、JSON、PROTOBUF 三模式均退出 0。各接受两版并以 HTTP 409 拒绝第三版，版本列表仍为 1、2。
CI 三格式兼容性步骤已接入 push 与 pull_request 工作流。actionlint 1.7.12 及本机相同脚本循环均通过。GitHub 托管 Runner 尚未执行。
手动 Live CI 新增三种 CDC Converter 隔离实测入口，工作流通过本机 actionlint 1.7.12。三种底层脚本的独立本机结果见 CH11 记录，托管 Live 作业待运行。
CH11 独立 JVM 顺序替换实测退出 0。V1 提交 2 后，V2 子进程从 2 读到旧版与新版，父进程通过 Admin 核对 Kafka 保存的下一 Offset 为 4。同 JVM 双 Reader 重叠实验回归通过。
CH11 双 JVM 重叠发布实测退出 0。V1 和 V2 同时消费同组不同分区，均读两版 Schema。V1 存活时查到 V2 已提交 2，退出后 V2 接手分区 1 从 2 读并提交 3。顺序替换回归通过。

CH12 MirrorMaker 2 隔离实测。两个 KRaft Cluster ID 不同。源端组提交位点 2，目标端同组在镜像 Topic 上确认位点 2。复制进程停止时，追加 shipped 后目标末端位点仍为 3。重启至目标末端位点 4 的观测时间为 13,805 ms。目标分区按序读取 created、paid、packed、shipped。目标组禁用自动位点回退后只读到 packed、shipped。

CH12 源 Broker 强制停机接管，脚本退出码 0。停止复制后，源端确认 in-transit，源分区末端位点 5，目标末端位点 4。SIGKILL 后检查源服务已退出，目标组从已同步位点 2 只读到 packed、shipped，在目标分区写入 created-on-target 并从位点 4 读回。发出停机命令到目标端读写验证完成耗时 11,094 ms。接管时目标缺少一条源端已确认的记录。独立实验容器及数据卷均已清理。

CH12 回切与对账，最终脚本退出码 0。源端恢复后，两边各补一条独有事件，重跑写入零条，两个快照各有六个唯一事件且尾部顺序不同。确认目标组提交位点 4，按已处理公共前缀重置旧主位点后，实读 in-transit、created-on-target、created-after-failback。隔离容器和卷已清理。

CH12 Topic 目录核对脚本退出码 0。对默认开发 Broker 的五个 Topic 读取分区数、RF 和有效 Topic 配置，均匹配 3 分区、RF1、minISR 1、七天保留、无容量保留上限、delete 和 1048588 字节批次上限。

CH02 topic-admin 实跑退出码 0。2→4 成功，回降到 2 被 Broker 拒绝；cleanup.policy 从 delete 增量改为 compact，retention.ms 保持 3600000。临时 Topic 在 finally 删除。

CH03 consumer-commits 实跑退出码 0。手动组读取后 Broker 无位点，commitSync 后为 1，commitAsync 成功回调及 Broker 位点为 3。自动组无业务处理也提交到 3。

CH03 consumer-recovery 实跑退出码 0。正常交接对三个分区提交位点 1，新成员只读待处理消息。静态成员会话过期后存活成员接管，旧成员恢复 poll 收到两个原有分区的 onPartitionsLost，Broker 无该组提交。控制线程 wakeup，消费线程收到 WakeupException 并关闭。

CH02 offset-lookup 退出码 0。两分区起点 0/0、末端 2/1，相同时间查询命中 1/0，晚于最新时间返回 null。seek 实际重读 paid，已有提交 1 优先于 earliest/latest，新组 latest 从末端 2 开始。

CH02 partition-routing 退出码 0。Java 客户端 4.1.2，默认同 Key 在分区 0 的位点 0/1，自定义写入分区 1 的位点 0，显式指定分区 0 时写入位点 2，九条无 Key 小批次均落到分区 0。

CH06 async-order 实跑退出码 0。分区 0 Offset 0/1 按 CREATED、PAID 读取，两线程按 PAID、CREATED 完成，单线程按 CREATED、PAID 完成。

CH06 两种提交顺序实测均退出码 0。先提 Kafka 后强制退出，同组从 1 接续且余额为 0，seek 回 0 能读到原记录。先提 MySQL 强制退出，重启重读 0，Inbox 防重后余额保持 10 并提交 1。

CH07 producer-limits 回调扩展实测退出码 0。客户端与 Topic 尺寸拒绝均零重试，回调与 Future 的异常一致。正常记录回调确认位点 0/1 并读回。不存在的 Topic 在 max.block.ms=1500 后报告元数据超时。

CH07 verify-producer-retry 扩展实测退出码 0。持续屏蔽 Produce 响应时，50/350 ms 退避分别观察到 4/3 次请求，首次间隔 1172/1459 ms，超时回调 4202/4199 ms，日志各一条；原两组单次 ACK 丢失及批次头对照通过，独立容器和卷已清理。

CH08 consumer-fetch 实测退出码 0。首次拉取 24/706 ms；max.poll.records=1 时仍拉取 8264 字节；单分区及全请求 1500 字节两组实测最大拉取 2066/1033 字节；双 700 字节限制下首批返回 1033 字节。

CH08 MySQL 整体停机背压脚本退出码 0。隔离数据库已停止，三个分区均暂停，无完成写入或 Kafka 提交。重启后各写入 32 行并提交下一位点 32，最大积压 4/4、暂停中 137 次 poll、最长 poll 间隔 84 ms。隔离容器和卷已清理。

CH08 hot-key 退出码 0。相同 60 条记录，均衡 20/20/20 耗时 646 ms，热点 60/0/0 耗时 1833 ms，每条模拟 30 ms；ACK、Broker 位点与消费计数一致。

CH08 db-batch 实跑：两组处理同一分区 100 条，账本 Offset 0–99、Broker 已提交 100。批次 1/20 各做 100/5 次 MySQL 事务和 Kafka 位点提交，测得 1765/611 ms。

CH12 架构决策及运维手册复验。默认 test-all.ps1 退出码 0，五模块 Maven 构建、10 个 Streams 测试及十组 Compose 配置通过。现有开发环境的两个 Debezium task 为 FAILED，源位点均指向 mysql-bin.000004，而 SHOW BINARY LOGS 仅有 000005/000006。保留现有源位点与数据卷。在独立全新环境运行订单与 Saga 脚本，两个 CDC Topic 均读到订单，成功路径 CONFIRMED，库存拒绝路径 CANCELLED 且支付 REVERSED。隔离环境退出码 0，容器及卷已清理。仓库当前无远端，GitHub 托管验证未执行。
