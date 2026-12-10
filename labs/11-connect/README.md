# CH11 Connect Worker 故障转移

启动开发环境和订单服务后执行：

~~~powershell
pwsh -NoProfile -File scripts/verify-connect-failover.ps1 -ConfirmLab
~~~

实验使用开发环境 Kafka 与 MySQL，并通过 Compose 覆盖文件添加 connect-peer。两个 Worker 共用 group.id、Connect 三个内部 Topic 和 Debezium 插件，各自广播可解析的 Worker 名称。额外 REST 端口默认绑定 127.0.0.1:18084。

脚本读取 raw-cdc 当前任务归属和已持久化的 Source Offset，强制停止承载任务的 Worker，在停机后创建一笔测试订单，再等待另一 Worker 接手。验收匹配 Kafka 的 MySQL binlog insert 事件、MySQL 目标投影和 Source Offset 前进。脚本最后恢复被停止的 Worker。

若要结束双 Worker 实验并保留标准开发服务，可以停止第二个 Worker：

~~~powershell
docker compose -f infra/compose.yaml -f infra/compose.connect-ha.yaml stop connect-peer
~~~

这项故障转移实验采用现有至少一次 Source 配置，投影表可按主键幂等更新。Source EOS、重置 offset 及 binlog 被清理后的恢复需独立验收。

覆盖文件将实验 Worker 的重新分配最长等待设为 8 秒，Source Offset 刷新间隔设为 5 秒。这些设置用于缩短演练时间。要同时恢复原 Worker 参数，停止 peer 后执行 docker compose -f infra/compose.yaml up -d --wait connect。

## MySQL DDL、Avro 和 Schema Registry

~~~powershell
pwsh -NoProfile -File scripts/verify-cdc-ddl.ps1
~~~

独立 Debezium Connector 对新建实验表执行 V1 snapshot。添加带默认值 web 的 source 列后插入 source=mobile 的记录，验证 Kafka 上真正收到带新字段的 binlog insert。Java 根据两个 CDC 事件生成 V1 和 V2 的 Avro 字节，写入独立 Kafka Topic，再读回。消息包含 magic byte 和 Registry schema ID，读端按 ID 获取 writer schema。FULL 兼容性要求双向测试：V2 读 V1 时填入默认值，V1 能读 V2，移除必需默认值并新增必填字段的版本返回 HTTP 409。Maven 根据 LabOrder.avsc 生成 V2 SpecificRecord，实验用它读回两版。

此实验用 Java 把原始 CDC JSON 转换为 Avro。Connect 的 AvroConverter 部署见本章独立实验，多版本服务滚动发布仍待验收。脚本移除本次临时 Connector 和 MySQL 实验表，保留带运行标识的 Kafka Topic 和 Registry subject 供检查。

## CDC 健康：Lag 为零但源端失败

~~~powershell
pwsh -NoProfile -File scripts/check-cdc-health.ps1 -OrderId '<订单 UUID>' -MaxMissingSeconds 15 -MaxKafkaLag 1000
pwsh -NoProfile -File scripts/verify-cdc-health.ps1 -ConfirmLab
~~~

健康检查合并 Connect 的 Task 状态和持久化 Source Offset、Kafka 消费 Lag、MySQL 源订单和投影的金额/币种/版本。投影未匹配且超过秒数阈值时告警，Lag 超限或无法测量时也告警。正常退出 0，告警退出 2。当前按订单检查，可用作部署探针或故障排查。

演练会短暂停止标准开发 raw-cdc 任务，再加入会在处理记录时失败的临时 SMT。等待任务以新配置启动后创建订单，验证任务 FAILED、Kafka Lag=0、投影缺失三者同时出现。脚本在 finally 恢复原始 Connector 配置，再验证订单补齐。独立运行时请避免并发修改同一 Connector。持续采集及仪表板尚待接入。

## Prometheus 与 Grafana

~~~powershell
New-Item -ItemType Directory -Force infra/monitor/runtime | Out-Null
docker compose -f infra/compose.monitor.yaml up -d
pwsh -NoProfile -File scripts/monitor-cdc.ps1 -OrderId '<订单 UUID>' -Samples 60
~~~

仪表板默认位于 http://127.0.0.1:13000/d/cdc-health。Prometheus 默认绑定 http://127.0.0.1:19090。采样器按指定次数更新一个探针的指标。停止采样 20 秒后，Prometheus 报探针过期，Grafana 不再把旧指标显示为当前状态。

运行 scripts/verify-cdc-health.ps1 -ConfirmLab -ObserveMonitoring 验证实际 Connector 故障时，Lag 为零仍触发源端停止和投影逾期告警，恢复后两条告警消失。本地版未接入告警通知，也没有自动选取或生成业务探针。

## Connect Source EOS 与崩溃对照

~~~powershell
pwsh -NoProfile -File scripts/verify-source-eos.ps1
pwsh -NoProfile -File scripts/verify-source-eos.ps1 -AtLeastOnce
~~~

脚本按独立 Compose 项目启动 Kafka 4.1.0、Debezium MySQL 3.3.2.Final 和 MySQL，在退出时清理本轮实验容器与卷。Worker REST 默认绑定本机 18085，可用 SOURCE_EOS_PORT 指定空闲端口。

EOS 组启用 Worker 的 exactly.once.source.support，要求 Connector 声明 exactly.once.support=required，并采用 poll 事务边界。观察 __transaction_state 中 PrepareCommit（状态码 2）的参与分区。业务 Topic source-eos.shop.orders 与 Connect 的 source-eos-offsets 同时出现在该记录，说明订单 CDC 记录与 Source Offset 参加同一 Kafka 事务。Worker 被 SIGKILL 后，脚本在停机期间写入新订单，重启后用 read_committed 检查订单顺序，并检查 Connect REST 返回的 binlog 位置是否推进。

至少一次组先通过一次优雅关闭建立 checkpoint，然后插入一条已发布但尚未刷新 Source Offset 的订单，再强制退出 Worker。重启后观察这条订单如何从旧 checkpoint 重放。这个演练验证的是 MySQL 到 Kafka 的 Source 边界。下游写 MySQL 或调用外部服务时，仍需在对应边界处理幂等。

## binlog 清理后重建并对账

~~~powershell
pwsh -NoProfile -File scripts/verify-cdc-binlog-recovery.ps1
~~~

本轮独立 MySQL、Kafka 和 Connect 从空状态启动。先做快照并停掉旧 Connector，从 REST 记录它最后保存的 Source Offset。在停机期间更新一单、删除一单并插入一单，然后在实验 MySQL 轮换和清理 binlog。恢复旧任务，检查它因缺少所需 binlog 而失败。

用新 Connector 名称、Topic 前缀及 schema history 建立新的投影。初始快照反映源表当前状态，包括更新后的行和新插入的行，已删除的行自然消失。随后追加订单，确认它通过实时 binlog 进入新 Topic。脚本以主键、金额、币种和版本逐行核对重建结果与 MySQL。

这个流程重建的是当前状态。已被清除的中间变更历史仍需从备份或独立归档查找。实际切换下游前应保留旧投影用于对账，并在验证新投影后切流。

### 对账后切换读投影

脚本将旧、新投影分别写入 MySQL，用独立路由表控制读取视图。新投影缺少一条实时记录时，带对账条件的 UPDATE 影响 0 行，读视图仍返回旧投影的两条记录。补齐记录后，对账通过，UPDATE 切换一行路由，读视图返回新投影的三条记录。切换后再写入一条订单，实时 CDC 使新投影增至四条，旧投影仍可独立查询。本实验使用受控写入顺序。

## Connect AvroConverter 直接输出

~~~powershell
pwsh -NoProfile -File scripts/verify-cdc-avro-converter.ps1
~~~

脚本启动隔离的 Kafka、MySQL、Connect 和 Schema Registry。Connect 镜像将 Confluent 转换器放在独立插件目录。实验 Connector 为 value 设置 AvroConverter 和 Registry 地址，使用符合 Avro 命名规则的 topic.prefix。Kafka 的 Avro 消费工具解码初始快照和 DDL 后新增记录，Registry 接口核对两版 Schema 的 ID 和新字段默认值 web。退出时清理实验容器及数据卷。
兼容变更通过后，脚本将该 subject 的策略显式设为 BACKWARD。接着把必填字段 id 改名为 order_id，并插入新记录。旧 Schema 没有 order_id，新 Schema 也没有为它提供默认值。Registry 返回 HTTP 409，Connect Task 进入 FAILED。脚本核对 Registry 仍只有两版，Kafka 分区的末端 Offset 仍为 2。
脚本还会在不兼容变更前停一次 Connector，确认 Source Offset 已保存，再恢复采集。遇到 409 后调用 Task 重启接口，按重启时间过滤 Worker 日志，验证重新处理仍失败。实测重启可能再次收到 409，也可能在对恢复的 schema history 重放改名 DDL 时出现解析错误。这个步骤说明同一条不兼容变更会阻塞恢复，处理时需要解决 Schema 或迁移问题。
运行 verify-cdc-ddl.ps1 时还会验证消费组版本交接。V1 Reader 读取两种 Writer Schema 后提交下一 Offset。关闭 V1 后，启动独立 JVM，使用生成的 SpecificRecord 的 V2 Reader 加入同一组，从该 Offset 接手，核对旧消息默认值 web 和新消息字段 mobile，再提交。该实验使用单分区和顺序替换。
同一脚本另建双分区 Topic，V1 和 V2 Reader 同时加入一个消费组，各自读取一条旧版和一条新版记录。V1 退出后，向它原来负责的分区追加一条新版记录，V2 从已经提交的 Offset 2 接手。V2 在独立 JVM 中运行。脚本在 V1 退出前核实 V2 已提交它负责的分区，并在接管后核对 V1 原分区提交到 3。

### JSON Schema 和 Protobuf 直出

~~~powershell
pwsh -NoProfile -File scripts/verify-cdc-avro-converter.ps1 -Format JsonSchema
pwsh -NoProfile -File scripts/verify-cdc-avro-converter.ps1 -Format Protobuf
~~~

两种模式使用独立环境，分别配置 JsonSchemaConverter 和 ProtobufConverter。消费工具从 Kafka 解码初始快照和 DDL 后的新记录。脚本核对 Registry 的 Schema 类型和两个不同版本。本实验对两个 subject 使用 NONE 策略，验证重点是编码和解码。

### Registry 兼容性对照

~~~powershell
pwsh -NoProfile -File scripts/schema-evolution.ps1 -Format JSON
pwsh -NoProfile -File scripts/schema-evolution.ps1 -Format PROTOBUF
~~~

两组各用独立 subject 和 BACKWARD 策略。JSON Schema 用封闭对象，新增可选 source 属性通过，必填 id 从 string 改为 integer 被拒绝。Protobuf 用固定字段编号，新增 source = 2 通过，把编号 1 的 id 从 string 改为 int32 被拒绝。脚本要求拒绝状态为 HTTP 409，并检查每个 subject 只保留两版。

### 只读检查保存的 binlog 文件

```powershell
pwsh -NoProfile -File scripts/check-cdc-binlog.ps1
```

命令读取两个 Connector 的任务状态、Source Offset 和 MySQL binlog 清单。MISSING_BINLOG 表示保存的文件缺失，即使 Connector 顶层仍然显示 RUNNING。FILE_PRESENT 表示任务在运行且文件存在，继续结合位点进展和订单投影判断是否落后。NO_FILE_CHECKPOINT 表示尚无可对照的文件位点，初次启动时可能需要等待位点落盘。加上 -AssertReady 可以让脚本在无法确认文件位点时退出失败。
