# CH08 MySQL 慢写与消费者背压

启动开发 Kafka 和 MySQL 后执行：

~~~powershell
mvn -q -pl producer-consumer-labs compile exec:java "-Dexec.args=backpressure"
~~~

实验生成单分区 Topic 和独立消费组，发布 32 条记录。MySQL 工作线程每条模拟 200 ms 的数据库延迟并提交一条结果。Kafka 线程独立持有消费者，单次最多取两条，队列只容纳四条。队列不足以容纳完整批次时暂停拉取，清空后恢复，暂停期间保持 poll。最多另有一条记录在工作线程执行。

验收要求暂停与恢复都实际发生，慢速处理总时长超过 max.poll.interval.ms，但最大 poll 间隔低于该阈值。数据库连续写入 32 条后，核对 MySQL 独立查询结果和 Kafka 实际已提交 offset。

单分区模式使用一个写线程，集中提交连续 Offset。

## 固定速率 Producer 对比

~~~powershell
pwsh -NoProfile -File scripts/perf-test.ps1 -Records 5000 -Rate 2000 -RecordSize 512
~~~

脚本用 Apache Kafka 的 Producer Performance 工具，依次跑四组 batch / linger 与 none / lz4 组合。每组都是相同记录数、速率上限、消息大小、分区数、acks=all。记录吞吐、平均延迟、P95 和 P99。工具报告的 MB/s 是业务 payload 吞吐。这个实验是本机的固定注入速率对比，饱和吞吐仍待测。

## N-1 故障阶段采样

~~~powershell
pwsh -NoProfile -File scripts/verify-min-isr.ps1 -ConfirmLab -Benchmark -Rate 1000 -SampleSeconds 8
~~~

使用分离 Controller 的 ISR 教学集群。健康、停掉原 Leader 并等待 ISR=2、恢复到 ISR=3 后，各跑一轮相同的有速率上限的 Producer 样本。记录 ACK 吞吐和 P95/P99，并在每阶段采一份运行中 Broker 的 CPU、内存、累计网络 I/O 和累计块 I/O。三轮保持 RF=3、minISR=2、acks=all 和幂等生产；最后核对压测 Topic 的末端 offset。

双 Broker 故障阶段用单条探测验证副本不足拒写，并核对旧数据。恢复时间从发起重启到 ISR 回满且业务探测再次收到 ACK，包含脚本查询和客户端启动开销。这里按阶段启动独立负载样本，切换瞬间的连续流量与错误率需要持续生产实验。单机 Docker 数据适用于实验对照。

## Producer 消息大小限制

~~~powershell
mvn -q -pl producer-consumer-labs compile exec:java "-Dexec.args=producer-limits"
~~~

实验 Topic 的 max.message.bytes 为 4 KiB，禁用压缩。分别用 2 KiB 和 64 KiB 的 max.request.size 发送 8 KiB 记录，让前一次在客户端拦截、后一次由 Broker 拒绝。检查 RecordTooLargeException 和 record-retry-total，然后用各自原 Producer 发送一条正常记录。最后从分区起点读回并核对末端 Offset，确认只追加了两条正常记录。Topic 限制作用在批次上，记录与协议开销也参与大小判断。

## 三分区并发慢写

~~~powershell
mvn -q -pl producer-consumer-labs compile exec:java "-Dexec.args=backpressure-multi"
~~~

三个分区各有 32 条消息、一个四槽队列和一个独立 MySQL 写线程。单个 poll 线程对每个分区独立暂停和恢复，持续 poll。每分区写线程按 offset 顺序提交数据库，全部完成后按分区提交各自的下一 Offset。脚本同时检查各分区的数据库行数、Broker 已提交位置、队列高水位、写线程重叠数以及最大 poll 间隔。

## MySQL 锁等待超时

~~~powershell
mvn -q -pl producer-consumer-labs compile exec:java "-Dexec.args=backpressure-lock"
~~~

额外的 MySQL 事务以未提交的插入占住分区 0 首条记录的唯一键，让写线程实际遇到 InnoDB 锁等待超时。仅对该语句的错误码 1205 回滚并有限重试。同一时段验证其余两个写线程已经持久化记录、阻塞分区没有前进、消费组提交位置仍为空，再释放锁。最终逐分区核对 32 条持久化记录和下一 Offset 32。实验沿用批次全部完成后一次提交 Offset 的策略。资源容量测试、提交结果未知和断线恢复属于不同故障场景。

## 写入前 MySQL 会话断开

~~~powershell
mvn -q -pl producer-consumer-labs compile exec:java "-Dexec.args=backpressure-disconnect"
~~~

分区 0 的写线程取到首条记录后，用同一数据库账号的另一会话仅终止该写线程的连接。 JDBC 探测应返回 SQLState 08 类错误。脚本保留首条待写记录，等其他两个分区确认已写入数据库，并核对消费组还没有提交 Offset，再让分区 0 用新连接恢复。此故障点位于 INSERT 之前，可以安全地提交这条待写记录。提交结果未知及整个 MySQL 服务中断是独立故障场景。

## Consumer Fetch 参数

```powershell
mvn -q -pl producer-consumer-labs compile exec:java "-Dexec.args=consumer-fetch"
```

两个分区各写四条 1024 字节记录。Broker 只有 8 条时，把 fetch.min.bytes 提高到 16384，首次拉取要等 fetch.max.wait.ms 到期才返回。max.poll.records=1 时，客户端仍可在一个 Fetch 响应中拉到 8264 字节，每次 poll 最多交给应用一条。把单分区上限设为 1500 字节时，最大响应为 2066 字节。全请求上限设为 1500 字节时，最大响应为 1033 字节。当全请求和单分区上限都为 700 字节时，首个较大的批次仍可返回，保证消费继续推进。

## 整个 MySQL 服务停机时的背压

```powershell
pwsh -NoProfile -File scripts/verify-backpressure-outage.ps1
```

脚本独立启动 Kafka 和 MySQL，初始化账本后停止 MySQL 容器，再启动三分区消费。每分区最多积攒四条等待记录。所有初始连接均失败且三个分区都暂停时，Java 核对没有完成写入、Broker 没有已提交位点，随后脚本重启 MySQL。Consumer 在数据库停机期间继续 poll，连接恢复后处理队列，最终逐分区核对账本和下一条 Kafka 位点。

这个场景演练初次建立数据库连接时的整个服务不可用。事务执行中途的断开与未知提交结果是不同的故障窗口。

## 热点 Key 与消费者并行度

```powershell
mvn -q -pl producer-consumer-labs compile exec:java "-Dexec.args=hot-key"
```

[HotKeyLab.java](../../producer-consumer-labs/src/main/java/lab/commerce/kafka/HotKeyLab.java) 用 Producer 默认分区器比较 60 条消息的两种分布。均衡组轮换三个分别能路由到不同分区的 Key，热点组只用一个 Key。每个分区由一个手动分配的 Consumer 处理，每条模拟 30 ms 业务耗时。脚本同时核对 Producer ACK 分区、Broker 末端位点和 Consumer 实际处理数量。在本次本机实验中，均衡组为 20/20/20，处理约 646 ms；热点组为 60/0/0，处理约 1833 ms。该数字取决于模拟处理时间，消费组自动分配另见 CH03。

## MySQL 逐条提交与 JDBC 批量提交

```powershell
mvn -q -pl producer-consumer-labs compile exec:java "-Dexec.args=db-batch"
```

[DatabaseBatchLab.java](../../producer-consumer-labs/src/main/java/lab/commerce/kafka/DatabaseBatchLab.java) 用两个独立组读取同一批 100 条记录，分别逐条写入、每 20 条用 JDBC executeBatch 写入。事务提交成功才提交该批之后的 Kafka 位点。两组都逐条核对账本中包含 Offset 0 到 99，Broker 已提交的下一位点均为 100。计时范围为数据库写入及对应 Kafka 提交，含两者调用开销。实验未开启 Connector/J 的批次重写选项。
