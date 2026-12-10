# CH10 状态恢复与 Task 迁移

启动开发 Kafka 后，从项目根目录执行：

~~~powershell
pwsh -NoProfile -File scripts/verify-streams-restore.ps1
~~~

脚本为每次运行创建独立的三分区输入、输出 Topic 和 application.id。两个 JVM 以同一个 application.id 运行。输入 Key 是独立的订单 ID。拓扑通过 selectKey 改用客户 ID，显式 repartition，再统计客户事件数。

1. 先启动 A，每个 repartition 分区对应的客户各得到两条事件，read_committed 输出计数为 2。
2. 启动 B，确认两边都有 repartition Task，记录仍在 A 的一个分区。
3. 检查 repartition 与 changelog Topic 各有三个分区，强制结束 A，等待 B 获得记录的分区。
4. 为该客户补发一条新订单，断言 B 的已提交输出为 3。

聚合使用内存 Store 和 EOS v2，各进程有独立 state.dir。这个实验验证从 Kafka changelog 恢复内存 Store，RocksDB standby 与多线程扩缩容对照见本章后续实验。执行后实验 Topic 保留以供检查。

## 事件时间与四类 Join

~~~powershell
mvn -pl streams-analytics '-Dtest=EventTimeLabTest' test
~~~

TopologyTestDriver 使用明确的 Kafka 记录时间戳，无需等待真实时钟。10 秒滚动窗口允许 2 秒迟到：stream time=11 秒时收下 event time=8 秒的记录，推进至 13 秒后丢弃 event time=9 秒，同一个客户在 event time=10 秒进入下一个窗口。

- Stream–Stream 的 ±5 秒连接同时要求同 Key 和时间范围，恰好 5 秒仍可匹配。
- Stream–Table 左连接读取当时的表状态，表更新不会重写旧订单输出，tombstone 之后查找为空。
- Table–Table 两边更新均会触发，删除一边输出 tombstone。
- GlobalKTable 按订单 value 中的商品 ID 查表，输出保留订单 Key。

这些测试验收拓扑语义。真实 Broker 的 co-partition 错配实验、更多窗口类型、自定义 TimestampExtractor 和 suppression 待覆盖。

## 跳跃、滑动、会话窗口与 suppression

~~~powershell
mvn -pl streams-analytics '-Dtest=WindowTypesLabTest' test
~~~

自定义 TimestampExtractor 从消息值读取毫秒时间，测试故意用不同的 Kafka 记录时间区分两者。

- 跳跃窗口为 10 秒、步长 5 秒。事件时间 7 秒同时落入起点 0 秒与 5 秒的窗口。
- 滑动窗口按 5 秒时间差计数。10 秒和 13 秒的事件可以累计，21 秒的事件与两条旧记录分开。
- 会话窗口允许 5 秒不活跃间隔。1 秒与 9 秒原为两个会话，迟到的 5 秒事件把它们合并为计数 3 的会话。
- suppression 在窗口及宽限期结束后发最终计数。推进模拟墙钟一分钟不会触发输出；推进 stream time 至 13 秒才输出。实验缓冲设 100 条上限，满时停止，保证不会因容量而提前发送。

## 真实 Broker 的 Join 分区对齐

~~~powershell
mvn -q -pl streams-analytics compile exec:java "-Dexec.mainClass=lab.commerce.streams.CopartitionLab"
~~~

应用先用 Admin API 检查 broker 分区数，拒绝 3 对 2，扩容空测试 Topic 对齐为 3 对 3 后才启动 Join。分区数相等时，仍故意将同一个 Key 分别写到分区 0 和 1；两侧输入 Offset 都已提交，结果 Topic 仍为空。改用相同序列化与默认分区路由后，订单和支付同分区，read_committed 读到 created:paid。扩容只用于无历史数据的实验 Topic。

初测没有可靠捕获 Streams 原生启动拒绝，因此把分区数检查显式放在启动前。相关约束见 [Apache Kafka Streams Join API](https://kafka.apache.org/40/javadoc/org/apache/kafka/streams/kstream/KStream.html)。

## RocksDB standby 接管

~~~powershell
pwsh -NoProfile -File scripts/verify-streams-restore.ps1 -Standby
~~~

用 RocksDB 保存客户计数，配置一个 standby replica，A/B 进程各有自己的本机状态目录。先从 Broker 确认目标分区仍由 A 负责，再通过 B 的 standby 批次回调和对应任务的 RocksDB 文件确认备用状态已追平。强制停止 A，确认 B 接管同一分区并把客户计数从 2 增到 3。脚本检查该分区在接管时没有重新回放 changelog。B 在加入时可能为其他分区执行冷恢复，可以根据日志中的分区号区分。

## 重启并复用 RocksDB 目录

~~~powershell
pwsh -NoProfile -File scripts/verify-streams-restore.ps1 -Restart
~~~

单实例先把三个分区各自的客户计数处理到 2，再正常关闭。脚本检查三个任务的 RocksDB 文件仍在，用相同 application.id 和 state.dir 启动新 JVM，等待它接管全部分区。随后为每个客户追加一条记录，验证三个计数均为 3，并检查没有发生 changelog 回放。这个模式验证干净关机后的本地状态复用；强杀活跃实例的对照见上面的 standby 和冷恢复实验。

## 单实例在线增减 StreamThread

~~~powershell
pwsh -NoProfile -File scripts/verify-streams-restore.ps1 -Scale
~~~

从一个 StreamThread 和三个 repartition 分区开始。用 addStreamThread 增至三个线程，等待组稳定，核对每个线程各有一个任务。追加记录后再用 removeStreamThread 缩回一个线程，验证三个分区都归同一线程。每阶段为三个客户各追加一条记录，确认各计数由 2 到 3 再到 4。全部阶段使用同一 JVM、application.id 和本地 RocksDB 状态目录。
