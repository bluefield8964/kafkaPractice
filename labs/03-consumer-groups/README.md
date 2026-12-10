# CH03 消费组与 Rebalance

~~~powershell
mvn -q -pl producer-consumer-labs compile exec:java "-Dexec.args=consumer-groups"
~~~

每种策略使用独立三分区 Topic。A 单独消费并手动提交下一 Offset 1。B 加入后，验证分区不会被同时分给 A 和 B，并用 RebalanceListener 比较 A 一次撤销的分区数量。Range、RoundRobin 和 Sticky 使用 eager 重平衡，撤销三个；CooperativeSticky 只撤销移交的分区。

A 退出后，等 B 稳定接管三个分区，再发布下一批。B 从 Offset 1 读取，新消费组独立重读 Offset 0 和 1。另建组让四个成员加入，核对三个分区各有唯一所属，第四个成员空闲。

消费者仅由同一线程操作。classic 和 consumer 协议仅在独立 group 中运行。consumer 使用服务端 uniform；classic 静态非 leader 在会话过期前以相同实例 ID 重连，验证分区和 generation 不变。

## 多 Topic 分配对照

同一条命令还会创建两个各有三个分区的 Topic，两位组员订阅同样的 Topic。Range 按 Topic 分配，合计形成 2/4；RoundRobin 跨 Topic 轮转，形成 3/3；Sticky 也形成 3/3。给 Sticky 组加入第三位成员后，结果是 2/2/2，只有移给新成员的两个分区改变最终归属。可以同时对照前面的撤销回调，区分「重平衡时撤销多少」与「稳定后实际换了多少分区」。

## 撤销回调提交与静态成员会话过期

~~~powershell
mvn -q -pl producer-consumer-labs compile exec:java "-Dexec.args=consumer-recovery"
~~~

每个分区写两条消息。A 已完成 offset 0 的处理，也已拉到 offset 1，但仍未处理它。B 加入前检查 Kafka 上没有已提交位置。A 在 onPartitionsRevoked 里按分区提交已完成的下一 Offset。通过 Admin 确认各分区已持久化 Offset 1，再检查 B 只收到需要处理的 offset 1。onPartitionsLost 路径只清除本地进度，避免尝试提交已失去所有权的分区。本实验把业务处理完成点记在内存，持久化验证针对 Kafka 消费组 Offset。

独立经典静态组中，A 停止 poll，B 继续 poll。A 的 max.poll.interval.ms 为 1500，session.timeout.ms 为 6000。超过 poll 上限后先观察原分配保持，再等会话过期，验证 B 接管全部分区、generation 增加、Broker 的组成员列表只剩 B。

## 自动提交与手动提交

```powershell
mvn -q -pl producer-consumer-labs compile exec:java "-Dexec.args=consumer-commits"
```

[ConsumerCommitLab.java](../../producer-consumer-labs/src/main/java/lab/commerce/kafka/ConsumerCommitLab.java) 用两个独立组读取同一个临时分区中的 Offset 0、1、2，并用 Admin 查询 Broker 保存的位点。手动组先模拟 0 和 2 完成，1 仍待处理，调用 commitSync 提交 1。随后补齐 1，调用 commitAsync 提交 3，并验证回调和 Broker 位点一致。自动组持续 poll，未确认任何业务处理就观察到位点被提交为 3。这里手动分配分区，便于把提交行为从重平衡中隔离。真实并行处理和重启回放见 [P0 实验](../dossier-p0/README.md)。

## 重平衡回调与优雅停机

```powershell
mvn -q -pl producer-consumer-labs compile exec:java "-Dexec.args=consumer-recovery"
```

[ConsumerGroupLab.java](../../producer-consumer-labs/src/main/java/lab/commerce/kafka/ConsumerGroupLab.java) 演示三种情况：

1. 正常交接触发 onPartitionsRevoked。旧成员只提交已处理前缀的位点，新成员从未处理的记录接续。
2. 静态成员超过 max.poll.interval.ms 后先保留分区，直到会话过期。接管完成后旧成员继续 poll，收到 onPartitionsLost。实验确认分区正是它先前持有的分区，并核对旧成员未提交位点。
3. 控制线程调用 wakeup，拥有 Consumer 的线程捕获 WakeupException 并关闭 Consumer。除了 wakeup，实验中的 Consumer 操作由其所属线程执行。
