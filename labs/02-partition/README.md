# CH02 Key 和 Offset 回放

启动开发环境后，在项目根目录运行 `mvn -q -pl producer-consumer-labs compile exec:java "-Dexec.args=partitions"`。

预期同一 Key 的两条记录进入同一分区，按 offset 回放两次得到相同顺序。实验只操作 `lab.partitions`。

## AdminClient 修改 Topic

```powershell
mvn -q -pl producer-consumer-labs compile exec:java "-Dexec.args=topic-admin"
```

[TopicAdminLab.java](../../producer-consumer-labs/src/main/java/lab/commerce/kafka/TopicAdminLab.java) 创建一个带随机后缀的临时 Topic，读取有效配置，用增量 API 把 cleanup.policy 从 delete 改成 compact，再把分区从 2 增加到 4。缩回 2 时，脚本要求 Broker 返回 InvalidPartitionsException，并复核分区仍为 4、retention.ms 未被增量修改覆盖。实验结束删除临时 Topic。

分区增加后，同一 Key 的新消息可能落入新分区，已有消息留在原分区。可在 [P0 实验](../dossier-p0/README.md) 中观察 8→16 的路由变化。实际日志压缩和时间保留的效果见 [存储实验](../04-storage/README.md)。

## 按时间和 Offset 定位

```powershell
mvn -q -pl producer-consumer-labs compile exec:java "-Dexec.args=offset-lookup"
```

[OffsetLookupLab.java](../../producer-consumer-labs/src/main/java/lab/commerce/kafka/OffsetLookupLab.java) 在两个临时分区写入三条带时间戳的消息。两个分区都从 Offset 0 开始，末端分别为 2 和 1。给定同一个查询时间，offsetsForTimes 各自返回分区中首条达到该时间的消息，结果分别是位点 1 和 0。查询时间晚于最后一条时返回 null。

用 assign 直接指定分区，再用 seek 将本次会话移到目标记录。同一个消费组有已提交位点 1 时，重开 Consumer 并分别指定 earliest 和 latest，实际都从 1 开始。新组没有提交位点时，earliest 从日志起点开始，latest 从末端开始。subscribe 的组分配流程见 [消费者组实验](../03-consumer-groups/README.md)。

## 默认、自定义和显式路由

```powershell
mvn -q -pl producer-consumer-labs compile exec:java "-Dexec.args=partition-routing"
```

[PartitionRoutingLab.java](../../producer-consumer-labs/src/main/java/lab/commerce/kafka/PartitionRoutingLab.java) 使用三个分区。默认带 Key 路由以序列化字节计算 Murmur2，同一 Key 的前两条消息写到分区 0 的 Offset 0 和 1。自定义分区器将结果平移一位，同一 Key 写到分区 1 的 Offset 0。显式指定分区 0 时，它覆盖自定义路由，写到分区 0 的 Offset 2。

实测 Java 客户端 4.1.2 在 linger.ms=1000、关闭自适应分区的配置下，一次发送的 9 条无 Key 小消息落在同一分区。这个结果描述一次小批量的观测，具体分区编号和批次分布取决于运行条件。

## 同 Key 的异步完成顺序

```powershell
mvn -q -pl producer-consumer-labs compile exec:java "-Dexec.args=async-order"
```

同一个订单的 CREATED 和 PAID 使用相同序列化 Key，写到同一分区的 Offset 0 和 1，按这个顺序读出。两个工作线程中，第一个任务等待第二个任务完成，业务完成顺序变为 PAID、CREATED。改成单线程依序执行，完成顺序恢复为 CREATED、PAID。Kafka 分区提供日志内的顺序。消费者交给异步执行器后，如果业务要求同 Key 顺序，需要在处理层显式维持。两个不同分区可同时拥有 Offset 0，可用本章的分区路由和位点查询实验观察。
