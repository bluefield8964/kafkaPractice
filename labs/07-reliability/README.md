# CH07 消费重试、死信和重放

运行开发环境和订单服务后，在项目根目录执行：

```powershell
pwsh -NoProfile -File scripts/verify-reliability.ps1
```

实验只操作 `lab.reliability.input`、`lab.reliability.dlt` 和 MySQL 的 `lab_reliability_processed` 表。每次验证生成独立的 UUID。

- `transient` 第一次和第二次处理故意失败，记录日志后第三次写入 MySQL。
- `poison`、无效 JSON、无效 UTF-8 和非法业务字段被归为不可重试。死信保留原字节及 Spring Kafka 添加的来源 topic、partition、offset 和异常信息。
- 重放接口监听本机，按死信 partition 和 offset 读取单条记录。它要求来源为本实验输入 Topic，拒绝带有重放标记的死信，并在修复消息时保留原 UUID Key。MySQL 用主键防止重复副作用。

手动重放时，将示例参数替换为验收输出中给出的死信坐标。

```powershell
pwsh -NoProfile -File scripts/replay-dlt.ps1 -Partition 0 -Offset 0 -ConfirmLab
```

本实验采用阻塞重试，退避为 250 毫秒，最多重试两次。DLT 出版与 Kafka offset 提交之间存在重复窗口。DLT 发布失败会使恢复步骤失败，后续还可能再尝试恢复。同一事件可能产生多条 Kafka 记录，数据库去重按 UUID 执行。应用层严格解析原始字节，非阻塞 retry topic 和独立 ACL 实验留在覆盖表中。

## Kafka Retry Topic 与原子转移

~~~powershell
mvn -q -pl producer-consumer-labs compile exec:java "-Dexec.args=nonblocking-retry"
~~~

同一 Key 先发 v1 和 v2。第一次故意中止转移事务，验证源组 Offset 不前进，Retry Topic 的 read_committed 消费者看不到中止记录。第二次把 v1 与重试时间一起写进 Retry Topic，原子提交源 Offset。源消费者继续处理 v2，独立重试消费者按消息携带的到期时间处理 v1。输出顺序实际为 v2、v1。重试时间为 3500 毫秒加上小于 500 毫秒的抖动，等待期间仍 poll。

实验使用独立单分区 Topic 和本地 Kafka 事务。业务若要求同 Key 按版本生效，可结合 P0 的持久化 Pending。自动多级重试和崩溃后的调度恢复还需独立演练。DLT 不可写见下一节。

## DLT 暂不可写

~~~powershell
mvn -q -pl order-service -am package
pwsh -NoProfile -File scripts/verify-dlt-outage.ps1
~~~

独立 JVM 使用同一 Spring Kafka 死信处理器，但配置专用输入、消费组与 DLT。先写成功记录，确认提交下一 Offset 1；在禁用自动创建的开发 Broker 上故意不创建 DLT，再写毒消息。等待实际发布失败后检查提交仍为 1。创建 DLT 后，原毒消息得到隔离，提交才到 2。运行结束后只停止脚本启动的 worker。

## Producer 回调与失败定位

```powershell
mvn -q -pl producer-consumer-labs compile exec:java "-Dexec.args=producer-limits"
```

默认开发 Broker 关闭自动创建 Topic。向不存在的 Topic 发送时，此实验在 max.block.ms=1500 后收到元数据等待 TimeoutException，消息尚未进入发送队列。超过客户端 max.request.size 和超过 Topic max.message.bytes 都会得到 RecordTooLargeException；开启 retries=5 后，两种情况的重试计数仍是 0。随后发送的正常记录在 Future 和回调中报告相同的 Offset，读回时只有正常记录。

排查重试时，request.timeout.ms 限制等待单次请求响应的时间，retry.backoff.ms 控制尝试间的起始退避，delivery.timeout.ms 限制消息入队后等待最终结果的时间，包括批处理和重试。一次超时本身不足以判断消息是否落盘。[ACK 丢失实验](../09-transactions/README.md) 在确认 Broker 已写入后断开连接，观察自动重试及幂等对照。

### 请求超时、退避与投递超时对照

```powershell
pwsh -NoProfile -File scripts/verify-producer-retry.ps1
```

隔离转发器持续丢弃 Produce 响应，保留元数据请求及日志读取。两组均配置 request.timeout.ms=1100、delivery.timeout.ms=4200、retries=10 和幂等写入，分别将退避上、下限设为 50 ms 和 350 ms。脚本观察首次请求到首次重试的间隔，断言较长退避拉长该间隔。两个 Future 均在投递预算耗尽后失败，回调报告同一 TimeoutException。直接读 Broker 时，各组仍各有一条记录。
