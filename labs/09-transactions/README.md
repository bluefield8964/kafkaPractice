# CH09 Kafka 事务隔离

启动开发环境后，在项目根目录运行 `mvn -q -pl producer-consumer-labs compile exec:java "-Dexec.args=transactions"`。

预期 `read_uncommitted` 看见 aborted 和 committed。 `read_committed` 只看见 committed。实验只操作 `lab.transactions`。

## 原子提交输出和输入 Offset

~~~powershell
mvn -q -pl producer-consumer-labs compile exec:java "-Dexec.args=transactional-pipeline"
~~~

实验用独立消息 Key 和消费组，从 lab.partitions 读取订单，再向 lab.transactions 写入结果，并通过 sendOffsetsToTransaction 提交输入位置。打开事务时，同一输出分区后来写入的非事务消息也被 read_committed 暂时挡在 LSO 后。中止后，后写记录可见，已中止输出不可见，重新创建消费者仍会读到原输入。第二次处理成功提交后，结果和消费进度一起生效。

另一个场景由新的 Producer 接管同一个 transactional.id。旧 Producer 被拒绝提交，遗留输出保持不可见。这个场景在同一个 JVM 中验证 epoch 接管。

同一命令还会启动独立 JVM，在输出和输入 Offset 都登记到事务后强制结束该进程。子进程声明 8 秒事务超时。Broker 处理超时事务后，后续记录恢复可见，中止输出仍不可见，原消费组能够从上次提交的位置重读输入。实际恢复时间取决于 Broker 的超时扫描间隔。

## ACK 丢失与 Producer 幂等重试

~~~powershell
pwsh -NoProfile -File scripts/verify-producer-retry.ps1
~~~

脚本启动本轮独立 Broker。19096 是本机实验转发端口，19097 是 Broker 后端端口。转发器截住第一次 Produce 响应，另一个 Admin 连接先确认分区末端为 1，证明记录已写入。随后转发器丢弃响应并断开连接，让原 Producer 自动重试。两组都用 acks=all、同一条应用 send 和相同的重试设置，唯一业务变量是 enable.idempotence。

关闭幂等时，两条相同记录分别出现在 offset 0 和 1。启用幂等时重试仍收到 ACK，日志保留 offset 0 一条。Kafka 使用 Producer ID、epoch 和分区序列号识别同一批次的重试。应用另一次 send 或跨进程重投的业务去重需要业务键与独立的幂等设计。
启用幂等组在重试完成后用同一个 Producer 发送一条新消息。脚本以 kafka-dump-log 读取 Broker 的两组批次头：启用组的两个新记录共享有效 Producer ID 和 epoch，baseSequence 依次为 0、1；关闭组的两个重复记录不携带 Producer 元数据，三个字段均为 -1。
