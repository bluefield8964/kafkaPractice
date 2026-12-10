# 学习档案 P0 实验

知识点来源为《Kafka 完整学习档案》§2.3、§3.5 和 §15.4。开发 Kafka 启动后，从项目根目录运行：

~~~powershell
mvn -q -pl producer-consumer-labs compile exec:java "-Dexec.args=dossier-p0"
~~~

实验创建唯一的 lab.dossier Topic，数据保留一小时。先在 8 分区发送一条订单记录，再通过 Admin API 扩容到 16 分区，重新连接后以同一个 Key 发送下一条记录。实验分别从记录原来的分区和新分区按 offset 读回数据。

同一次运行还验证新组采用 latest 时从日志末尾启动，有效提交优先于 latest，以及新组采用 none 时缺失提交会报错。

实验随后以同 Key 发布 v3、v2、v3，验证内存状态机先暂存 v3，补齐 v2 后按 v2、v3 各应用一次。此状态机可用于观察业务顺序，进程重启会清空暂存，持久化 Pending 和跨实例状态待实现。

过期提交实验仅前推本次生成的实验 Topic 的日志起点，模拟日志前缀被清理的效果。earliest 从仍保留的第一条记录恢复，latest 跳至末尾，none 抛出 OffsetOutOfRangeException。已删除的前缀不会因重置而恢复。

启动订单服务后，运行下列命令验证恢复：脚本创建一笔测试订单，从原始 MySQL Outbox 取回 payload，把同一个订单 Key、事件 ID 及原内容写入独立恢复 Topic，再读回校验。恢复 Topic 不接入支付或库存消费组。

~~~powershell
pwsh -NoProfile -File scripts/verify-outbox-recovery.ps1
~~~

生产环境补偿和批量对账仍待实现。

## MySQL 持久化版本实验

应用启动时，独立消费组订阅 lab.dossier.ordered。消息以 UUID 为 Key，值为正整数版本。每个 Key 的第一版为 1。观察 v3 在 v2 缺失时已安全写入 MySQL，补齐 v2 后同一个数据库事务依次标记 v2 和 v3，并推进已应用版本。MySQL 行锁串行化同一个 Key 的更新，主键防止重复应用。

运行 scripts/verify-ordered.ps1 可验收。若要实际终止并重启实验 worker，先构建 JAR，确保没有其他应用实例运行此实验监听器，再执行：

~~~powershell
pwsh -NoProfile -File scripts/verify-ordered.ps1 -RestartLab
~~~

实验副作用为 MySQL 内的应用记录。暂存缺口没有自动过期，外部支付调用仍需单独设计幂等。

## 提交连续性、保留窗口和批量恢复

dossier-p0 也会发布标号 100–103 的记录，模拟 101 失败、102 和 103 先完成。提交停在 101；新消费者从该记录继续，直到缺口补齐才推进到 103 之后。标号与 Kafka 实际 offset 分开。

~~~powershell
mvn -q -pl producer-consumer-labs compile exec:java "-Dexec.args=offset-health commerce.orders.events commerce-payment 10"
~~~

监测命令输出每分区的提交位置、日志边界、距离日志起点的 offset 差，以及状态。需要关注时退出非零。阈值 10 是 offset 差，无法直接换算为剩余时间或压缩 Topic 中的记录数。命令按次执行，持续采集与外部告警路由待实现。

Outbox 恢复脚本默认创建两笔实验订单，可传入最多 50 个不同的既有订单事件 UUID。恢复目标始终是新建的单分区 lab.dossier.recovery Topic。逐条校验 Key、ID、内容、数量和重复记录。它不执行生产回填。

## 支付结果未知

启动开发环境和订单服务后执行：

~~~powershell
pwsh -NoProfile -File scripts/verify-payment-outcome.ps1
~~~

实验使用独立 Topic lab.dossier.payment-unknown。消费者先提交 PENDING 意图，再由 Mock Provider 独立提交扣款。第一次扣款后模拟响应丢失。重复投递在意图表去重，保留 PENDING。调用本机 reconcile 接口后先查询 Provider；若 Provider 查不到扣款才使用原 UUID 补发。验收也覆盖意图已经持久化但 Provider 尚未扣款的情况。

Mock Provider 与应用使用同一个 MySQL 实例中的独立表，事务分别提交。实验不调用真实支付接口，支付拒绝、定时对账和跨服务补偿待覆盖。

## MySQL 提交后、Kafka Offset 提交前崩溃

~~~powershell
mvn -q -pl producer-consumer-labs compile exec:java "-Dexec.args=db-commit-crash"
~~~

独立 JVM 消费 offset 0，在同一个 MySQL 事务中写 Inbox 与余额，然后直接终止 JVM。父进程核对余额已生效、消费组仍提交在 0。重新消费相同事件后，Inbox 主键阻止重复加款，再将下一 offset 提交为 1。这个实验与上面的 101 连续提交实验一起覆盖故障窗口和安全提交边界。

## 扩容与持久化版本保护联合演练

先构建订单服务 JAR，再执行：

~~~powershell
mvn -q -pl order-service -am package
pwsh -NoProfile -File scripts/verify-ordered.ps1 -ExpandLab
~~~

演练创建独立 8 分区 Topic 与独立 Worker。选择一个扩容后会移动的 UUID Key，先写入并确认应用 v1，再扩到 16 分区。v3 写入新分区且进入 MySQL Pending，v1 留在原分区。补发 v2 和重复 v3 后，确认 MySQL 版本推进到 3，账本每个版本各一条。Topic 保留一小时的记录供观察，脚本结束时停止本次 Worker。

### 定时支付对账

在启动订单服务的终端设置环境变量，然后启动服务。扫描默认关闭，实验将间隔设为 1 秒。

~~~powershell
$env:LAB_PAYMENT_RECONCILIATION_ENABLED = 'true'
$env:LAB_PAYMENT_RECONCILIATION_DELAY_MS = '1000'
pwsh -NoProfile -File scripts/start-apps.ps1
~~~

在另一终端运行下面的验证。脚本写入三条待确认意图，分别对应已扣款、请求未到达和模拟支付方明确拒绝。定时扫描确认前两条，每个键各一条扣款流水。第三条进入 REJECTED，重复对账后仍为 REJECTED，扣款流水为零。

~~~powershell
pwsh -NoProfile -File scripts/verify-payment-outcome.ps1 -Scheduled
~~~

### 双实例并发支付对账

启动两个使用同一 MySQL 的订单服务实例，端口分别为 18087 和 18088。运行下面的验证，脚本创建一个尚未扣款的 PENDING 意图，并向两个实例同时发起对账请求。两边都必须返回 CONFIRMED，MySQL 中必须只有一笔 42.00 的扣款。实测实例关闭了 Kafka Listener 和定时扫描，以便只观察两个 HTTP 对账请求。

~~~powershell
$env:ORDER_PORT = '18087'
pwsh -NoProfile -File scripts/verify-payment-outcome.ps1 -PeerPort 18088
~~~

### 持续观察 Offset 健康

~~~powershell
mvn -q -pl producer-consumer-labs compile exec:java "-Dexec.args=offset-watch commerce.orders.events commerce-payment 10 2 8"
~~~

最后三个参数依次是余量阈值、采样间隔秒数和采样次数。采样次数为 0 时持续运行。每轮读取提交位置和分区日志范围。首次发现异常或异常状态变化时输出 ALERT，分区恢复健康时输出 RECOVERED。监测命令只读，Broker 查询失败时退出。

实测使用独立临时 Topic 和组，写入两条消息，将组提交位置设为 0，再把日志起点推进到 1。监测报告 EXPIRED。把实验组提交位置移到末端 2 后，下一轮报告 RECOVERED。这一步会跳过仍存留的实验记录，用于观察告警恢复。实际回填仍需依据业务数据范围另行选择起点。

### 固定回填边界

运行本页的 dossier-p0 命令。实验记录两个分区各自的回填起点和启动时的日志末端，然后在两个分区追加实时记录。回填读取起点到原末端之前的数据，逐分区结束，核对仅收录两条历史记录。回填消费者不提交 Offset。

### 回填落库与重复执行

启动开发环境以应用 MySQL 迁移，再运行以下命令。实验使用两个分区，按同一组起止 Offset 回填两遍。MySQL 以源 Topic、分区和 Offset 为主键防重。检查下游只保留两条历史记录，固定边界之后的实时消息留在 Kafka 中。

~~~powershell
mvn -q -pl producer-consumer-labs compile exec:java "-Dexec.args=dossier-backfill"
~~~
历史数据对账通过后，脚本把每个分区的回填末端登记为新实时消费组的起点。第二个消费者使用已有提交接手，把边界处的实时记录写入同一 MySQL 表后，再提交下一 Offset。最终核对两条历史记录、两条实时记录和 Broker 记录的两个提交位置。
接续实验还模拟写后未提交。第一轮实时消费者写入两条记录后关闭，Broker 提交位置仍在回填边界。新消费者重读两条记录，MySQL 主键防止重复落库。第二轮完成后，脚本核对下一 Offset 和四条下游记录。

### 多分区独立提交

运行本页的 dossier-p0 命令。两个写入批次各有三条记录，由两个工作线程分别计算连续完成位置，消费线程统一提交。模拟其中一个分区的第二条处理失败后，Broker 的下一 Offset 分别是 1 和 3。重新创建消费者只会读到失败分区的第二、三条记录，处理完成后两个分区的下一 Offset 都是 3。实验以模拟处理结果作为提交依据。

## 先提交 Kafka 位点的崩溃窗口

```powershell
mvn -q -pl producer-consumer-labs compile exec:java "-Dexec.args=offset-commit-crash"
```

独立 JVM 读取 Offset 0，先提交位点 1，随后在写 MySQL 前强制退出。同组重启从 1 开始，余额仍为 0。用 seek 返回 Offset 0 可以读到原消息。这演示 at-most-once 的业务丢处理窗口。

对照 db-commit-crash。先完成 MySQL 事务、再提交 Kafka 位点时，中间崩溃会重读消息，Inbox 唯一键阻止余额重复增加。跨边界的业务副作用依赖这个幂等约束。Kafka 内部的输入位点与输出消息原子提交见 [事务实验](../09-transactions/README.md)。
