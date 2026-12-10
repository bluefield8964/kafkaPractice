# CH05 三节点副本实验

从项目根目录运行 `pwsh -File scripts/start-ha.ps1` 并记录 quorum leader、各分区 leader 和 ISR。每个节点同时承担 broker 与 controller 角色，单独使用 `kafka-commerce-ha` Compose 项目与数据卷。

任选某个分区的 leader，运行 `pwsh -File scripts/fail-broker.ps1 -Broker broker1 -ConfirmLab`，按实际 leader 选择节点名。用 `pwsh -File scripts/quorum.ps1 -Broker broker2` 从存活节点查询，预期该分区由另一在线副本接任。
运行 `pwsh -File scripts/recover-broker.ps1 -Broker broker1` 并检查 ISR 最终恢复为 3。

只有一个组合节点存活时，同时失去 controller 多数派和足够 ISR。此配置适合演示恢复以及单节点故障，对比两种故障需要独立 controller 部署。

停止实验运行 `docker compose -f infra/compose.ha.yaml down`，保留独立数据卷。

自动验证命令为 "pwsh -File scripts/verify-ha.ps1 -ConfirmLab"。先启动 HA 集群。

## 分离 Controller 的 minISR 实验

~~~powershell
pwsh -NoProfile -File scripts/verify-min-isr.ps1 -ConfirmLab
~~~

这项实验使用独立 Compose 项目 kafka-commerce-isr，启动三个 Controller 和三个 Broker。它只对新建 RF=3、minISR=2 的实验 Topic 生产消息。先停止分区 Leader，等待 Leader 切换和 ISR=2，验证 acks=all 还能写。再停止一个 Follower 等到 ISR=1，验证 Controller quorum 仍有 Leader，Kafka 返回副本不足错误，已经提交的数据仍可从幸存 Leader 读取。脚本在退出前恢复停掉的 Broker，并验证 ISR=3 后写入恢复。

可用 docker compose -f infra/compose.isr.yaml down 停止实验并保留数据卷。

## 机架感知、副本迁移与 URP

~~~powershell
pwsh -NoProfile -File scripts/verify-rack-reassignment.ps1
~~~

独立三节点集群模拟两个机架。broker1、broker2 属于 rack-a，broker3 属于 rack-b。创建四个 RF=2 分区，检查自动放置是否让每个分区横跨两个机架。

停止分区 0 位于 rack-a 的节点，从 broker3 查询 under-replicated partitions（URP），然后启动节点并等待分区退出 URP。接着执行分区重分配，把 rack-a 的副本迁移到 rack-a 的另一个节点。脚本核对目标副本和 ISR，并在迁移前后读取分区 0 的首条记录。退出时清理本轮隔离集群。两个逻辑机架共享本机 Docker 环境。

## 首选 Leader 选举

机架脚本还会创建 lab-preferred，按 1:2:3、2:3:1、3:1:2 显式分配三个分区。每组副本列表的第一项是首选 Leader。初次分配后，从 describe 观察 Leader 分布在三个节点。分区 0 的首选 Leader 停机后由其他 ISR 成员接任。关闭自动 Leader 再均衡后，原节点恢复并重新进入 ISR，现任 Leader 仍服务该分区。运行脚本内的 kafka-leader-election.sh --election-type preferred 后，分区 0 回到首选 Broker。

## 独立 Controller 丢失多数派

~~~powershell
pwsh -NoProfile -File scripts/verify-controller-quorum.ps1
~~~

脚本创建隔离环境，运行三个独立 Controller 和三个 Broker。先写入基线消息，再停止当前 Controller Leader 和另一 Controller。停止前记录已有分区的 Leader 与 ISR。停机期间核对存活容器，尝试创建 Topic，并通过显式分区和 offset 直接读取已提交消息。Broker 返回的历史 Leader ID 可能滞后，控制面的可用性以实际元数据写请求判断。恢复两个 Controller 后检查新的 quorum Leader，并创建另一个 Topic 验证元数据写入恢复。退出时清理实验容器和卷。
