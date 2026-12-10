# MirrorMaker 2 跨集群复制与切换

在项目根目录运行：

```powershell
pwsh -NoProfile -File scripts/verify-mirror-maker.ps1
```

脚本启动两个拥有独立 Cluster ID 的单节点 KRaft 集群和一个 MirrorMaker 2 进程。容器只在实验专用 Docker 网络中通信，脚本退出时清理该实验的容器和数据卷。

1. 查看 [Compose](../../infra/compose.mirror.yaml) 中两个集群的 Cluster ID 和监听地址。源 Topic 为 `lab-mirror-orders`，目标 Topic 为 `source.lab-mirror-orders`，默认复制策略用源集群别名作为前缀。
2. 查看 [MirrorMaker 2 属性](../../infra/connect/mirror.properties) 中的复制方向、允许复制的 Topic 和消费组。目标组必须处于非活跃状态，MirrorMaker 2 才会写入转换后的消费位点。
3. 观察停机阶段。源集群追加 `shipped` 后，目标分区末端位点仍为 3。复制恢复后末端位点达到 4。脚本同时核对四条目标消息的顺序和内容。
4. 观察消费切换。源端消费组先消费前两条，目标组对镜像 Topic 的已提交位点同步为 2。切换到目标组时禁用自动位点回退，验证只消费余下的两条。

计时从请求重启 MirrorMaker 2 开始，到脚本观察到目标末端位点追平为止。它包含容器启动和轮询时间。这个实验模拟复制进程中断，期间两座 Kafka 集群都保持在线。

## 源 Broker 停机与目标端接管

脚本让复制落后一个事件。源 Broker 已确认写入 `in-transit`，同时目标仍只有四条记录。随后强制停止源 Broker，客户端使用目标集群和已同步的位点，读取尚未处理的 `packed`、`shipped`，再向目标 Topic 写入 `created-on-target` 并按位点读回。

这一次接管存在一条已确认但尚未复制的消息缺口。恢复用时从发出源 Broker 停机命令开始，到目标端写入并读回验证完成为止。这个用时包含容器操作和客户端启动。实验用同一个目标镜像 Topic 接收新写入，重新开放旧主前需要先对账并确定回切策略。跨故障域部署、自动流量切换、Schema 和 ACL 验证仍需独立演练。

## 对账与回切

暂停两边业务写入并保持 MirrorMaker 2 停止。旧主恢复后先读取两边的固定快照。本实验用消息值表示唯一事件 ID。源端补入 `created-on-target`，目标端补入 `in-transit`。重跑同一次对账应写入零条，两边应各有六个唯一 ID。

两边前四条已处理记录一致，后两条记录的 Offset 对调。脚本确认目标组已提交处理完前四条的位点，再显式重置旧主组到已验证的公共前缀之后。回切后读取两条待处理事件与一条新写入。这个方案用于本实验的单分区、冻结写入和共享已处理前缀场景。业务系统应以持久化事件 ID 及处理状态对账，并在恢复持续复制前制定写入隔离与复制拓扑切换方案。
