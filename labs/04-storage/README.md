# CH04 Segment、Retention 与 Compaction

~~~powershell
pwsh -NoProfile -File scripts/verify-storage.ps1
~~~

脚本启动独立 Broker，使用独立网络且不发布宿主机端口。实验结束后清理本次 Compose 项目及它的临时卷。

- Delete Topic 使用 4 KiB segment，以同步写入让分区滚出多个文件。只读检查 log、offset index 与 time index，使用 kafka-dump-log 检查索引并确认 offset 0 曾存在。
- 把该 Topic 的 retention.ms 改为 500。等 Broker 自行推进 log-start offset 后，用 auto.offset.reset=none 请求旧 offset 0，确认 OffsetOutOfRangeException。
- 两个滚动对照 Topic 都用 1 MiB segment。仅将实验组的 segment.ms 改为 1000，等时间条件满足再写下一条。查看实验组 offset 1 对应的新 segment 文件，以及对照组的单个 segment。
- 第二个 Delete Topic 禁用时间保留，从无限容量改为每分区 8192 字节。观察 Broker 删除旧 segment 后 log-start 前进，并确认最新一条记录仍然可读。实际删除单位是 segment。
- Compact Topic 为同一 Key 依次写旧值、新值，另一个 Key 写旧值、tombstone。填充记录使目标数据移出 active segment，轮询等 cleaner 真正移除旧值。验证新值和保留期内的 tombstone 仍存在。再等待 15 秒保留期结束，补写记录让 cleaner 重新扫描，观察 tombstone 消失且该 Key 旧值没有重新出现。

实验不修改在线日志文件。这个配置适用于小规模教学，500 ms 保留期不是开发环境或业务 Topic 的设置。Page Cache 与零拷贝观测待覆盖。
