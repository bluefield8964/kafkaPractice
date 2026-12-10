# CH12 SASL、TLS 与最小 ACL

~~~powershell
pwsh -NoProfile -File scripts/verify-security.ps1
~~~

脚本启动独立的 kafka-commerce-security 项目，无宿主机端口映射。监听器使用 TLS，客户端执行主机名校验，SASL/PLAIN 验证身份，StandardAuthorizer 拒绝缺少 ACL 的操作。脚本每次本地生成两天有效的自签测试证书和随机凭据，结束后停止实例、删除临时证书和客户端配置。

| 主体 | 允许 |
|---|---|
| admin | 创建实验 Topic 和 ACL |
| worker | 读写指定 Topic、读指定消费组、使用指定事务 ID |

验证 worker 正常生产、消费和使用事务，错误密码、错误 TLS 主机名以及不同 Topic、Group、事务 ID 格式正确但超出 ACL 时明确被拒绝。该实验验证 SASL/PLAIN over TLS。SCRAM 凭据轮换、mTLS 和多节点部署待覆盖。
