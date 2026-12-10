# AstrBot 云中继服务

提供可持久化的 JSON 邮箱。插件、设备和消息渠道以主题和收件箱接入。

[AstrBot 云中继插件](https://github.com/1972124398/astrbot_plugin_cloud_relay)

## 安装

在 Linux 服务器安装 Python 3.11+、venv 和 curl，执行 `sudo bash install.sh`。服务由 systemd 启动并仅监听 `127.0.0.1:8788`。将仓库内 `nginx-location.conf` 加入现有的 Nginx HTTPS 站点，再验证配置并重载。把示例中的 `relay.example.com` 换成自己的 HTTPS 入口。

```bash
sudo systemctl status astrbot-cloud-relay
curl -fsS http://127.0.0.1:8788/health
curl -fsS https://relay.example.com/cloud-relay/health
```

配置存放在 `/etc/astrbot-cloud-relay/clients.json`，消息数据库存放在 `/var/lib/astrbot-cloud-relay`。升级重新执行安装器。备份数据库请使用 SQLite 的备份接口，或先停止服务再复制数据库目录。

## 设备凭据

```bash
cd /opt/astrbot-cloud-relay
sudo .venv/bin/python server.py add-client astrbot-main astrbot-main --consume
sudo .venv/bin/python server.py add-client codex-laptop astrbot-main --topic codex.report --topic codex.task.update
sudo .venv/bin/python server.py add-client harness-workstation astrbot-main --topic deepseek.report
sudo .venv/bin/python server.py add-client astrbot-task-sender astrbot-main --route codex-laptop:codex.task
sudo .venv/bin/python server.py add-client codex-laptop-consumer codex-laptop --consume
```

两项位置参数依次为身份名称和允许访问的收件箱。凭据在发放时只输出一次，请通过可信渠道交给对应设备。云端保存令牌哈希。可重复指定 `--topic` 来开放多个发布主题，或授予 `--consume` 来读取和确认收件箱。任务发布端使用 `--route 设备收件箱:codex.task`，服务端会拒绝未定向到授权收件箱的任务。使用 `remove-client 身份名称` 撤销凭据。授权变更在下次鉴权时生效。

## HTTP 协议 v1

除健康检查外，请求携带 `Authorization: Bearer <token>`，请求体使用 UTF-8 JSON。

| 方法与路径 | 行为 |
| --- | --- |
| `GET /health` | 返回协议版本与可用特性，例如 `directed-delivery` |
| `POST /v1/events` | 发布 `{"event_id":"task:123","topic":"codex.report","payload":{"kind":"codex_notice","content":"汇报正文"}}`，任务可额外带 `"destination":"设备收件箱"` |
| `GET /v1/inbox?after=0` | 返回当前凭据所绑定收件箱中序号大于 `after` 的最多 16 条未确认事件 |
| `POST /v1/ack` | 确认至多 16 条已接收事件，例如 `{"sequences":[12,13]}` |

响应中的事件包含 `seq`、`source`、`event_id`、`topic`、`created`（Unix 秒）和原始 `payload`。云端从凭据取得来源、一并确定目标收件箱和允许的主题。发布新事件返回 202，按来源和原事件 ID 重试相同内容返回 200，重用 ID 发布其他内容返回 409。事件 ID 可用字母、数字、点、冒号、横线和下划线，长度 1 至 160。主题、身份和收件箱限 1 至 64 个小写字母、数字、点、横线和下划线，并以字母或数字开头。

每条请求体小于 128 KiB，单个收件箱最多有 1,024 条待确认消息。满载时返回 429，发送方保留原 ID 并稍后重试。消息在写入后七天内有效，确认后立即清除业务正文，保留去重信息至过期。读取新一轮时从 `after=0` 开始，以便重新尝试上轮未确认的事件。传输使用 HTTPS，云端在投递前保存原始正文。

## 许可证

采用 [0BSD](LICENSE)。
