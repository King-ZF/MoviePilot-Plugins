# CloudDrive2 通知管家（CloudDrive2Notify）

面向 CloudDrive2 的 MoviePilot v2 / v3 通知聚合与健康监控插件。支持接收 CloudDrive2 Webhook 实时文件与挂载事件、路径黑白名单与智能降噪（临时噪声过滤、重复文件成对假改名抑制、同批先增后删抵消）、双阈值防抖汇总，以及内置**零第三方二进制依赖**的 gRPC-Web 客户端，实现一键同步 `webhook.toml` 与主动健康巡检（连通性、挂载点掉线、上传失败、备份任务异常）。

---

## 核心特性

1. **Webhook 文件 / 挂载通知与精细动作识别**
   - 提供标准动态路由：
     - 文件事件：`POST /api/v1/plugin/CloudDrive2Notify/file_notify?apikey=<密钥>`
     - 挂载事件：`POST /api/v1/plugin/CloudDrive2Notify/mount_notify?apikey=<密钥>`
   - 自动将 CloudDrive2 的 `create / modify / delete / rename` 细化为 **6 类动作**：新增、修改、删除、移动、重命名、移动并重命名。
   - 支持自定义 `webhook_secret`，留空则自动使用 MoviePilot 系统 `API_TOKEN`（常量时间比对，未配置密钥时一律拒绝）。

2. **路径过滤与智能降噪**
   - **路径白名单 / 黑名单**：支持目录前缀（带路径边界保护）、glob 通配符（`*` / `?` / `[`）以及 `re:` 正则表达式，支持 `#` 注释。对移动/重命名等双路径事件：白名单任一端命中即放行；黑名单仅当两端同时命中才静默。
   - **默认瞬态噪声过滤**：默认自动忽略 `*.clfstmp`、`*.clfstmp.progress`、`.keep`、`.DS_Store`、`Thumbs.db`、`desktop.ini`、`*.part`、`*.tmp`。
   - **重复文件成对假改名抑制**：当网盘同目录存在同名副本（如 `file.mp4` 与 `file(1).mp4`）引发 `A ↔ A(1)` 往返 rename 抖动时，自动成对识别并折叠抑制，看板保留降噪统计。
   - **瞬态先增后删抵消**：同一汇总批次内对同一路径先 `create` 后 `delete`（中间无移动/改名）时自动抵消。

3. **双阈值防抖汇总器**
   - **静默等待（`aggregate_wait`，默认 20 秒）**：持续有新变化时重置计时，等一批操作静默后再合并成一条消息发送；
   - **最大等待上限（`aggregate_max_wait`，默认 120 秒）**：从该批首条事件起算，到达上限强制推送，避免长时间连续写入时迟迟收不到通知；
   - **单批条数上限（`aggregate_max_items`，默认 100 条）**：达到上限立即推送；
   - 保存或调整配置时不会清空队列中的待发事件；插件停止或重载时自动优雅刷出残余批次；挂载事件始终实时推送不进聚合队列。

4. **零依赖 gRPC-Web 同步与主动健康巡检**
   - 内置纯 Python Protobuf Wire Codec 与 gRPC-Web 客户端，直接通过 HTTP/1.1 通信（无需额外安装 `grpcio` 或 `protobuf` 编译依赖）。
   - **一键同步 `webhook.toml`**：自动判断新增或更新目标配置文件，写入后立即回读校验 `isValid=true`，免重启 CloudDrive2 即刻生效；同时在配置页提供脱敏 TOML 模板预览，方便手工配置。
   - **4 项主动健康巡检（状态变化触发 + 冷却防轰炸）**：
     - **CD2 连通性**：连续失败达阈值后告警，恢复在线后推送恢复通知；
     - **挂载点掉线**：探测 `autoMount=true` 但未挂载成功的条目及失败原因，恢复后通知；
     - **上传失败队列**：按 `pageNumber=0` 分页扫描（兼容不开启 `getAll` 的服务端），捕获 `Error / FatalError` 任务；
     - **备份任务异常**：检测任务 `Error`、实时监听 `WatcherError` 以及最新 `TaskError`（自动将 UTC 时间戳转换为本地时间）。

5. **独立定向渠道与双轨排版**
   - 主通知与告警通知（挂载掉线、巡检异常）可分别指定推送渠道与消息类型，不影响 MoviePilot 全局设置。
   - 同时生成整洁纯文本（无裸露 `*`/`#` 标记，自动提取公共父目录缩短路径）与 MoviePilot v3 原生富文本卡片块（`NotificationContent`）。
   - 支持隐私模式（关闭通知路径展示，仅发数量汇总；完整路径仍保留在插件看板供排查）。

---

## 架构概览

```mermaid
flowchart LR
    CD2["CloudDrive2<br/>Webhook / gRPC-Web"] -->|"POST file_notify / mount_notify"| API["动态路由鉴权"]
    API -->|"路径黑白名单 / 瞬态噪声"| AGG["双阈值防抖聚合器<br/>(静默 + 上限 + 条数)"]
    AGG -->|"假改名抑制 / 先增后删抵消"| FMT["双轨排版 + 定向路由"]
    FMT --> MP["MoviePilot 通知渠道"]
    MON["主动健康巡检器<br/>(连通 / 挂载 / 上传 / 备份)"] <-->|"零依赖 gRPC-Web"| CD2
    MON -->|"状态变化 + 冷却去重"| FMT
```

---

## 快速配置指南

1. **安装插件**：在 MoviePilot **「设定 → 插件市场」** 中添加 `https://github.com/ZACKLZ/MoviePilot-Plugins/`，搜索并安装 **CloudDrive2 通知管家（`CloudDrive2Notify`）**。
2. **基础设置**：在「基础与通知」页签开启 **启用插件** 与 **开启消息推送**，按需选择主通知渠道/消息类型与告警独立渠道。
3. **接入 CloudDrive2（二选一）**：
   - **推荐（一键同步）**：在「CD2 连接与同步」页签填入 CloudDrive2 地址（如 `http://192.168.1.100:19798`）、API Token（具备 Webhook/挂载/备份/上传读取权限）以及 MoviePilot 内网回调地址（如 `http://192.168.1.100:3000`），勾选 **一键同步到 CD2** 并保存；
   - **手工配置**：复制页签底部的 **webhook.toml 脱敏预览**，将 `YOUR_API_TOKEN` 替换为你的密钥后写入 CloudDrive2。
4. **开启主动巡检（可选）**：完成 CD2 地址与 Token 配置后，在「主动巡检」页签开启定时巡检（默认 `*/15 * * * *`），并可勾选 **立即巡检一次** 验证连通性与看板展示。

---

## 路径过滤规则语法

每行一条规则，忽略空行与 `#` 开头的注释：

```text
# 目录前缀（精确匹配目录边界，/cloud/temp 不会误匹配 /cloud/temp2）
/cloud/temp

# glob 通配符（匹配完整路径或文件名）
*.nfo
*/cache/*

# 正则表达式（以 re: 开头）
re:/\.Trash/
```

---

## 常见配置项

| 配置项 | 默认值 | 说明 |
|---|---|---|
| `webhook_secret` | 空 | 自定义 Webhook 密钥；留空时默认校验 MoviePilot `API_TOKEN` |
| `notify_channel` / `notify_mtype` | 跟随全局 / `Manual` | 普通文件变动与恢复通知的推送渠道和消息类型 |
| `alert_notify_channel` / `alert_notify_mtype` | 同主渠道 | 挂载掉线/卸载、健康巡检异常的独立告警通道 |
| `aggregate_wait` / `aggregate_max_wait` | `20` / `120` 秒 | 防抖静默等待时间与单批最长等待上限 |
| `aggregate_max_items` | `100` | 单批累计事件上限，到达后立即推送 |
| `detail_limit` | `10` | 单条通知最多展示的文件明细条数（`0` 表示不限制） |
| `show_file_name` | 开 | 关闭后通知隐藏路径明细，完整路径仍记录在看板中 |
| `ignore_default_noise` | 开 | 自动忽略常见临时与占位文件 |
| `suppress_duplicate_rename` | 开 | 抑制同目录副本触发的 `A ↔ A(1)` 往返假改名 |
| `cancel_transient_create_delete` | 开 | 自动抵消同批内先创建后删除的瞬态文件 |
| `monitor_cron` | `*/15 * * * *` | 主动健康巡检周期 |
| `connectivity_fail_threshold` | `2` | 连续探测失败多少次后才触发离线告警 |
| `alert_cooldown_minutes` | `60` | 同一未恢复异常的重复告警冷却分钟数 |

---

## 常见问题

- **没有收到 Webhook 通知怎么办？**
  请依次确认：插件已启用、CD2 回调地址可被 CD2 容器局域网直连、URL 中 `apikey` 与密钥一致、目标通知渠道已允许对应消息类型（如 `Manual`）。也可在「基础与通知」页签勾选「发送一次测试通知」排查渠道连通性。
- **配置了 `cd2_url` 和 Token 但巡检提示鉴权或权限不足？**
  请确认该 CD2 API Token 已授予读取运行时信息、挂载点、上传列表与备份任务的权限；如需一键写入 `webhook.toml`，还需具备 Webhook 读写权限。
- **为什么只保留「主动巡检」的异常告警而没有重复刷屏？**
  巡检器采用状态变化触发（Edge-Triggered）机制：相同异常在冷却期内保持静默，恢复正常后自动推送恢复通知；如需立即查看完整健康摘要，可在「主动巡检」页签打开「立即巡检一次」。
