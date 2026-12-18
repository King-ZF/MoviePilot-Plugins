# 绿联社区签到（UGreenCheckin）

面向绿联私有云社区（`https://club.ugnas.com`）的 MoviePilot v2 / v3 自动签到插件。直接调用社区官方打卡接口完成每日签到，支持 MoviePilot CookieCloud 自动同步、签到后页面复查核验与官方签到月历展示，无需额外运行无头浏览器脚本。

---

## 核心特性

1. **真实触发官方签到接口（`action=sign`）**
   - 自动访问 `GET /plugin.php?id=ugreen_checkin` 提取当前会话的动态 `formhash`；
   - 未签到时向官方接口 `POST /plugin.php?id=ugreen_checkin&action=sign` 提交 `checkinsubmit=yes&formhash=<值>`；
   - **强制二次复查核验**：POST 返回成功后立即再次 GET 签到页，确认页面确实变为「今日已签到」并读取最新连续签到天数、当前总积分与官方签到月历，绝不靠单一响应“盲报成功”。
2. **CookieCloud 自动同步 + 手动 Cookie 兜底**
   - 原生兼容 MoviePilot v3 与 v2 的 CookieCloud 组件，自动从 `ugnas.com` / `club.ugnas.com` 多个子域键中按优先级合并完整登录 Cookie（保留 `*_auth` 等核心会话键）；
   - 支持 4 种凭证策略：**CookieCloud 优先**（默认）、手动 Cookie 优先、仅 CookieCloud、仅手动 Cookie。
3. **半夜准时防断签 + 随机抖动**
   - 默认每天 **`00:10`**（`10 0 * * *`）自动执行；
   - 支持可配置定时随机延迟上限（默认 `0~180` 秒），手动点击「立即执行」不等待。
4. **可视化签到月历看板与定向通知**
   - 插件详情页展示账号、用户组、连续签到天数、当前积分、本月已签天数与本月收益，以及同步官方页面的**每日签到月历**与历史执行记录；
   - 支持按结果过滤通知（全部通知 / 仅新签成功或异常 / 仅异常告警）以及插件级独立指定推送渠道与消息类型（MP v3 富文本 + 纯文本双轨适配）。

---

## 快速配置指南

1. **添加插件仓库并安装**：在 MoviePilot **「设定 → 插件市场」** 中添加 `https://github.com/ZACKLZ/MoviePilot-Plugins/`，搜索安装 **绿联社区签到（UGreenCheckin）**。
2. **准备登录态（二选一，推荐 CookieCloud）**：
   - **CookieCloud（推荐）**：浏览器登录 `https://club.ugnas.com/` 并正常同步到 MoviePilot 已启用的 CookieCloud 即可，插件页手动 Cookie 可直接留空；
   - **手动 Cookie**：从浏览器开发者工具复制 `club.ugnas.com` 请求头中的 Cookie（包含 `6LQh_2132_auth=...` 与 `6LQh_2132_saltkey=...`）填入表单即可。
3. **保存前先验证**：
   - 勾选 **「启用插件」**；
   - 首次测试可勾选 **「仅检测登录与状态（只读）」** 或 **「立即执行一次签到」**，保存后去详情页查看月历与积分是否正常识别。

---

## 配置项说明

| 配置项 | 默认值 | 说明 |
|---|---|---|
| `cron` | `10 0 * * *` | 每日自动签到时间，默认半夜 `00:10` |
| `random_delay_max` | `180` | 定时触发随机延迟上限（秒），`0` 表示准点执行；手动触发不延迟 |
| `cookie_source` | `cookiecloud_first` | 凭证策略：CookieCloud 优先 / 手动优先 / 仅 CookieCloud / 仅手动 |
| `cookie` | 空 | 可选手动 Cookie（填写后在对应策略下作主用或兜底） |
| `notify_mode` | `always` | 定时通知策略：每次都通知 / 仅新签成功或异常 / 仅登录失效与异常 |
| `notify_channel` / `notify_mtype` | 跟随全局 / `Plugin` | 可按插件单独指定通知渠道（如企业微信、飞书等）与消息类型 |
| `proxy` | 空 | 可选 HTTP/SOCKS 代理地址，国内直连一般留空 |
| `retry_count` / `retry_interval` | `2` / `30` | 遇到临时网络超时或 5xx 时的重试次数与等待秒数（登录失效不会盲目重试） |
| `history_days` | `30` | 历史签到记录保留天数（最多保留 90 条） |

---

## 常见问题

- **提示「登录态失效」怎么办？**
  绿联统一的 OAuth 登录态通常约 3~4 周过期一次。收到失效告警后，在常用浏览器重新登录一次 `club.ugnas.com`：若使用 CookieCloud，等待同步（或到 MP 执行一次同步）即自动恢复；若用手动 Cookie，更新表单粘贴即可。
- **会明文记录或推送 Cookie 吗？**
  不会。所有日志、持久化状态和消息通知仅输出「凭证来源名称」和字符长度/鉴权布尔标志，绝不落盘或打印真实 Cookie 值。
- **已经在电脑跑其它签到工具，同时开启会重复扣分吗？**
  插件每次签到前都会先 GET 签到页检测「今日已签到」状态，若今日已签则幂等跳过并更新月历，不会重复请求打卡接口。
