# MoviePilot-Plugins

[![MoviePilot](https://img.shields.io/badge/MoviePilot-v3%20%7C%20v2-6366f1)](https://github.com/jxxghp/MoviePilot)
[![License](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)

## 添加到 MoviePilot 插件市场

在 MoviePilot **「设定 → 插件市场」** 中添加仓库地址：

```text
https://github.com/ZACKLZ/MoviePilot-Plugins/
```

---

## 插件清单

| 图标 | 插件名称 | 插件 ID | 当前版本 | 核心能力 | 详细文档 |
|---|---|---|---|---|---|
| <img src="icons/CloudAdultStrm.png" width="40" height="40" alt="CloudAdultStrm" /> | **115成人STRM管家** | `CloudAdultStrm` | `v2.1.11` | 免 FUSE 纯 WebDAV 云端清洗转移 + 空目录清理、Emby/Jellyfin 删片 4 重护栏联动清 115、AVdb LTX 破解洗版（智能退避接力 + 事件验收先立后破）、三端一致性巡检、独立渠道定向通知 | [查看完整文档 →](plugins.v2/cloudadultstrm/README.md) |
| <img src="icons/UGreenCheckin.png" width="40" height="40" alt="UGreenCheckin" /> | **绿联社区签到** | `UGreenCheckin` | `v1.0.1` | 绿联私有云社区（`club.ugnas.com`）每日自动签到（提取 `formhash` 直调 `action=sign` + 签到后页面复查）、CookieCloud 自动同步、首次安装 `00:13~05:45` 随机默认定时 + 随机抖动、官方签到月历看板与定向通知 | [查看完整文档 →](plugins.v2/ugreencheckin/README.md) |
| <img src="icons/CloudDrive2Notify.png" width="40" height="40" alt="CloudDrive2Notify" /> | **CloudDrive2 通知管家** | `CloudDrive2Notify` | `v1.0.1` | CloudDrive2 Webhook 文件/挂载实时通知、路径黑白名单与智能降噪（临时噪声/重复文件假改名/先增后删抵消）、双阈值防抖汇总、零依赖 gRPC-Web 一键同步 `webhook.toml`、连通/挂载/上传/备份 4 项主动健康巡检与极简双轨定向通知 | [查看完整文档 →](plugins.v2/clouddrive2notify/README.md) |

---

## CloudAdultStrm 简介

> 完整配置指南、避坑清单与 AI Agent 架构速览请见 👉 **[plugins.v2/cloudadultstrm/README.md](plugins.v2/cloudadultstrm/README.md)**

### 为什么做它？（原先的传统整理方式 vs 现在的优化思路）

- **❌ 原先没有本插件时（传统重资产链路）**：  
  需要先将 5~10 GB 视频**下载到本地硬盘** → 在本地清洗广告、改名并**刮削元数据（NFO / 封面 / 剧照）** → 再把整套视频和元数据**重新上传回 115 网盘** → 最后再同步生成 STRM 进 Emby。不仅反复吃满本地空间和家宽上行带宽，用 FUSE 挂载直刮还极易触发 115 风控；后期在 Emby 看完删片或升级洗版更是全靠手工。
- **✅ 现在的优化思路（全云端零落地 + 本地轻量硬链闭环）**：  
  将 **「云端大视频」** 与 **「本地元数据」** 彻底解耦——
  1. **视频全程不下盘、不上传、零 FUSE**：AVdb / 115 离线直接落盘云端下载目录，插件通过 **CD2 WebDAV** 秒级提纯番号/片名、清广告杂项、移平进待刮削目录并安全清理搬空的空壳子目录；
  2. **本地只读写 KB 级 `.strm` 与元数据**：OneStrm 生成轻量 `.strm`，刮削器（NGi / MDC-NG）以**硬链接**方式输出成品库并将 NFO / 封面 / 字幕全部留在本地磁盘，秒刮秒展免风控；
  3. **SQLite Inode 索引打通删片与洗版闭环**：Emby 看完删片时经 4 重防误删护栏精准单删 115 源文件与本地硬链 STRM（老库直存片源自动避让，与 OneStrm / RemoveLink 三轨零冲突）；LTX 洗版推送后自动触发 **`+2m / +10m / +30m / +60m / +120m`** 队列感知智能退避搬运（洗完即停 + 4 小时兜底），新版入库后秒级验收并清理老版（先立后破）。

```mermaid
flowchart LR
    A["115 云端下载目录<br/>(AVdb / 离线直落)"] -->|"① 纯 WebDAV 云端清洗转移<br/>(零落地 / 零上传 / 零 FUSE)"| B["115 云端待刮削目录<br/>(平铺干净视频)"]
    B -->|"OneStrm / Symedia<br/>生成 KB 级 STRM"| C["本地原始 STRM 目录"]
    C -->|"NGi / 刮削器<br/>硬链输出 + 本地元数据"| D["本地成品媒体库<br/>(STRM + NFO + 封面)"]
    D -->|"Emby 看完删片"| E["② 4重护栏 + Inode 反查<br/>精准清 115 与本地硬链"]
    E --> B
    E --> C
    D -.->|"③ LTX 洗版推 AVdb<br/>智能退避搬运 + 先立后破"| A
```

---

## 目录结构

```text
MoviePilot-Plugins/
├── package.v2.json                 # MoviePilot v2/v3 插件市场统一清单
├── icons/                          # 各插件专属图标
│   ├── CloudAdultStrm.png
│   ├── CloudDrive2Notify.png
│   └── UGreenCheckin.png
├── plugins.v2/                     # 各插件源码与独立详细文档
│   ├── cloudadultstrm/
│   │   ├── README.md               # CloudAdultStrm 完整说明与配置指南
│   │   └── ...
│   ├── clouddrive2notify/
│   │   ├── README.md               # CloudDrive2Notify 完整说明与配置指南
│   │   └── ...
│   └── ugreencheckin/
│       ├── README.md               # UGreenCheckin 完整说明与配置指南
│       └── ...
└── tests/                          # 自动化单元测试
```

---

## 本地测试

```bash
python3 -m unittest discover -s tests -v
```

## License

[MIT](LICENSE)
