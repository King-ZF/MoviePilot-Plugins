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

<table width="100%">
  <thead>
    <tr>
      <th align="left" width="24%">插件</th>
      <th align="center" width="10%">版本</th>
      <th align="left" width="54%">核心能力</th>
      <th align="center" width="12%">文档</th>
    </tr>
  </thead>
  <tbody>
    <tr>
      <td><img src="icons/CloudAdultStrm.png" width="24" height="24" align="absmiddle" alt="CloudAdultStrm" />&nbsp;<a href="plugins.v2/cloudadultstrm/README.md"><strong>115成人STRM管家</strong></a><br/><code>CloudAdultStrm</code></td>
      <td align="center"><code>v2.1.14</code></td>
      <td>免 FUSE 纯 WebDAV 云端清洗转移与空目录清理、Emby/Jellyfin 删片 4 重护栏联动清 115（批量洗版免熔断）、AVdb LTX 破解洗版（全库分类自动发现 + 智能退避接力 + 先立后破）、三端一致性巡检、独立渠道定向通知</td>
      <td align="center"><a href="plugins.v2/cloudadultstrm/README.md">查看文档</a></td>
    </tr>
    <tr>
      <td><img src="icons/UGreenCheckin.png" width="24" height="24" align="absmiddle" alt="UGreenCheckin" />&nbsp;<a href="plugins.v2/ugreencheckin/README.md"><strong>绿联社区签到</strong></a><br/><code>UGreenCheckin</code></td>
      <td align="center"><code>v1.0.1</code></td>
      <td>绿联私有云社区（<code>club.ugnas.com</code>）每日自动签到（提取 <code>formhash</code> 直调 <code>action=sign</code> + 签到后页面复查）、CookieCloud 自动同步、首次安装 <code>00:13~05:45</code> 随机默认定时 + 随机抖动、官方签到月历看板与定向通知</td>
      <td align="center"><a href="plugins.v2/ugreencheckin/README.md">查看文档</a></td>
    </tr>
    <tr>
      <td><img src="icons/CloudDrive2Notify.png" width="24" height="24" align="absmiddle" alt="CloudDrive2Notify" />&nbsp;<a href="plugins.v2/clouddrive2notify/README.md"><strong>CloudDrive2 通知管家</strong></a><br/><code>CloudDrive2Notify</code></td>
      <td align="center"><code>v1.0.1</code></td>
      <td>CloudDrive2 Webhook 文件/挂载实时通知、路径黑白名单与智能降噪（临时噪声/重复文件假改名/先增后删抵消）、双阈值防抖汇总、零依赖 gRPC-Web 一键同步 <code>webhook.toml</code>、连通/挂载/上传/备份 4 项主动健康巡检与极简双轨定向通知</td>
      <td align="center"><a href="plugins.v2/clouddrive2notify/README.md">查看文档</a></td>
    </tr>
  </tbody>
</table>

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
