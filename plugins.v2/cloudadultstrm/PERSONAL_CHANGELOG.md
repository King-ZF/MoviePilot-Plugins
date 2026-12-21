# 个人二次开发日志（personal 分支）

## v2.2.0 — 115 网盘直接洗版（纯云端独立模块）

日期：2026-12-21
基础版本：v2.1.14（上游 `main`）
分支：`personal`

### 1. 新增与修改文件

| 文件 | 变更 | 说明 |
|---|---|---|
| `cloud_upgrade.py` | **新增** | 独立纯云端洗版模块：路径边界校验、版本识别、候选匹配、SQLite 任务库、安全替换状态机、回滚、崩溃恢复、防重复、熔断、演练模式、可选 AVdb 候选提交 |
| `tests/support.py` | **新增** | Mock WebDAV / Mock AVdb / MoviePilot 桩；无第三方依赖 |
| `tests/test_cloud_upgrade.py` | **新增** | 单元 + 模拟集成测试（30+ 用例） |
| `tests/test_plugin_integration.py` | **新增** | 插件生命周期、表单/看板、纯云端验收、并发、暂停、重启用例 |
| `tests/test_regression.py` | **新增** | 原有 WebDAV / sanitizer / models / organizer / deleter / inode / LTX 辅助函数回归测试 |
| `webdav.py` | **小改** | `propfind()` 额外请求并解析 `getlastmodified` / `getetag`（新增 `mtime`/`etag` 字段，旧字段与安全限制不变） |
| `__init__.py` | **增量** | 新配置项、一次性开关、定时服务、手动任务方法、独立表单页签、独立看板、通知格式化、`stop_service` 释放；旧模块逻辑不变 |
| `README.md` | **增量** | 版本徽章、第 6 节纯云端模式说明、测试命令；原作者正文和既有章节未删改 |
| `PERSONAL_CHANGELOG.md` | **新增** | 本日志 |

### 2. 独立任务数据库（`cloud_upgrade.db`，存于插件数据目录）

`cu_tasks` 表（`UNIQUE(target_root, orig_path)` 防重复）：

| 字段 | 用途 |
|---|---|
| id | 任务 ID（看板 `#ID`，恢复备份时填写） |
| media_key | 解析出的番号/媒体标识 |
| target_root / orig_path / orig_parent / orig_name | 扫描目标根与旧文件信息 |
| orig_size / orig_mtime / orig_etag | 旧文件属性（大小必校验，mtime/etag 接口支持则记录） |
| orig_version | `target` / `old_crack` / `censored` |
| candidate_path / candidate_size / candidate_name | 临时目录匹配到的新版本 |
| backup_path / new_path | 预先计算的备份路径与新位置（保留原相对父目录） |
| status / step | 状态机与执行步骤（崩溃恢复依据） |
| skip_reason / detail | 跳过/失败原因与操作说明 |
| attempts / submitted_tid / created_at / updated_at | 尝试次数、AVdb 去重、时间 |

`cu_meta` 表：`schema_version`、`last_scan_at`、`last_scan_summary`、`paused`。

自动建表 + `PRAGMA table_info` 增量补列迁移；不读写 MoviePilot 内部数据库，不修改 `ltx_upgrade.db` / `inode_index.db` / 原有三张审计表。

### 3. 任务状态机

```
扫描分类:
  UP_TO_DATE         已是目标版本
  PENDING            可升级但暂无匹配候选（detail 说明等待）
  READY              候选已匹配并预检通过，待人工确认（require_manual_confirm=true）
  CONFIRMED          已确认/自动确认，待执行
  NEEDS_REVIEW       冲突/多处候选/多分段/文件变化等，需人工处理
  SKIP               广告、无法解析、按配置跳过等

执行（先立后破）:
  CONFIRMED/READY
    → EXECUTING(step=move_old)   校验路径白名单 + 实时 stat 预检
        MOVE 旧文件 → 备份目录（禁止覆盖）
    → EXECUTING(step=move_new)
        MOVE 候选 → 原文件父目录（禁止覆盖）
    → EXECUTING(step=verify)
        重新查询新文件存在且大小一致、备份存在、原位置已清空
    → COMPLETED
  失败 → EXECUTING(step=rollback)
        新文件退回临时目录 → 备份移回原位
    → ROLLED_BACK（成功）/ ROLLBACK_FAILED（需人工）

手动恢复备份（按任务 ID）:
  COMPLETED/ROLLBACK_FAILED
    → 新版退回临时目录 → 备份移回原位 → RESTORED
```

所有状态变更写库后再进入下一步；重启后 `recover_interrupted()` 只依据云端实时状态判断，不盲目重放 MOVE。连续失败达到阈值自动 `paused=1` 暂停。

### 4. 新增配置项

基础：`cu_enabled`（默认 `false`）、`cu_dry_run`（默认 `true`）、`cu_target_root`、`cu_temp_root`、`cu_backup_root`、`cu_recursive`、`cu_region`、`cu_target_keywords`、`cu_old_crack_keywords`、`cu_upgrade_censored`、`cu_upgrade_old_crack`、`cu_require_manual_confirm`。
运行：`cu_cron`、`cu_max_per_run`、`cu_max_concurrency`（v1 顺序执行以保证安全，实际并发上限 1）、`cu_request_interval`、`cu_max_retries`、`cu_task_timeout`、`cu_breaker_threshold`、`cu_submit_candidates`。
看板：`cu_dashboard_status`。
一次性动作（保存后立即复位）：`run_cu_test_now`、`run_cu_scan_now`、`run_cu_dry_report_now`、`run_cu_confirm_all_now`、`run_cu_execute_now`、`run_cu_pause_now`、`run_cu_resume_now`、`run_cu_recover_now`、`run_cu_restore_now` + `cu_restore_task_id`。

### 5. 安全限制

- 目标/临时/备份目录非根（至少 2 层）、彼此不相等且不互相包含；所有路径先规范化并拒绝 `..`、控制字符、盘符。
- `MOVE` 前 `stat` 预检 + `Overwrite:F` + 移动后双向存在性校验；禁止覆盖。
- 不调用任何目录删除；不使用 `delete_file`。
- 演练模式：仅读取、解析、计划与写审计，不提交下载、不 MOVE、不 DELETE。
- 旧文件只进备份目录，不永久删除。
- 日志/通知/看板不输出 WebDAV 密码、Cookie、Token、Authorization。
- 同媒体标识/同原始路径/同候选文件活跃任务去重；同一次执行不会重放已完成任务。
- `_cu_lock` 非阻塞互斥串行化手动与定时任务；`stop_service()` 停止事件阻止后续操作。

### 6. 测试结果（2026-12-21，Python 3.12.16，Windows）

```text
python3.12 -m unittest discover -s tests
Ran 62 tests — OK (skipped=1)
```

- 跳过 1 项：`test_inode_index_rebuild_with_hardlink`（Windows `st_ino` 超出 SQLite INTEGER 范围，属于原有 `inode_index.py` 平台限制，未改动）。
- 覆盖场景：路径边界/编码/中文空格、版本识别、候选精确匹配/不唯一/未就绪、冲突与多分段、广告/非视频、任务去重、状态转换、演练无副作用、正常替换、移动失败回滚、回滚失败、崩溃恢复（已移旧/未移动/已落地/不确定状态）、恢复备份、熔断暂停、WebDAV 认证/超时、AVdb 提交去重、手动与定时并发串行、模块关闭时原插件行为、表单/看板/一次性开关、原有模块回归。

### 7. 已知限制与风险

- 最大并发数当前未并行执行（顺序执行，配置项仅保留）。
- 非视频文件只在扫描汇总中计数，不逐条入库（视频文件与疑似广告视频会入库记录）。
- 状态机依赖 WebDAV 服务端 `Overwrite:F` 语义与 `PROPFIND` 可见性快照；CD2/115 最终一致性延迟下，移动后校验若短暂不可见会按失败回滚，属于保守安全行为。
- 未在真实 115 网盘做任何写操作测试；真实网盘验证需用户确认后，使用独立测试目录和少量测试文件进行。
- 看板「任务状态筛选」通过配置项 `cu_dashboard_status` 切换后重新打开详情页生效（当前插件未新增交互式 API 端点，保持宿主鉴权/权限模型不变）。

### 8. 部署到 MoviePilot V3.3.7 的步骤（待用户确认后执行）

1. 备份 MoviePilot 数据目录中的插件配置与 `cloudadultstrm_*` 数据（含 `inode_index.db`、`ltx_upgrade.db` 及新 `cloud_upgrade.db`）。
2. 将 `personal` 分支代码更新到 MoviePilot 插件目录 / 本地插件仓库，重启 MoviePilot。
3. 在插件配置页检查原有页签配置无变化；新「115 网盘直接洗版」页签默认关闭且演练模式开启。
4. 依次填写目标目录、临时目录、备份目录 → 勾选「测试 WebDAV 连接」保存 → 查看通知结果。
5. 在演练模式下点击「生成演练报告」/「立即扫描一次」，在详情页看板核对任务计划与备份路径。
6. 需要真实执行时：关闭演练模式 → 扫描 → 人工核对（如启用需人工确认则先「确认所有待确认任务」）→「执行已确认任务」。
7. 如需停用：关闭「启用独立云端洗版」开关保存；历史任务保留在 `cloud_upgrade.db`。

### 9. 同步上游

```bash
git fetch upstream
git checkout personal
git merge upstream/main
```

`cloud_upgrade.py`、`tests/`、`PERSONAL_CHANGELOG.md` 为纯新增文件；冲突预期仅在 `__init__.py`（表单页签、默认配置、服务注册）与 `README.md`（版本与新增章节）。
