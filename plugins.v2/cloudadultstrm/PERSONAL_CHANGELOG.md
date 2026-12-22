# 个人二次开发日志（personal 分支）

## v2.3.1 — 修复 AVdb/CD2 API Token root_dir 造成的保存路径重复嵌套（2026-12-22）

- **问题**：CloudDrive2 中 AVDB API Token 设置了 `root_dir=/115open/云下载/电视剧`。AVdb 把 `save_path` 传给该 Token 时，CD2 会把 `save_path` 拼在 `root_dir` 之后，导致插件传入完整 `/115open/云下载/电视剧/洗板/云端洗版临时目录` 后实际落盘到 `/115open/云下载/电视剧/115open/云下载/电视剧/洗板/云端洗版临时目录`，候选扫描不到且目录层级重复。
- **修复**：新增 `cu_cd2_token_root` 配置（界面「CD2 API Token 根目录（可选）」）与 `to_avdb_save_path()` / `CloudUpgrader.avdb_save_path()`；配置 Token `root_dir` 后，提交 AVdb 前自动把 CD2 原生保存路径转换为相对 Token 根目录的路径（例如 `/洗板/云端洗版临时目录`），并校验临时目录必须位于 Token 根目录内；留空时保持完整 CD2 原生路径旧行为。
- **兼容**：原 `cu_dav_root_prefix` / `cu_cd2_root_prefix` 行为不变；旧配置升级自动补默认值（`cu_cd2_token_root=""`）。
- **测试**：新增路径转换单元断言与插件集成测试（`test_plugin_avdb_submit_relative_to_cd2_token_root`）；完整插件测试 `84 tests OK (skipped=1)`。
- **涉及文件**：`cloud_upgrade.py`、`__init__.py`、`README.md`、`tests/test_cloud_upgrade.py`、`tests/test_plugin_integration.py`、根仓库 `package.v2.json`。

## v2.3.0 — 直接 115 洗版场景完善（增量，未推送）

日期：2026-12-21
基础：v2.2.0（`personal`）
分支：`personal`

### 1. v2.2.0 已有实现与本次需求对照

| 需求 | v2.2.0 状态 | v2.3.0 变更 |
|---|---|---|
| 多层级递归扫描 | 递归 + 深度限制，但扫描时父目录被多切一层，父目录回退实际不可用 | 修正父目录层级；支持任意常规层级（`JAV_output/演员分类/番号-C 演员/...`），深度上限 20 |
| 无版本标识旧片纳入 | 已支持（默认按未破解旧片 `censored` 处理） | 保留 |
| 文件名/父目录冲突 | 未检测 | 文件名与父目录番号冲突时 `SKIP` 并记录原因 |
| 独立排除目录 | 仅有内置临时/备份跳过与少量边车目录 | 新增 `cu_exclude_dirs` 多目录配置（绝对/相对/`目标目录名/子目录`，中文/空格/URL 编码），整棵子树跳过；内置排除 trailers/backdrops/extrafanart/花絮/预告片等并统计排除目录数 |
| 保留原目录结构 | 已支持：新版回原父目录、备份保留相对结构 | 保留并增加测试断言 |
| 新版命名规则 | 直接沿用候选文件名（含来源/广告名） | 统一 `番号-LTX.ext` / `番号-LTX-C.ext`；保留候选真实扩展名，丢弃来源/广告名；`-C` 仅新版自身确认（候选名标记或候选关联中文字幕），不继承旧文件名 `-C`；名称冲突禁止覆盖转人工确认 |
| 外挂字幕保留/重命名 | 未实现 | 新增 `.srt/.ass/.ssa/.vtt/.sub/.idx` 明确同名关联字幕计划；替换后按新版名重命名并保留语言/格式后缀；演练、冲突检查、失败还原、恢复备份还原字幕名；歧义/冲突/关闭开关时保留原名并记录原因 |
| 元数据完全不动 | 未主动处理，但目录排除不完整可能误扫 | 默认排除资源目录，NFO/海报/背景/thumb 等只读跳过；测试验证字节级未变化 |
| 同番号多版本 | 已有目标版本/多文件冲突、候选去重、媒体占用检查 | 保留并强化 AVdb 提交跨行去重、候选不被多个任务复用 |
| WebDAV/CD2 路径 | 混用同一种路径，AVdb 直接传 WebDAV 路径 | 三目录使用 WebDAV 相对路径；新增 `cu_dav_root_prefix`/`cu_cd2_root_prefix`（默认 `/115open`）；`normalize_config_cloud_path`/`to_cd2_path` 去重 `/115open`、`/dav`、支持完整 URL 与 URL 编码；`WebDAVClient.build_url` 防止重复 `/dav` 与尾段；AVdb `save_path` 自动转 CD2 原生路径；界面新增路径说明 |
| AVdb 联动 | 返回提交即视为已提交，未校验完整性 | 仍只提交一次（跨行媒体去重），记录 `submitted_tid` 与预期大小 `expected_size`；候选必须真实存在于临时目录、大小>0、非临时后缀、标识符/版本匹配、与预期大小一致；执行前再次实时核验 |
| 减少 115 操作 | 每个目录一轮一次；`MOVE` 前重复 `stat` 较多 | 保持每目录每轮只列一次、不重复深入；目标文件快照复用于名称/字幕冲突检查；执行预检复用已通过状态减少重复属性查询；`MOVE` 直接落到目标文件名，同时完成改名（减少一次改名操作）；请求间隔覆盖扫描与移动；已完成/执行中任务不重开 |
| 请求间隔/数量/熔断 | 数量限制、执行失败熔断已有 | 请求间隔也用于目录遍历；连续读取失败熔断；WebDAV 401/403 认证异常立即暂停；执行失败仍熔断 |
| 独立任务看板 | 基础统计与任务表 | 新增扫描视频数、排除目录数、重复标识数、候选数/已提交 AVdb、字幕拟重命名；任务表新增最终路径、备份路径、候选下载状态、字幕结果、回滚/恢复状态、原文件完整路径；无旧分区/巡检/STRM 数据也能显示看板 |
| 状态机/恢复/一次性操作 | 已有状态机、恢复、开关复位 | 增加字幕步骤与恢复幂等处理；一次性任务结果保存到 `last_cu_test_result` / `last_cu_confirm_summary` / `last_cu_recover_summary` / `last_cu_restore_result`（扫描/执行已有）；停止事件按任务捕获，避免重载后丢失 |
| 数据库 | schema v1 | schema v2：`cu_tasks` 新增 `expected_size`、`subtitle_plan`、`subtitle_status`、`subtitle_detail`；自动迁移旧库 |

### 2. 本次修改文件

| 文件 | 变更 |
|---|---|
| `cloud_upgrade.py` | 路径转换与去重、排除目录解析与遍历、父目录番号回退/冲突、新版命名、字幕关联/计划/执行/还原/恢复、候选预期大小校验、schema v2 迁移、认证异常暂停、预检复用、扫描报告新增字段 |
| `__init__.py` | 版本 2.3.0；新增配置解析与默认值；构造器传入排除目录/路径前缀/字幕开关；表单新增路径说明、排除目录、前缀、字幕开关并更新提示；看板重写新增指标与列；一次性结果记录；停止事件捕获 |
| `webdav.py` | `build_url` 防止重复 `/dav` 及基础 URL 尾段重复 |
| `tests/test_cloud_upgrade.py` | 新增 18 项：路径转换/去重、排除目录边界、深层递归与父目录冲突、新版命名与 `-C` 判定、字幕重命名/冲突/失败还原/歧义/演练/禁用/崩溃恢复、候选完整性与 CD2 保存路径、认证暂停、schema v1→v2 迁移等 |
| `tests/test_plugin_integration.py` | 测试路径改为 WebDAV 相对路径（默认 `/115open` 前缀）；新增无旧配置看板、插件 AVdb 路径转换、一次性扫描实际执行记录；表单默认值断言扩展 |
| `README.md` | 版本 2.3.0，第 6 节更新以上能力与路径格式说明 |

### 3. 新增配置项

| 配置 | 默认 | 说明 |
|---|---|---|
| `cu_exclude_dirs` | `""` | 独立排除目录，多行/逗号分隔；支持绝对 WebDAV 路径、相对目标目录路径、`目标目录名/子目录`；跳过整棵子树 |
| `cu_dav_root_prefix` | `/115open` | CD2 WebDAV 根对应的网盘路径前缀；用于去重 `/115open`；WebDAV 根为 `/` 时留空 |
| `cu_cd2_root_prefix` | `/115open` | AVdb 保存路径（CD2 原生）前缀；与相对 WebDAV 路径拼接，不重复 |
| `cu_rename_subtitles` | `true` | 替换成功后安全重命名明确关联的外挂字幕（仍受冲突/歧义/演练约束） |

`cloud_upgrade.db` 迁移到 schema_version=2，旧任务保留，新列自动补默认值（`subtitle_plan='[]'`）。

### 4. 实际测试结果（2026-12-21，Python 3.12.16，Windows）

```text
python3.12 -m unittest discover -s tests -v
Ran 83 tests — OK (skipped=1)
```

跳过 1 项为原有 `inode_index` 在 Windows 的 `st_ino` SQLite 限制；其余覆盖本次全部新增与原有回归。

### 5. 已知限制 / 潜在风险

- 时间轴兼容性：WebDAV 无法校验外挂字幕与新版视频时间轴是否一致，模块仅按“同名/仅语言后缀关联”安全重命名并在计划说明中标注，最终需由下游 LitePan + MDC-NG 刮削时确认；无法明确关联的字幕保留原名。
- 真实 115 / CD2 未做写操作测试：`MOVE` 目标路径改名能力遵循 WebDAV 标准并在 Mock WebDAV 验证；真实部署需先在独立测试目录用少量文件验证（执行前会校验目标不存在、`Overwrite:F`、移动后存在性/大小；失败自动回滚）。
- 候选“完整”判定依赖云端可见文件大小与（若通过 AVdb 提交）ed2k 预期大小、非临时后缀及执行前大小一致性；无法直接读取 115 离线任务内部状态。
- “避免重复遍历”目前为每轮回合每个目录只列一次、已完任务不重开、快照复用减少属性查询；未实现跨轮次目录快照缓存（WebDAV 目录 ETag/变更语义不可靠，避免漏检新文件）。
- `cu_max_concurrency` 仍保留配置但顺序执行（安全优先，实际并发上限 1）。
- 看板状态筛选仍通过配置项 `cu_dashboard_status` 切换（不改宿主权限/API 模型）。
- 本次未合并/推送 `main`，未修改原作者仓库；按约定等待确认后再推送自己 fork 的 `main`。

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
