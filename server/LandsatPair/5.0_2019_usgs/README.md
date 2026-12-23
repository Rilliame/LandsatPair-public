# LandsatPair 2019 年像元提取

2019 年作为 2023 年正式导出后的下一年。按原始实测表筛选，2019 年有 2,067,873 条 pH 或总碱度请求，可用于扩大样本和跨年比较。年度请求数、候选影像数和正式导出的实测与影像配对数分别统计。

## 输入与结果

- 本目录是独立生产版本。沿用已建空间目录，使用 2026-12-12 的美国地质调查局（USGS）产品目录快照，在 runs/usgs_snapshot 下单独建立 2019 年版本索引。变更快照需重新核验输入和代码绑定。
- runs/production_2019/inputs.sqlite 是独立的全时期输入索引副本，共 60,043,442 条。生产入口只调度 2019 年 1 至 12 月，保留日期边界的候选记录。未复制 2023 年的像元、配对或月度账本。
- 离线检查覆盖 2,839 个网格与月份组合，共涉及 127,102 景目录影像。其中 5 景产品标识与 USGS 快照不同，所有景都能在快照中定位。实际需提取的景数以各月空间和时间匹配后的账本为准。此次核对不保证线上资源始终可读。
- Google Earth Engine（GEE）单项目 4 路，Microsoft Planetary Computer（MPC）4 路，按协调世界时（UTC）分旬派发。单写入者，批量 32，写入间隔参数 200 毫秒。沿用 2023 年版本选择、网络异常转交、像元提取和完整月份导出逻辑。
- 月度账本在 runs/production_2019/months，正式结果在 runs/production_2019/exports 各月子目录。manifest.json 为清单，candidate_scenes.parquet 为配对，pixels.parquet 为每对 3×3 的像元位置记录。9 个位置中可能含无效像元。

## 自动接续与核查

控制目录为 runs/production_2019_control。等待期间 handoff.json 的 checked_utc 每 60 秒更新，state 提示等待原因。progress.json 按阶段或原因变化更新。开始提取后查看 progress.json、run.log 和月度账本。

仅当 2023 年状态为 finished、12 个月全部 complete、无维护暂停、相关进程退出且锁可获取时才核验正式导出。逐月核对清单、版本绑定、账本、配对数和两个 Parquet 文件元数据行数，每对须有 9 个像元位置。任一条件未满足则继续等待。通过后再校验 2019 年环境、输入绑定、可用磁盘空间和启用状态，随后开始逐月处理。

## 2019 年生产接口变更（2026-12-17，北京时间）

2023 年的 12 个月已全部通过接续核验。具体生产进度及切换断点已脱敏。四并发配对实验中，标准接口与高吞吐接口返回的 12,504 个波段位置结果一致，总耗时分别为 27.15 秒和 41.96 秒。实际生产提速受网络和每景工作量影响。

当前 config/gee_2019.json 的启用项目使用 standard，其他项目保持禁用。切换前的生产月份和最后提交记录标识已脱敏，之后的请求使用标准接口，跨断点续跑的影像可能同时包含两阶段的结果。产品版本、原生网格、样本提取和导出规则未改。正常恢复仍按下文执行。

控制目录下的 endpoint_20261217_standard 保存两版配置、对应的输入绑定记录、断点和切换前各月导出清单摘要。接口配置的 SHA-256 属于 inputs.sqlite 的 settings.contract。若需回退，应在停写并取得独占锁后核验现行绑定和配置，确认只有启用项目的接口发生变化，再成对恢复配置和 gee_config_sha256，执行 --check。若其余字段已变化，不能用历史记录覆盖新的输入绑定。无需恢复旧的月度账本。

## 中断恢复

断开远程控制连接不需要重启。等待进程未注册为开机任务。服务器重启或进程异常退出后，先检查 release.json 的 enabled、运行进程和最近日志，确认没有正在运行的同年启动器或作业，并且未有意暂停。用原账号在本目录执行以下 PowerShell 命令。第一条只检查环境和接续状态，确认无异常后再执行第二条一次。若已生成结果，入口按月度账本续跑，已完整导出的月份会跳过。

    & 'C:\Users\example\AppData\Local\Python\pythoncore-3.15-64\python.exe' -B -X utf8 -u .\run_2019.py --check
    & 'C:\Users\example\AppData\Local\Python\pythoncore-3.15-64\python.exe' -B -X utf8 -u .\run_2019.py --wait-for-2023

首次准备的验证记录在控制目录的 tests.log、gate_tests.log、catalog_check.json 和 preflight.log。validate_handoff.py 仅做接续条件测试，catalog_check.py 仅做目录核查。已验证 2023 年全年正式导出及后续自动接续。

LP-20261216-2019-HANDOVER
