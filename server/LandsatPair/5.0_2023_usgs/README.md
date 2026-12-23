# LandsatPair 5.0_2023_usgs

## 2023 年生产入口

2026-12-12 起，使用本目录的 `run_2023.py`。在本目录运行 `python -B -X utf8 run_2023.py --check` 核对环境、1998 年交接、固定清单和 4+4 配置。预检通过且没有在运行的生产实例时，运行 `python -B -X utf8 -u run_2023.py` 从现有新版账本续跑。生产日志在 `runs/production_2023_control/run.log`，状态在同目录 `progress.json`。监测程序只在 `release.json` 中 `enabled` 为 true 且确认意外退出时才可自动重启。人工暂停前先关闭该标志。该标志只控制监测程序。

新目录只复用 V1.3 本地目录和核验过的原始观测索引。2023 年配对、像元、重试和导出全部重新生成。入口不带历史像元缓存参数。一次只运行一个年份实例，不与旧版或隔离验证库混用。

## 2026-12-15 跨旬连续派发与网络故障补取

2023 年生产仍使用 `run_2023.py`，GEE 与 MPC 各 4 槽。每个月按 UTC 上旬、中旬、下旬依次核实产品。每个通道优先处理最早可领的影像。某一端没有可领任务并出现空槽时，调度器可提前开放同月下一旬，无需等另一端完成此前的所有影像。产品预检只在有空余 GEE 槽位时执行。预检失败继续退避，不能据此把任务全划给 MPC。月内各旬完成一轮派发后再统一检查到期的重试。整月全部完成才正式导出。

MPC 因网络连接、超时或栅格读取等可重试错误而未完成的影像，在该景工作线程退出后检查是否可交给 GEE。重启时也先检查账本中的失败任务。只有允许两端提取、GEE 产品号与已选的 MPC 完整产品号一致且未固定其他 GEE 资产的影像才允许转交。已完成的景原样保留。MPC 专属、版本不符、鉴权错误或混有非网络错误的任务不走这条网络移交路径。原有缺失资产的 HTTP 404 处理继续生效。

转交沿用 `mpc_failover` 和 `mpc_failover_work` 保存原先的景信息、网格和工作记录，保留 `attempt` 历史。GEE 独立重提该景所需像元，避免混合不同来源。按 `scene_dispatch.reason=mpc_network_same_product` 追踪，转交本身不计完成。正式导出的 `dispatch_reason`、`extraction_backend` 记录原因与来源。

监测时区分 `progress.json` 的阶段时间和账本实际写入时间。按月度 `scene`、`scene_dispatch`、`attempt` 统计完成量和近期活动。多旬可以同时有在途任务，单看最后一景的采集日无法判断进度。`run.log` 启动标志为 `cross_window=on mpc_failover=on`。本次测试、切换前快照和代码校验记录保存在 `runs/production_2023_control/switch_20261215_net`。

## ???????????2026-12-14?

??????????????????? `run_2023.py --check` ????????????????????????????

- ? `extraction/outage_guard.py` ???? MPC ? GEE ??????????????????????????????????????????????????????????????? 45 ?????????????? 300 ????? MPC ???????????GEE ???????????????MPC ??? 404 ????????????????????????????
- GEE ?????????????????????????? `dispatch_probe`?????????????????????? MPC??????????????????????? `network pause`?`waiting_for_network` ? `network read probe succeeded`????????????????????????????????
- ??? Landsat 7 L2SP ????? GEE ???? MPC ?????? 404?????? GEE ??????????????? GEE????? `attempt` ? `mpc_failover`?`mpc_failover_work`???????????????????????? GEE ???????????? `mpc_404_same_product`????? GEE ???????????????????????
- ??????????????????????????????????????????????????????????????? `attempt`?????? `work` ? `scene` ??????????????????????????????? `runs/production_2023_control/recovery_20261214_1119`?????????????????? `stage_outage_20261214.py` ??????????????????????

## 产品选择与配对

1. `fetch_usgs.py` 和 `build_snapshot.py` 用于新建快照。已固定的两份 USGS Collection 2 Level-2 清单、下载日期、校验值和 599,543 景索引在 `runs/usgs_snapshot`。生产期间不得替换。清单用于核验已有目录中的采集事件，搜索范围沿用本地 V1.3 目录。
2. `extraction/version_probes.py` 按卫星、WRS Path/Row、采集日期关联，区分同日不同卫星或不同轨道。原目录已有目标版本时沿用已核验的 MPC 资产，分旬检查 GEE 的完整产品号。对换版候选，按需批量核对 MPC 与 GEE 元数据并缓存于 `runs/production_2023/version_checks`。遇到多个原始产品时保留列表、核对采集时刻，每次采集只取一份。
3. `extraction/version_plan.py` 优先选与清单完整 ID 一致的产品。两端都提供该版本时共享，只有一端符合时由该端负责。两端都不符合时优先 GEE，MPC 明确更新时选 MPC。若仅一端可用，保留实际版本和原因。两端皆缺则标记目录问题，年度首遍后再补查，缺项未解决时不发布完整月。替换产品时使用所选产品的时刻、覆盖范围和元数据，按实际原生网格定位。更换 Tier 或处理级别也保留两侧完整 ID。
4. 每月按 UTC 1–10 日、11–20 日、21 日至月末分批。GEE 4 槽、MPC 4 槽独立提取，优先各自专属，空槽可领共享任务。每景只能归属一个后端。GEE 对实际产品 ID 和资产版本做校验。采样沿用 3×3 邻域、原始 DN、QA、温度及 MNDWI 规则。不可读和缺失状态留痕。
5. 生产库位于 `runs/production_2023/months`。使用 `scene`、`version_info`、`scene_dispatch`、`scene_asset_version` 追踪选择及实际来源。已领取且 `pending` 的景与尚未派发的景须分开计数。仅在月度全部完成后自动发布 `exports` 下的正式目录，认定以 `manifest.json` 的 `complete=true` 为准。

## 导出字段

| 字段 | 含义 |
| --- | --- |
| original_product_id、original_product_ids、original_tier | 目录主产品、所有原始候选编号、主产品 Tier |
| latest_product_id、catalog_snapshot_date | 本次 USGS 快照目标和日期 |
| actual_product_id、actual_tier、processing_version | 实际产品、Tier、可核实的处理软件版本。原有 product_id 和 tier 也指向实际产品 |
| is_latest、version_fallback_reason | 完整 ID 是否与快照一致及未采用目标版本的原因。清单无记录时布尔字段留空。日期更晚也须核对完整 ID |
| extraction_backend、dispatch_reason | 实际执行后端与分配原因 |
| gee_asset_id、gee_system_version | GEE 资产和固定版本。MPC 记录留空 |

字段保存在 `candidate_scenes.parquet`，按 `pair_id` 关联 `pixels.parquet`。随月导出 `usgs_snapshot.json`、`gee_sources.json` 和失败及待补取记录。切换验收样本保存在控制目录 `verify_200203`，不计入生产。

## 旧版通用功能参考

以下内容保留通用工具的使用说明。2023 年生产只采用上面的专用入口与配置。


5.0 把目录查询 V1.3、月度匹配、MPC/GEE 像元提取、补取和 Parquet 导出整合到同一入口。现有目录库、原始观测和历史像元库继续从原位置读取。

| 位置 | 用途 |
| --- | --- |
| catalog/ | V1.3 目录查询、GeoParquet 快照准备、历史目录继承和对照资料 |
| extraction/ | 可续用的观测时空索引、月份配对、原生像元读取、重试和导出 |
| gee/ | 独立的 GEE 子进程、原生块读取和 MPC 对照验证 |
| legacy/ | 已验证的 V3.2 匹配科学规则、缓存和像元字段实现 |
| config/ | 默认关闭的 GEE 配置和空审批清单 |

## 通用入口

服务器上使用现有能运行 MPC 的 Python。新环境可安装根目录 requirements.txt。GEE 运行依赖放在单独的 Python 环境中，见 gee/requirements.txt。可通过 GEE 配置的 python 字段选择该环境。

直接使用现有 V1.3 目录。服务器项目下默认能定位 V1.3 目录和 V4.3.4 的输入清单。以下命令每个队列各取 4 条实测记录，最多处理 4 景，适合独立验收。

    python landsatpair.py workflow --output runs/pilot --pilot-rows-per-queue 4 --max-scenes 4 --workers 2 --legacy-cache ../mpc_v434/data_v434/pixels.sqlite
    python landsatpair.py status --output runs/pilot

实际处理阶段包括 index、scopes、plan、run、retry、export。单独执行时均加同一套输入、目录、输出和缓存参数。可用 --prior-sparse 指向旧的 MPC 稀疏结果目录。workflow 默认导出已完整的月份。未来处理全量时使用新的输出目录并去掉试验行数和景数限制。独立生产输出需预留至少 30 GiB 及事务余量。

若需要用已有 GeoParquet 快照为一份新观测清单制作目录，可显式指定独立目录。移动代码库时，通过 --inputs 指定完整输入清单路径。

    python landsatpair.py workflow --build-catalog --catalog runs/catalog_new --snapshot-dir SNAPSHOT --output runs/new --inputs INPUT_MANIFEST.json

这条路径从同一观测索引生成 scopes.csv，然后运行 V1.3 目录查询、月度配对和提取。若希望明确下载全套 GeoParquet 才加 --prepare-snapshot。可重复传入 --inherit-from 读取旧目录缓存。独立目录阶段也可从入口运行 catalog prepare、catalog inherit、catalog query。

## GEE/MPC 调度

两个后端使用同一份月度候选表。调度器按影像采集时间读取有界候选队列，各池有空闲槽位时立即补位，一景只分配给一个执行者。取得已核验景的 GEE 席位时，已核验的波段优先走该 GEE 项目，其余波段走 MPC。GEE 失败记录到同一账本，MPC 接手该块。若两条路径均失败，原有的等待重试或待核查状态仍然有效。

GEE 每个项目有自己的并发设置。MPC 席位数也限制从 GEE 回退的 MPC 请求。认证、权限或配额问题会暂停对应 GEE 项目的派发。遇到网络故障时，项目先冷却 45 秒，再允许一个任务探测。像元读取成功后恢复派发，重复失败时逐步延长冷却，最长 300 秒。冷却期间由 MPC 继续处理。结果按波段和原生块记录来源。导出含 band_provenance_json 和 gee_sources.json，可追溯到项目、资产版本、证据及核验记录。

## 联网验证与启用

1. 先运行一次 MPC 提取，再用 gee-jobs 从已提交的 MPC 波段值生成验证任务。将一个独立的 GEE 项目写入 config/gee.local.json。配置示例的 projects 数组中每项使用 project_id、workers、endpoint 和 timeout_seconds。此时可继续保持 enabled 为 false。
2. 共同验证时，显式执行 gee-verify。这一步只读取 GEE 并写独立证据 SQLite。核对原生网格、产品版本、整数 DN 和空值掩膜。样本相同也只形成核验记录，需明确审核后才填入审批清单。
3. 审批文件 schema 为 1。每条 approvals 记录包含 scene_key、project_id、product_id、system_version、approved、approval_reference 和 bands。每个获准波段包含 evidence_file、evidence_sha256、job_sha256 和 mask_equivalent。相对 evidence_file 从审批文件所在目录解析。验证结果绑定同一场景、项目、产品版本和波段。
4. 将配置设为 enabled，并在 workflow、run 或 retry 中通过 --gee-config 指定配置。默认 `routing: "approved"` 按审批清单发派。

`routing: "same_product_batch"` 允许 Landsat 5 通过生产时核验加入 GEE 池。同一影像产品、固定资产版本和同原生网格是使用条件。已有缓存优先。第一批未命中缓存的 MPC 像元用于抽查 DN 和有效性掩膜，通过后同一原生窗口合并读取多个波段。测试发现掩膜差异的 `SR_CLOUD_QA` 走 MPC，未通过核验的波段也由 MPC 提取。导出继续记录逐波段来源、输入索引和核验证据。

    python landsatpair.py gee-jobs --output runs/pilot --pilot-rows-per-queue 4 --legacy-cache ../mpc_v434/data_v434/pixels.sqlite --month 1998-02 --item-id LT05_L2SP_195026_19980220_02_T1 --band QA_PIXEL --job-file runs/qa_validation.json
    python landsatpair.py gee-verify --jobs runs/qa_validation.json --config config/gee.local.json --project PROJECT_ID --output runs/gee_check.sqlite --execute

离线测试命令为 python -m unittest discover -s extraction -v。


## 2023 独立批次生产的 GEE 故障恢复（2026-12-12）

`run_2023.py` 在独立提取模式下以 GEE 4 槽、MPC 4 槽运行。按采集时间分旬派发，完整产品 ID 校验、单景归属和整月导出条件保持不变。

- GEE 批量读取或元数据读取遇到 `worker_error` 时，关闭故障客户端，在原项目重新获取客户端并重试一次。读取像元时使用相同产品、资产版本、原生网格和窗口。日志仅附带可用的异常类型名，不记录远端错误正文。
- 连续两次工作进程异常时，项目转入已有的网络冷却流程，首次 45 秒，后续冷却最长 300 秒。冷却后允许单个探测请求，实际像元读取成功后解除冷却。认证、权限、配额和初始化错误仍暂停项目。
- 持续的工作进程异常按有限重试次数登记。独立生产启动时优先处理当前批次归属 GEE 且已到期的补取任务。重试耗尽后的待复核或不可读记录需要单独检查。已有成功波段和原始尝试历史保留。


### SQLite single-writer (2026-12-15)

A single month writer batches up to 32 operations or 200 ms in a bounded 256-entry queue. GEE/MPC extraction remains 4+4. Only acknowledged commits count toward completion. See the single-writer cutover and verification in agentworklog.md.
