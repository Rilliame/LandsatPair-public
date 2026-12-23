# LandsatPair 5.0
+
+5.0 把目录查询 V1.3、月度匹配、MPC/GEE 像元提取、补取和 Parquet 导出整合到同一入口。现有目录库、原始观测和历史像元库继续从原位置读取。
+
+| 位置 | 用途 |
+| --- | --- |
+| catalog/ | V1.3 目录查询、GeoParquet 快照准备、历史目录继承和对照资料 |
+| extraction/ | 可续用的观测时空索引、月份配对、原生像元读取、重试和导出 |
+| gee/ | 独立的 GEE 子进程、原生块读取和 MPC 对照验证 |
+| legacy/ | 已验证的 V3.2 匹配科学规则、缓存和像元字段实现 |
+| config/ | 默认关闭的 GEE 配置和空审批清单 |
+
+## 通用入口
+
+服务器上使用现有能运行 MPC 的 Python。新环境可安装根目录 requirements.txt。GEE 运行依赖放在单独的 Python 环境中，见 gee/requirements.txt。可通过 GEE 配置的 python 字段选择该环境。
+
+直接使用现有 V1.3 目录。服务器项目下默认能定位 V1.3 目录和 V4.3.4 的输入清单。以下命令每个队列各取 4 条实测记录，最多处理 4 景，适合独立验收。
+
+    python landsatpair.py workflow --output runs/pilot --pilot-rows-per-queue 4 --max-scenes 4 --workers 2 --legacy-cache ../mpc_v434/data_v434/pixels.sqlite
+    python landsatpair.py status --output runs/pilot
+
+实际处理阶段包括 index、scopes、plan、run、retry、export。单独执行时均加同一套输入、目录、输出和缓存参数。可用 --prior-sparse 指向旧的 MPC 稀疏结果目录。workflow 默认导出已完整的月份。未来处理全量时使用新的输出目录并去掉试验行数和景数限制。独立生产输出需预留至少 30 GiB 及事务余量。
+
+若需要用已有 GeoParquet 快照为一份新观测清单制作目录，可显式指定独立目录。移动代码库时，通过 --inputs 指定完整输入清单路径。
+
+    python landsatpair.py workflow --build-catalog --catalog runs/catalog_new --snapshot-dir SNAPSHOT --output runs/new --inputs INPUT_MANIFEST.json
+
+这条路径从同一观测索引生成 scopes.csv，然后运行 V1.3 目录查询、月度配对和提取。若希望明确下载全套 GeoParquet 才加 --prepare-snapshot。可重复传入 --inherit-from 读取旧目录缓存。独立目录阶段也可从入口运行 catalog prepare、catalog inherit、catalog query。
+
+## GEE/MPC 调度
+
+两个后端使用同一份月度候选表。调度器按影像采集时间读取有界候选队列，各池有空闲槽位时立即补位，一景只分配给一个执行者。取得已核验景的 GEE 席位时，已核验的波段优先走该 GEE 项目，其余波段走 MPC。GEE 失败记录到同一账本，MPC 接手该块。若两条路径均失败，原有的等待重试或待核查状态仍然有效。
+
+GEE 每个项目有自己的并发设置。MPC 席位数也限制从 GEE 回退的 MPC 请求。认证、权限或配额问题会暂停对应 GEE 项目的派发。遇到网络故障时，项目先冷却 45 秒，再允许一个任务探测。像元读取成功后恢复派发，重复失败时逐步延长冷却，最长 300 秒。冷却期间由 MPC 继续处理。结果按波段和原生块记录来源。导出含 band_provenance_json 和 gee_sources.json，可追溯到项目、资产版本、证据及核验记录。
+
+## 联网验证与启用
+
+1. 先运行一次 MPC 提取，再用 gee-jobs 从已提交的 MPC 波段值生成验证任务。将一个独立的 GEE 项目写入 config/gee.local.json。配置示例的 projects 数组中每项使用 project_id、workers、endpoint 和 timeout_seconds。此时可继续保持 enabled 为 false。
+2. 共同验证时，显式执行 gee-verify。这一步只读取 GEE 并写独立证据 SQLite。核对原生网格、产品版本、整数 DN 和空值掩膜。样本相同也只形成核验记录，需明确审核后才填入审批清单。
+3. 审批文件 schema 为 1。每条 approvals 记录包含 scene_key、project_id、product_id、system_version、approved、approval_reference 和 bands。每个获准波段包含 evidence_file、evidence_sha256、job_sha256 和 mask_equivalent。相对 evidence_file 从审批文件所在目录解析。验证结果绑定同一场景、项目、产品版本和波段。
+4. 将配置设为 enabled，并在 workflow、run 或 retry 中通过 --gee-config 指定配置。默认 `routing: "approved"` 按审批清单发派。
+
+`routing: "same_product_batch"` 允许 Landsat 5 通过生产时核验加入 GEE 池。同一影像产品、固定资产版本和同原生网格是使用条件。已有缓存优先。第一批未命中缓存的 MPC 像元用于抽查 DN 和有效性掩膜，通过后同一原生窗口合并读取多个波段。测试发现掩膜差异的 `SR_CLOUD_QA` 走 MPC，未通过核验的波段也由 MPC 提取。导出继续记录逐波段来源、输入索引和核验证据。
+
+    python landsatpair.py gee-jobs --output runs/pilot --pilot-rows-per-queue 4 --legacy-cache ../mpc_v434/data_v434/pixels.sqlite --month 1998-02 --item-id LT05_L2SP_195026_19980220_02_T1 --band QA_PIXEL --job-file runs/qa_validation.json
+    python landsatpair.py gee-verify --jobs runs/qa_validation.json --config config/gee.local.json --project PROJECT_ID --output runs/gee_check.sqlite --execute
+
+离线测试命令为 python -m unittest discover -s extraction -v。


## 2023 独立批次生产的 GEE 故障恢复（2026-12-12）

`run_2023.py` 在独立提取模式下以 GEE 4 槽、MPC 4 槽运行。按采集时间分旬派发，完整产品 ID 校验、单景归属和整月导出条件保持不变。

- GEE 批量读取或元数据读取遇到 `worker_error` 时，关闭故障客户端，在原项目重新获取客户端并重试一次。读取像元时使用相同产品、资产版本、原生网格和窗口。日志仅附带可用的异常类型名，不记录远端错误正文。
- 连续两次工作进程异常时，项目转入已有的网络冷却流程，首次 45 秒，后续冷却最长 300 秒。冷却后允许单个探测请求，实际像元读取成功后解除冷却。认证、权限、配额和初始化错误仍暂停项目。
- 持续的工作进程异常按有限重试次数登记。独立生产启动时优先处理当前批次归属 GEE 且已到期的补取任务。重试耗尽后的待复核或不可读记录需要单独检查。已有成功波段和原始尝试历史保留。
