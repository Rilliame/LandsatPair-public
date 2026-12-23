# Landsat MPC V4.1 — 可靠性修订版

日期：2026-12-04。独立入口 landsat_mpc_v41_complete.py，5662 行、302723 字节，SHA-256 6d98e36e9ba298c251d0b05d4cccd59a34115df1b9e7ac2fa6f1e847c949b954。build_v4.py 固定 V4 SHA-256，保留八个 V3.2 基础模块，嵌入更新后的图、提取、兼容导出及可靠性模块，共12个内部模块。默认仅校验构建结果。旧版目录不修改。正式数据目录 data_v41，未创建。

## 保留的设计

两队列完整候选图封存后按景统一读取稀疏原生像元，不下载整景，不主动重采样；保留 V3.2 的 ±10 天保守候选检索、原生3×3、DN、QA、SR、ST、MNDWI、原有ID、时间复核与历史成果迁移。原始行映射和旧版 Parquet 本地兼容输出保留。兼容导出是可选阶段，不随 --stage all 自动执行。GEE 暂未实现；--backend mpc 为唯一可选值，保留经验证网格、显式空值和 block callback 的提取接口。

## 修订项

1. 场景状态 complete、partial、retryable_failed、permanent_failed；complete 表示所有该产品已有资产的目标波段—像元键均已获得，含真实掩膜 null 或越界 null，并非所有像元都适用水质反演。产品未提供的资产不计入失败。partial/failed 不冒充完成；再次 extract 时每景最多尝试一次可重试缺失，repair 只处理已发布但可重试的景；extract 同时恢复尚未发布的检查点。默认最多3次已发布尝试（异常退出未发布不计），可调上限；永久失败只有明确 --retry-permanent 时才重试。已有有效值及已知 null 与缓存/旧结果/日志交叉核验，冲突报错；差量补取后原子替换该景数据及状态，避免覆盖有效值。
2. 实际 COG 原生块读取后触发检查点，默认16块或1秒（在下一次成功块回调时检查间隔）批量事务提交；波段结束补交余量。只持久化目标像元，不保存完整块/整景。崩溃前未提交的块仍可能重读；不保证 HTTP 请求绝对一次。
3. --stage audit 独立检查图和分片 SQLite、景数、配对数、像元数、原生九格覆盖、状态与缺失波段数量，以及确定性内容哈希。已处理景的分片修订摘要输出，--execute 可额外写 audit_manifest.json。恢复时核对实际行数；修复旧景前核验旧数据内容哈希。audit 不联网，须无本版本写入者；不额外检查跨版本互斥。兼容导出前完整审计，默认要求所有景完整成功、无未提交景；--allow-incomplete-export 允许全部景已处理但有缺失的明确版本。输出到 compatible/<内容修订哈希>，补取后导出到新的修订目录，旧输出保留。
4. 跨队列 ID 预检用临时磁盘 SQLite 精确检查相同 record_id，冲突拒绝并要求上游明确处理；不擅自合并或丢弃。保存输入契约签名及行数以复用结果。单队列原有重复检查保留。
5. 手动交接：冻结 V2/V3.2 已发布历史与两库来源大小/mtime（含 WAL/journal），分别一致性备份，验证初始哈希、源状态与历史清单未改变后原子发布 handoff.json。源变动拒绝，不自动停止任何进程。两库并非数据库级跨库原子快照，必须人工暂停 V3.2 并保持源静止。正式运行途中快照来源不再跟随旧版，像元快照只读，每次阶段切换验哈希；目录快照会增量增长。隔离 pilot 使用独立在线一致性快照，不代表正式交接。
6. 计划进度 plan_live.json：当前队列及全局记录数、实际速率、条件 ETA、逻辑/物理（含 WAL）图大小、每条记录增量及条件最终图估算；extract_live.json：状态数、吞吐、未处理景 ETA、稀疏分片大小及条件估算、在途估计内存、磁盘余量。磁盘下限在扫描、计划、单景开始前及导出阶段检查；并非严格磁盘配额。估算不含所有后续阶段，不能证明全量可容纳。
7. 按单景候选数量、波段数、九格规模估算 Python 内存，动态控制同时准入任务；默认场景任务预算8 GiB，另有 raster cache、输入缓存和 SQLite 开销，不是进程 RSS 硬限额。超出单景预算拒绝，须确认 RAM 后提高。删除配对属性 blob 中重复存储的 pair_id/record_id，其他大规模内部整数化及索引重构、目录并行暂留 V4.2。
8. 网络连接/HTTP 超时默认15/45秒，沿用 V3.2 有限波段请求重试；stall-seconds=180 打印待处理景诊断；独立 watchdog 默认1800秒无几何进展、波段检查点或景完成时仅退出本 V4.1 进程（退出码75），包括线程池因其他异常等待阻塞线程时；重启后读取已提交数据。0禁用看门狗。不是安全取消单个 Python 线程，也不是自动重启或隔离单景子进程；仍需真实网络验证。

## 命令示例（仅说明，本次未执行联网匹配）

在 mpc_v41 目录使用现有 Python：

- python landsat_mpc_v41_complete.py --stage status
- python landsat_mpc_v41_complete.py --stage plan --execute
- python landsat_mpc_v41_complete.py --stage extract --execute
- python landsat_mpc_v41_complete.py --stage repair --execute
- python landsat_mpc_v41_complete.py --stage audit --execute
- python landsat_mpc_v41_complete.py --stage export --execute
- 小规模独立试跑：python -X faulthandler -X utf8 -u landsat_mpc_v41_complete.py --stage all --execute --pilot-rows-per-queue 128 --data-dir pilot_v41_128
- --stage all 只做计划与提取，完成后另行审计及可选导出；每次恢复都保持同一数据目录。全量首次运行应人工冻结旧版后再创建新目录。试跑范围每队列首个源文件前N条，不可直接转全量续跑。
- 默认 workers=24、scene-memory-gib=8、cache-mb=2048、handles=128、input-cache-mb=4096、geometry-chunk=4096、max-scene-pairs=500000、max-scene-cells=1000000、min-free-gib=30、checkpoint-blocks=16、checkpoint-seconds=1、max-scene-attempts=3、http-timeout=45、connect-timeout=15、stall-seconds=180、abort-stall-seconds=1800、progress-batches=25。max-plan-batches/max-scenes/max-export-batches 控制本次新增工作；场景上限包括本次补取的景。

## 验证（最终单文件）

- test_v4_offline.py：真实本地 STAC 128条请求/497配对；同景两对18个位置仅9个独立像元，108个波段值复用旧缓存、零远程读取；兼容旧版逐字段对照、原始行溯源及续传通过。
- 模拟部分景含可重试与不可重试波段；普通补取仅取可重试波段，显式允许后仅取永久失败波段，已知 null 与有效 DN 保持；状态及重试上限正确，未解析参考网格可重新恢复。修改一个 DN 但不改行数时深度审计拒绝。模拟中途块读取异常，恢复跳过已提交的3个值。超小内存预算拒绝任务准入。
- test_v41_reliability.py：真实两队列各6条 ID 预检，构造跨队列冲突拒绝；模拟无候选目录的计划上限、续传和进度统计；本地32×32分块GeoTIFF实际读取4块、5个像元，QA=0正确保留；独立临时数据库交接后源变化不影响冻结副本，变化中拒绝新交接，快照篡改拒绝；隔离子进程看门狗退出码75；永久失败分类及内存估算测试通过。测试中未请求远程栅格、未启动正式匹配。
- 编译、可复现构建、help/status通过。仍需真实双队列联网试跑、万条级/十万条级容量与速度对照、全量跨队列ID扫描与历史交接验证、真实断电/网络停滞及高密度景RSS测量。未验证全量空间能否容纳，未实现任务级子进程隔离/自动重启，不承诺只读一次所有HTTP请求。不增加跨版本互斥，不更改旧版生产进程。
