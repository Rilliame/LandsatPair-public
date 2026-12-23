# Landsat MPC V4 — 影像驱动稀疏提取（候选版）

日期：2026-12-04。正式入口 landsat_mpc_v4_complete.py（5067 行，266874 字节），SHA-256 a71439fb447384d11a2518dc80ecffb3450adfe0fc6ad450f4e43d31854b3ece。build_v4.py 校验固定 V3.2 SHA-256、重新组装及逐模块编译；默认仅校验可复现性，不改写文件。graph_v4.py、extract_v4.py、compat_v4.py、run_v4.py 为可审查源码，test_v4_offline.py 为离线回归。

## 设计约束

不下载整景，不主动重采样。沿用 V3.2 科学参数、原生 3×3、全部波段、QA 与温度、保守 ±10 天候选窗口和稳定 ID。两队列的候选图均完整后才开始全局影像任务。先候选配对，后栅格提取，再可选本地兼容导出；三个阶段独立恢复。

graph.sqlite: batches（原始行定位、观测表、异常表）、scenes（scene_key，产品版本与资产）、pairs（pair_id、record_id、scene_key 和配对关系）、prior_grids / prior_values（历史已发布有效值）。复用已完成 V3.2 调度索引并核对每个源文件覆盖，未继承 V2 的完整旧批次也重新解析候选。历史已发布值保留，历史漏配对必须按 ledger 的 record_id、pair_id、scene_key 恢复，否则拒绝封图。继承时核对原文件 SHA-256、批次校验及已发布网格和 DN 冲突。

sparse/pixels-00.sqlite 至 pixels-ff.sqlite：按 scene_key 前两位分片。scene_results 完成记录；sparse_pixels 主键 scene_key,row,col；native_pixel_id=stable_id("native_pixel_v1",scene_key,row,col)，不依赖实测请求。pair_centers 保留配对中心的行列及 native_pixel_id，九格通过固定相对偏移关联；无需物化重复九格关系。原来的 pair_id、pixel_id、product_pixel_id 不变。波段键存在而值为 null 表示已知掩膜或越界，波段键缺失表示未获得。pending_scenes/pending_blocks 保存已提交的波段检查点；最终整景事务发布稀疏像元与关联并清理临时日志。同一景在正常运行中只调度一次，所需原生像元按各波段 COG 块去重；网络头部请求、错误重试及中断发生在尚未提交的波段内仍可能重复读取。不承诺底层 HTTP 只发生一次。

V3.2 catalog.sqlite / pixels.sqlite 用一致性 SQLite backup 建立独立快照，后者只读复用，不把 V4 新 DN 写回全局旧式缓存。已冻结的历史成果和快照不随 V3.2 后续进度自动更新，因此正式切换应人工安全暂停 V3.2，再创建 V4 正式运行目录。保留本版本自身单写者锁；没有额外跨版本互斥。不得覆盖 V2/V3.2 数据。历史无效/缺失 DN 不作为已读取的证明。

compatible/<queue>/batches/ 保留原四张 Parquet、异常表（如有）、run_manifest.json、band_issues.jsonl；使用旧版计算逻辑及校验。每队列另有 run.json、run_summary.json、provenance/source_mapping.parquet 及哈希清单，逐行映射源文件编号、文件哈希、1 基行号、record_id、批次及运行身份。兼容导出会额外占用磁盘；仅需要规范化像元库时不执行该阶段。原始观测通过 match_request_id 关联；保留 time-recheck 独立子命令。

## 命令示例（仅说明，编写时未执行任何联网匹配）

从 mpc_v4 目录使用现有 Python 环境。先人工完成切换，再启动写入阶段。

- python landsat_mpc_v4_complete.py --stage status （只读）
- python -X faulthandler -X utf8 -u landsat_mpc_v4_complete.py --stage plan --execute
- python -X faulthandler -X utf8 -u landsat_mpc_v4_complete.py --stage extract --execute
- python -X faulthandler -X utf8 -u landsat_mpc_v4_complete.py --stage export --execute （可选兼容导出）
- 独立试跑：python landsat_mpc_v4_complete.py --stage all --execute --pilot-rows-per-queue 128 --data-dir pilot_v4_128 （路径为当前 mpc_v4 下；两队列各自首个源文件前128行，使用独立试验契约，不继承生产批次清单但复用旧缓存。试跑不能冒充生产，也不能转为全量续跑。）

参数：workers=24、cache-mb=2048、handles=128、input-cache-mb=4096、stall-seconds=180、geometry-chunk=4096、max-scene-pairs=500000、max-scene-cells=1000000、min-free-gib=30。均可调；max-plan-batches、max-scenes、max-export-batches 限制本次新增任务数量；正常全量模式必须完成两队列候选图才能提取。V3.2 的 group-batches、transaction-scenes、flush-ms 不再适用，取而代之的是全局单景任务、分片数据库及波段事务。默认参数未经全量性能验证。单景上限触发时显式报错，保留进度；磁盘余量检查不能保证并行写入绝不越过阈值。

## 验证

- V3.2 固定的8个内部模块保持原样；V4 完整包与11个内部模块编译通过；命令行 help/status 正常，未创建正式 data_v4。
- 使用现有本地 STAC 缓存实际解析 128 个请求得到 497 个候选配对。选取真实 Landsat 7 产品 LE07_L2SP_108032_20080411_20200912_02_T2 的两个请求作为跨队列夹具；18 个邻域位置仅存 9 个独立原生像元；108 个波段—像元值全部由历史缓存满足，未读远程栅格。兼容导出与 V3.2 逐字段一致，批次哈希与溯源校验通过，重跑不重复提取或导出。
- 实际历史 V2 首批 2048 条记录：本地目录解析 5885 个候选配对，包含原先漏配的807个 pair_id，scene_key 全部匹配。旧版已发布5078对的19,332个有效独立原生像元值归并通过；候选图样本含2515景，约20.0 MiB（含场景元数据与历史值，不可直接线性外推全量）。这是恢复候选关系，非补取光谱已完成。此测试发生于原始行映射字段增加之前；最终映射由上述独立真实夹具另行验证。
- 注入第二个波段异常后恢复：第一波段的检查点被复用，未重复调用读接口；掩膜空值不丢失；完成后 pending 日志清空。模拟异常并非真实断电或真实网络故障。
- 对真实两队列首个源文件各6条构造小范围试验契约（模拟无候选目录），计划限制1批后继续2批，逐条源行覆盖正确。未联网试跑。

## 尚待验证

全量全局图的时间、磁盘空间和内存开销；跨两个真实队列的规模化共享率；真实 COG 网络读取次数和性能；全部历史异常的候选/波段恢复；自动补取已完成但有缺失的场景并无损回填；长时运行与实际异常退出恢复。稀疏库有缺失波段的场景仍会记录为已处理并保留诊断，不能把完成景数等同于全部波段成功。正式运行前先做独立小规模联网对照，不要直接替换生产。所有本次开发和离线试验未停止、重启或修改 V3.2 生产进程和生产数据。
