# Landsat MPC V4.2 — 存储架构优化
日期：2026-12-04。服务器目录 D:\example\LandsatPair\LandsatPair\mpc_v42。
独立入口 landsat_mpc_v42_complete.py：5980 行、324850 bytes、SHA-256 a540d5e0771ce7bbb9b4f76a7072ce023ddae2c44142eff98b55f8067026100b。build_v4.py 固定 V4.1.1 源文件哈希 6ac4a68abd7900ae5b59612416cd52c8696ecf98a71045abcc86c57c3cc29b33；保留八个基础模块，嵌入 storage_v42.py 和修订后的图、提取、审计、兼容模块，共13个内嵌模块。默认构建命令仅校验现有单文件。旧版不修改。本版未启动生产匹配。

## 结论与文件索引

选用紧凑的纯 SQLite，保留 V4.1.1 的全局候选图与单景稀疏提取分离、两个队列归并、原生3×3、全候选、DN/QA/ST、时间匹配、原始ID及溯源、手动交接、历史缓存和有效值继承、块级恢复、状态机、差量补取、内容和空间审计、可选兼容导出。不下载整景、不主动重采样。GEE 未实现。存储目标在两个样本达到，但全量容量与真实联网吞吐仍未经验证。

- STORAGE_REPORT.md：数据页瓶颈、三种存储原型的实测、选型、风险及限制。
- benchmarks/storage_benchmark.json：最终实际结果、每表和索引物理页与溢出页、事务文件采样峰值、CPU及RSS、查询计划、逻辑一致性。
- benchmarks/storage_benchmark_pre_dictionary.json：字典压缩前的早期对照证据（所有测量完成，首次临时目录清理因 Windows 文件连接未关闭报错；后续修复并完整重跑）。
- capacity_model.py、benchmarks/capacity_scenarios.json：可复用多变量容量模型和四个显式假设情景。
- benchmark_storage.py、sqlite_pages.py：可重复离线测量与SQLite页面归属核算。
- test_v4_offline.py、test_v41_reliability.py、test_v42_storage.py：继承的离线回归及新增编码、真实历史继承、进程级事务恢复测试。
- graph_v4.py、extract_v4.py、compat_v4.py、reliability_v41.py、run_v4.py、storage_v42.py：可审查源码。

## 新数据结构

data_v42/graph.sqlite（PRAGMA user_version=42），meta.storage_codec 保存字典本体的压缩Base85、SHA-256、字段顺序和格式契约。字典亦嵌入单文件，不依赖旧版目录。batches 保存原始行定位、观测/异常Arrow IPC/ZSTD表；scenes 普通行号表（scene_id INTEGER PRIMARY KEY，scene_key 文本唯一，descriptor BLOB）；requests 保存有候选的请求整数代理键 request_id、原始记录ID和原始经纬度；pair_data 以二进制 pair_key 为主键，关联 batch_id、scene_id、request_id 和紧凑 relation。pairs 是旧逻辑列形状视图。pairs_scene(scene_id,pair_key) 和 pairs_batch(batch_id,scene_id,pair_key) 保留按景、按批的索引查询。prior_pixel_data 以整数 scene_id,row,col 为主键保存确认的历史DN，prior_values 为逻辑视图，prior_grids 保存历史网格。无候选和异常输入仍在原批次观测/异常及原始行映射中，不因 requests 表仅存有候选请求而丢失。

外部原始ID不改变；可逆编码仅针对规范小写十六进制ID，其他文本保持原值。scene_key 仍在景字典及唯一索引保存原字符串，未在每配对和每像元重复保存。配对二进制关系 R2 保存产品配对ID、时间规则、4个可空 IEEE754 double、其他版本列表；异常类型无损回退到旧JSON/zlib。景描述 D2 使用固定训练字典（源自首批64个随机排序的公开STAC描述，32KiB，无用户观测值/坐标字段），仅当压缩结果更小时使用，否则沿用旧zlib。全量跨传感器压缩率尚未验证。每次打开图校验codec契约。

sparse/pixels-00.sqlite 至 pixels-ff.sqlite：scene_results 为普通行号表，保存景状态、校验哈希、网格、缺失及统计；pixel_data(scene_id,row,col,raw) 保留精确唯一物理像元；center_data(pair_key,scene_id,row,col) 保存配对中心；sparse_pixels、pair_centers 逻辑视图按需计算 native_pixel_id，继续使用原 stable_id 算法。省略冗余 native_pixel_id 实体字段及唯一索引；物理主键精确区分不同坐标，原版跨景哈希碰撞索引检查不再持久执行（极小概率的截断哈希碰撞并非物理键碰撞）；原配对ID唯一性和空间复核仍保留。通用SQLite客户端可查物理表，逻辑视图及二进制解码应使用新版 open_graph/open_shard 和 decode（注册 id_text/native_id）。不把二进制内部表直接当旧版输出。原生像元 P2 编码使用15个固定波段的存在/非空双位图及 uint16；存在而空表示已知掩膜或越界，缺少键表示未获取；0为有效值，未知波段或超uint16范围无损回退，不截断。历史旧输出null仍不视为已知掩膜，继承只采用有证据的非空DN及缓存已知值。pending_scenes/pending_blocks 保留原已授权块级恢复记录及事务；后者为临时压缩JSON。每景最终提交原子替换规范化值与状态并清理检查点。V4.1.1独立看门狗及重试授权恢复仍保留，尚无单景子进程隔离。

## 运行流程和容量控制

plan：先手工冻结源版成果，建立目录/像元快照、跨队列二进制ID预检、全局候选图。extract：仅在两队列封图后按景统一读取缺失目标像元；repair：差量补取或恢复已开始的检查点；audit：图、分片、原始坐标/网格、覆盖、状态与哈希；export：需要时本地重建原Parquet字段、ID、溯源及版本化结果；all 仅执行plan+extract，不自动export。手动切换契约与 V4.1.1 相同，不新增跨版本互斥。旧版已完成结果通过原有历史清单和快照继承；V4.2 内部数据格式与旧版SQLite不直接互换，不应将旧SQLite改名后当作V4.2输出，也不提供未验证的V4.1.1生产图就地转换。

SQLite WAL、synchronous=FULL、wal_autocheckpoint=1024（4KiB页约4MiB触发阈值）、journal_size_limit=16MiB；后者不是硬性WAL上限。新图/分片schema和版本号在单事务初始化。阶段正常完成/受控限制退出时尝试TRUNCATE checkpoint，记录结果，不强制VACUUM、不清理旧版成果。默认 --min-free-gib 30（CLI写入阶段不可低于30），--disk-guard-gib 2 额外保护余量，实际阈值32GiB；规划批提交、跨队列扫描、景准入、块事务、整景提交检查额外估算空间。不是文件系统硬配额，外部进程、目录增长及阻塞WAL仍可能越过阈值。plan_live.json、extract_live.json、阶段清单及status附 graph/catalog/frozen_pixels/sparse/writer SQLite主文件/事务文件及磁盘余量；不含所有非SQLite日志、临时输入预检和兼容Parquet，综合峰值需另行监测。

示例（未执行）：
python landsat_mpc_v42_complete.py --stage status
python -X faulthandler -X utf8 -u landsat_mpc_v42_complete.py --stage all --execute --pilot-rows-per-queue 128 --data-dir pilot_v42_128
python landsat_mpc_v42_complete.py --stage plan --execute
python landsat_mpc_v42_complete.py --stage extract --execute
python landsat_mpc_v42_complete.py --stage repair --execute
python landsat_mpc_v42_complete.py --stage audit --execute
python landsat_mpc_v42_complete.py --stage export --execute

上述全量写入命令需用户另行批准及手动交接。其他科学、任务上限、超时、并发、内存和恢复参数沿用V4.1.1，--help 可查。运行容量模型：python capacity_model.py；传入 JSON 参数：python capacity_model.py --parameters assumptions.json。建议正式切换前先做跨地区、时期、传感器的分层万条、十万条及百万条联网/离线试验，重新估计场景共享、目录增长和像元去重比；本次最大真实请求样本8192，非全量验证。
