# Landsat MPC 目录查询

Python 3.11+。依赖 `numpy`、`pyarrow`、`shapely>=2`、`requests`、`pystac-client`。准备快照和使用在线补查时，主机需能访问 MPC 和 Azure Blob。程序保留 30 GiB 磁盘余量。

```powershell
python -m pip install -r requirements.txt
```

已有 `sample` 目录时，可直接复验随包的 11 个格网月份。

```powershell
python landsat_mpc_catalog.py query --snapshot-dir sample --scopes scopes.example.csv --verified-evidence verified_windows.json --out catalog_demo
```

单独准备四个样本分区，或在明确需要时准备活动快照。使用新快照目录固定新一版清单。已有快照目录可重复执行原命令，继续下载未完成文件。程序核对下载范围、固定对象 ETag、长度及本地 SHA-256。

```powershell
python landsat_mpc_catalog.py prepare --snapshot-dir sample --parts 0 3 17 44
python landsat_mpc_catalog.py prepare --snapshot-dir catalog_snapshot --all
```

## 继承前序目录

从 V4.3.4 兼容目录只读继承已写盘的历史分区。先执行 `inherit`，再用同一个 `--out` 运行 `query`。有多个前序库时可重复传入 `--from-catalog`，先列优先库。

```powershell
python landsat_mpc_catalog.py inherit --from-catalog "D:\example\LandsatPair\LandsatPair\mpc_v434\data_v434\catalog.sqlite" --snapshot-dir catalog_snapshot --out catalog_run
```

继承时检查目录键、压缩包和 STAC Item，原样复制合格记录，包括已查明为空的历史分区。以同一输出目录再次执行继承，只补入尚无完整结果的分区。 `inherit_manifest.json` 记录来源、库标识、继承数量、待查月份和无法导入的条目。旧库没有单个分区的查询时间，已继承历史分区按档案结果复用。 `--refresh` 或 `--cache-hours 0` 可重查。近期分区按在线查询规则处理。前序候选图与像元库继续作为后续匹配阶段的成果。

## 查询

查询自己的实测数据，传入 Parquet 文件或只含实测 Parquet 的目录。多个输入可重复传 `--observations`。CSV 查询用 `--scopes`，列为 `x,y,month`，其中 x 的范围是 0–71，y 的范围是 0–35，月份格式为 YYYY-MM。两种输入同时提供时，程序合并并去重所需格网月份。

```powershell
python landsat_mpc_catalog.py query --snapshot-dir catalog_snapshot --observations D:\research\observations --out catalog_run
```

## 查询与输出

- 实测文件保留字段 `record_id`、`longitude`、`latitude`、`date_label`。可提供带偏移量的 `sample_timestamp_utc`，以及 `date_precision`、`coordinate_crs`、`sample_phase`。默认使用 5° 格网、±10 天采样检索窗口，纯日期沿两侧加 14 小时的不确定性。实测输入异常数写入运行清单。
- 已核实的历史范围可从本地 GeoParquet 恢复 STAC Item。程序按月成批读取目录，先用时间和 bbox 预筛，再做足迹与格网相交。快照末段默认保留 30 天在线查验窗口，可用 `--recent-days` 调整。历史分区缺证据时，先与在线结果比较影像身份、足迹、资产及完整属性。在线与本地有差异时，用完整在线结果。首次查询的新格网可能需要发起 STAC 请求做核对。
- `catalog.sqlite` 的 `tiles(key, items)` 存储压缩 STAC Items，使用既有目录键 `2/landsat-c2-l2/5/{x}/{y}/{YYYY-MM}`。 `tile_status` 记录来源、核查状态、快照对象和内容摘要。资产地址为未签名地址。
- `run_manifest.json` 记录输入及计数、分区与来源统计、STAC 页数和完成状态。成功退出码为 0。在线失败耗尽重试时，本次运行标记 `incomplete` 并退出。用相同参数、同一输出目录续跑时可复用已完成分区。默认缓存复用期限 168 小时，可用 `--cache-hours` 调整。 `--refresh` 忽略结果库中本轮范围内的缓存，按当前快照和证据重新查询。
- `verified_windows.json` 是此前的独立对照证据。只有同一来源分区的 ETag 和 SHA-256、格网键及本地条目数都吻合时，才可直接使用这份证据。新范围按正常在线审计流程核对。

本入口的流程到目录写盘及状态落盘结束。目录条目带足迹、采集时间、场景属性和资产地址，可供后续匹配读取。

## 调度参数

- `--stac-interval 0.25` 将连续在线分区查询之间的等待间隔设为 0.25 秒。在线查询由单一客户端串行执行，沿用 STAC 的重试规则。
- `--local-workers 8` 最多同时预读八个 GeoParquet 月份，按月份顺序核验和提交。已有完整结果的分区直接复用。
- `--commit-batch 32` 由单一 SQLite 写入者在同一事务写入目录条目及其完成状态。满 32 个提交一批，月末、主动中断和已捕获的在线失败会提交此前处理完的尾批。
- 有效足迹继续按原始几何匹配。空、损坏或自相交的足迹仅将其包围范围可能触及的格网标记为 `invalid_footprint`，这些格网使用 STAC 结果。无法可靠定位的异常触发该月待处理格网在线查询。首次处理且缺少可信核验证据的历史格网仍逐个与 STAC 对照。

## 服务器运行准备

服务器的独立目录是 `D:\example\LandsatPair\landsat_catalog_v1_1_20261205`。其中 `catalog_run` 保存继承结果，`snapshot` 保存此前核实的快照分区，`scopes.full.csv` 和 `scopes_plan.json` 来自 V4.3.4 的固定输入清单。首次启动使用 `.\Start-Catalog.ps1`。快照就绪后，使用 `.\Resume-Catalog.ps1` 沿用同一目录库直接续跑。

## 本次验证

在独立测试目录用已有四个快照样本实跑 11 个分区，其中 5 个读取本地目录、6 个调用在线 STAC，598 条目录记录与在线基准逐条一致。再次执行时 11 个分区全部使用缓存，在线请求页数为 0。另以合成实测 Parquet 验证了跨月、日期异常及输入展开，并用模拟失败验证了目录中断续跑和对象范围续传。
