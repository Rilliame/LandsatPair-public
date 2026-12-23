# 微软行星计算机 Landsat 水质匹配试跑

以 Microsoft Planetary Computer 的 `landsat-c2-l2` 为影像来源，检索候选景并读取 Landsat 原生 3×3 或 5×5 像元。输入和四张输出表沿用 Landsat 小样本匹配流程。

## 环境

本轮使用 Python 3.13 和 `requirements.txt` 中的版本。Windows 将虚拟环境放在英文路径下。当前 Rasterio/GDAL 使用的 Schannel 无法从中文路径打开 CA 证书，代码、样本和结果目录可以用中文命名。

在本文件所在目录运行以下 PowerShell 命令。已有虚拟环境时可直接用最后一行指定的解释器。

```powershell
python -m venv ..\landsat-mpc-venv
$mpcPython = '..\landsat-mpc-venv\Scripts\python.exe'
& $mpcPython -m pip install -r requirements.txt
& $mpcPython -m pip check
```

## 公开样本试跑

`public_observations.parquet` 包含太浩湖、陶波湖和太平洋 12 条公开位置测试记录，日期与时刻是试验设定。也可运行 `make_public_samples.py` 重新生成。

```powershell
& $mpcPython match_planetary_computer.py --samples public_observations.parquet --output mpc_3x3 --batch-size 12 --workers 4 --search-days 10 --neighborhood-size 3 --water-rule and --min-mndwi 0
& $mpcPython match_planetary_computer.py --samples public_observations.parquet --output mpc_5x5 --batch-size 12 --workers 4 --search-days 10 --neighborhood-size 5 --water-rule and --min-mndwi 0
```

输入最低需要 `record_id`、`longitude`、`latitude`、`date_label`。可靠时刻写入带时区的 Arrow 时间戳 `sample_timestamp_utc`。只有日期时，输出可能时差区间。STAC 查询使用地理位置和时间范围，Azure 栅格读取使用公开影像资产和临时签名。

同一批内按原始位置与时间联合查景，逐条检查 STAC 场景足迹和时间窗口。像元按产品及原生 COG 图块读入，输出包括无候选记录、逐景原生格、原始 DN 和 QA、MNDWI 及可选筛选结果。默认使用 Tier 1。影像采集时间为 STAC UTC 时刻，产品生成日取自 USGS 产品名，精度为日。

## 输出和核对

每个批目录下有 `observations.parquet`、`candidate_scenes.parquet`、`native_pixels.parquet`、`selection.parquet` 和 `run_manifest.json`。完整批目录支持校验后跳过。改变输入或筛选参数时使用另一输出目录。清单中的图块计数表示本地窗口读取次数，网络传输次数还受 GDAL 缓存和 HTTP 行为影响。

```powershell
& $mpcPython compare_pilot.py gee_baseline/comparison/batch_001 mpc_3x3/comparison/batch_001 --output comparison_gee_mpc.json
& $mpcPython compare_pilot.py mpc_3x3/comparison/batch_001 mpc_5x5/comparison/batch_001 --output comparison_mpc_neighborhoods.json
```

同景同产品通过 USGS 产品 ID 关联，相同邻域格按相对行列关联。对照文件分别记录坐标差异、原生行列差异、整数差异和缺值差异。距离采用球面距离。窗口扩大时，公共九格仍可按相对位置逐格比较。

Rui 提供的 `landsat_match_pipeline.zip` 包含逐年场景索引、经度分片、签名续期以及分簇读取的完整实例。本试跑保留逐格数据和当前时间精度规则，先测单批真实 COG 读取。参考包的年度耗时对应它自己的筛选窗口、聚合口径和运行环境。

## 2026-11-26 实测

12 条公开记录中，两端各 11 条有候选，总共各 30 个观测—影像配对。微软 3×3 输出 270 格，5×5 输出 750 格，公共 270 格完全一致。三批四表均通过回读与哈希校验。

按 USGS 产品 ID 对照，有 28 个共同产品配对，252 格原生位置、光学 DN、QA_RADSAT、MNDWI 和最终选格一致。两端各有两个配对使用同一 Landsat 8 影像的不同生成版本。共同产品中，微软保留 5 个 QA_PIXEL=1 填充值和 26 个 SR_CLOUD_QA=0 原值，GEE 对应字段为空。

单批写表前，微软 3×3 和 5×5 均约 89.4 秒，同组 GEE 同步提取约 5.4 秒。微软每批记录 176 次波段图块读取，逐配对独立读取的参考计数为 330 次。小样本的计时对应当前网络和 4 景并发。
