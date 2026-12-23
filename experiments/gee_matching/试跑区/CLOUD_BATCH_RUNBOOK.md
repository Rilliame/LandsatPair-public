# Landsat 水质匹配云端运行说明

`batch_landsat.py` 在 Earth Engine Batch 提取 Landsat 原生像元。`最终代码match_landsat.py` 继续提供既有同步入口。两条路径共用候选影像规则、场景元数据、原生网格计算、QA 解码和 Parquet 表结构。Python 提交任务后可以退出。重新连接时，另一个进程可用同一个运行目录读取状态并继续。

## 准备环境

在 `LandsatPair experiment/试跑区` 中使用 Python 3.11 或更新版本。下列命令在 PowerShell 和 Cloud Shell 都可运行。安装依赖并使用已有 Earth Engine 用户凭据。项目使用实际 ID `example-gee-project`。若 Cloud Shell 显示新的授权提示，先由账号所有者决定是否授权。

```text
python -m pip install -r ../requirements.txt
python -c "import ee; ee.Initialize(project='example-gee-project'); print(ee.Number(1).getInfo())"
```

输入 Parquet 需要 `record_id`、`longitude`、`latitude`、`date_label`。如果有可信 UTC 时间，提供带时区的 `sample_timestamp_utc`。可用 `sample_phase` 和 `sample_order` 控制阶段和批次。输入路径和代码内容会记录在计划里。将运营环境迁到 Cloud Shell 时，在目标环境准备分区输入后新建计划。续跑同一计划要保留原输入、原代码版本、`run.json`、已准备的 `pairs-*.parquet` 和已生成目录。

## 计划、提交与续跑

以下以一个仅含代表性记录的 `pilot.parquet` 为例，复用第二轮的 ±10 天候选检索窗口。用本人 My Drive 中唯一、私有的文件夹名称，Earth Engine 会在需要时创建该文件夹。省略 `--water-rule` 时只提取数据，`selection.parquet` 保留空表。5×5 是可选实验设置。

```text
python batch_landsat.py --root run_pilot plan --project example-gee-project --samples pilot.parquet --drive-folder Landsat_private_pilot --search-days 10 --batch-size 12 --neighborhood-size 3
python batch_landsat.py --root run_pilot tick --max-active 1 --retries 0
python batch_landsat.py --root run_pilot tick --status-only
python batch_landsat.py --root run_pilot status
```

- `plan` 仅在本地写计划。按样本文件排序分批，`--group-by year` 先按采样日期年份分组，`--missions LT05 LE07` 可运行指定传感器子集。需要分开对照的传感器用独立运行目录。`--include-tier2` 由实验设置决定。
- `tick` 先查询项目可见的活动任务，再提交剩余批次。默认活动上限为 1，控制器只能选 1 或 2。默认允许一次客户端重试，适用于已明确失败的临时错误。超配额、内存和大结果错误留待修改分批，权限或参数错误需先排查。GEE 自身重试与控制器新建任务是两套机制。
- 断线或进程退出后，先用 `tick --status-only` 刷新。提交前保存请求 ID，按已有操作名或确定性的描述恢复，网络回执不明时仅在一小时内重用同一请求 ID。超时仍查不到的任务要先在 Earth Engine Tasks 核对。退出本地进程不取消已受理的服务端任务。
- 每次 `tick` 是一次补充队列和刷新操作。持续投递依赖定期运行 `tick` 的调度环境。Cloud Shell 适合交互提交和查看状态，长期调度另行部署。

## 下载与 Parquet 合并

任务成功后，可用当前已有 Drive OAuth 访问下载 CSV。下载工具核对文件夹和 CSV 的拥有者及共享状态，并核对文件大小和 MD5。也可在自己的 Drive 下载该任务的所有 CSV 分片到 `exports` 目录，再运行后两条命令。

```text
python download_landsat_drive.py --root run_pilot --csv-dir exports
python batch_landsat.py --root run_pilot collect --csv-dir exports
python batch_landsat.py --root run_pilot combine
```

每批生成四张 Parquet 表和 `run_manifest.json`。收集时验证观测—影像配对、原生行列、相对偏移、DN 与 QA 的类型、格位总数、Parquet 回读和哈希。无候选观测保留在 `observations.parquet`，掩膜无值格留在 `native_pixels.parquet`。合并时检查每批哈希、观测覆盖和输出行数，输出到 `combined/`。`status` 读取已记录的任务状态及操作返回的 EECU，整个项目的在线检索和 Batch 用量可在 Cloud Monitoring 查看。

| 文件 | 内容 |
| --- | --- |
| `observations.parquet` | 输入观测字段、检索区间、候选数、空结果状态 |
| `candidate_scenes.parquet` | 传感器、场景与产品、精确时差或区间、网格 CRS 和仿射变换 |
| `native_pixels.parquet` | 每配对 9 或 25 格，含相对行列、坐标、距离、Level-2 整型 DN、SR、原始 QA、标记和 MNDWI |
| `selection.parquet` | 若指定试验规则，记录中心格和邻域最近合格格结果 |

5×5 对照可加 `--neighborhood-size 5 --water-rule and --min-mndwi 0`。若要比较最大可靠距离，加 `--max-distance-m` 并用自己的试验数值。窗口、邻域、MNDWI 阈值和质量条件由实验决定，同一输入可建多个独立计划。按轴比较时，使用每景的 CRS 和仿射变换解释投影坐标。

[Earth Engine Batch 处理](https://developers.google.com/earth-engine/guides/processing_environments) · [认证](https://developers.google.com/earth-engine/guides/auth) · [用量监控](https://developers.google.com/earth-engine/guides/monitoring_usage) · [导出表格](https://developers.google.com/earth-engine/guides/exporting_tables)
