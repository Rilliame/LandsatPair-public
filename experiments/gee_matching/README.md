# Landsat 小样本匹配实验

首轮从 `20261112_external_v11_increment_v5` 只读抽取 1,200 条实测来源记录。诊断集有 200 条（160 条 pH、40 条总碱度），对照集有 1,000 条（800 条 pH、200 条总碱度）。样本覆盖河流、湖泊、水库和渠道，共 10 个来源。抽样单位是来源记录。同源重录或同次采样的独立性需要另行核查。

`samples/observations.parquet` 保存总库 54 字段、抽样用途、源版本及可核实的时间偏移。固定种子 `20261116`，分别在三段库表的主键范围取候选，再按来源、水体、年代和时间字段分层。每个来源站点最多 4 条，每个五位小数位置最多 3 条。诊断集增抽 33 条 Landsat 7 SLC-off 时期的观测和 33 条仅有采样日期的观测。前者仍须通过影像核实实际的 L7 覆盖和缺失格。岸线、窄河和实际混合像元也留到影像核验。来源计数、样本口径和文件哈希见 `samples/sample_manifest.json`。

## 准备运行

在本目录打开 PowerShell。Python 需要同一环境里的 `earthengine-api` 和 `pyarrow`。

```powershell
python -m pip install -r requirements.txt
```

## Earth Engine Batch 云端运行

`试跑区/batch_landsat.py` 复用现有匹配核心，提交原生像元提取和 CSV 导出后可退出。使用同一运行目录继续查状态、下载并合并 Parquet。3×3 和 5×5 的实测分别归档在 `试跑区/cloud_pilot_20261126/grid3` 与 `grid5`。运行命令见 [云端运行说明](试跑区/CLOUD_BATCH_RUNBOOK.md)。

## 服务器匹配与第二轮复现

`match_landsat.py` 可以单文件部署。Python 环境安装 `requirements.txt` 中的两个依赖，并配置可访问项目的 Earth Engine 凭据。无人值守运行可使用服务器的应用默认凭据（ADC）。`--project` 指定 Cloud 项目，也可设置环境变量 `GEE_PROJECT`。输入 Parquet 至少包含唯一字符串 `record_id`、数值 `longitude` 和 `latitude`，以及 `YYYY-MM-DD` 格式的字符串 `date_label`。有可核实采样时刻时可传入带时区的 `sample_timestamp_utc`。省略 `sample_phase` 时全归入对照集，省略 `sample_order` 时按文件顺序分批。较大的数据可按数据分区分别运行，各分区使用独立输出目录。

运行命令中的可调参数如下。常用默认值也集中在 `match_landsat.py` 顶部的 `DEFAULT_*` 常量处，其余开关集中在文件末尾。

| 参数 | 作用 |
| --- | --- |
| `--project`、`--samples`、`--output` | Cloud 项目、实测输入和输出目录 |
| `--search-days` | 两侧各检索多少天。第二轮设为 `10`，首轮复现传 `7` |
| `--phase`、`--batch`、`--all-batches` | 选诊断或对照阶段、起始批次，以及是否续跑剩余批次。`--phase all` 依次运行文件中存在的阶段 |
| `--batch-size`、`--workers`、`--parallel-batches` | 每批记录量、全进程的 GEE 请求并发上限、同时处理的批次数 |
| `--include-tier2` | T1 之外也检索 T2 产品。第二轮使用 T1 |
| `--water-rule`、`--min-mndwi` | 可选批次筛选，支持 `qa_water`、`mndwi`、`and`、`or`。省略时保留候选场景和九格结果供离线重筛 |

下面是第二轮的运行参数。抽样使用种子 `20261118`，保留 2,000 条诊断及 10,000 条对照，排除首轮记录 ID。各阶段仍按 pH 与总碱度 4∶1 分配。

```powershell
python -B -X utf8 extract_samples.py --output round_12000/samples --seed 20261118 --scale 10 --probe-multiplier 12 --exclude-samples samples/observations.parquet
python -B -X utf8 match_landsat.py --samples round_12000/samples/observations.parquet --output round_12000/results --phase all --all-batches --search-days 10 --batch-size 50 --workers 20 --parallel-batches 5
python -B -X utf8 finalize_phase.py diagnostic --samples round_12000/samples/observations.parquet --results round_12000/results
python -B -X utf8 finalize_phase.py comparison --samples round_12000/samples/observations.parquet --results round_12000/results
python -B -X utf8 export_results_csv.py --results round_12000/results --output round_12000/results/匹配结果_12000.csv
python -B -X utf8 build_rule_explorer.py --results round_12000/results --output round_12000/results/匹配规则交互分析_12000.html
python -B -X utf8 export_review_kml.py --results round_12000/results --output round_12000/results/Google_Earth_随机100个影像配对_12000.kml
```

中断后用相同样本、候选检索参数和批大小重新运行匹配命令。`--all-batches` 校验完成清单和文件哈希后跳过对应批次。第二轮续跑使用 `--workers 24 --parallel-batches 6`。调整检索天数、批大小或产品集合时指定新输出目录。离线合并固定复算 QA Water 以及 QA Water 且 MNDWI ≥ 0 两种基准规则。第二轮网页默认启用时差筛选，上限为 240 小时。时区不明时默认采用可能时差区间与窗口相交的口径。

## 首轮复现

按 [Earth Engine 认证说明](https://developers.google.com/earth-engine/guides/auth) 完成连接，并准备已注册 Earth Engine 的 Cloud 项目 ID。以下命令使用当前 Python 环境的凭据。两个变量分别替换为实际 Cloud 项目 ID 和已确定的候选影像检索天数。

```powershell
python -B -X utf8 match_landsat.py --project $geeProjectId --search-days $candidateDays --phase diagnostic --batch 1
```

默认每批 25 条，诊断集可运行批次 1 至 8，对照集可运行批次 1 至 40。诊断后可用耗时决定批大小。要在诊断和对照之间改变批大小、检索范围或产品集合，使用单独的 `--output` 目录。用同样的参数重启时，可跳到第一个未完成的批次。每个批次完成后才写入正式目录。默认检索 Landsat 4/5/7/8/9 的 Collection 2 Level-2 Tier 1，可加 `--include-tier2`。时区不明时以保守的 UTC 日期区间检索，确切小时差留空。

可先提取再离线筛选。对照时，两种方案使用同一组像元质量与水体规则。下面用 QA Water 位演示命令。测试 MNDWI 或组合规则时，选 `mndwi`、`and` 或 `or`，并传入明确的 `--min-mndwi`。

```powershell
python -B -X utf8 rescreen.py results/diagnostic/batch_001 results/diagnostic/batch_001/selection_qa_water.parquet --water-rule qa_water
```

## 核对输出

| 批次文件 | 核对内容 |
| --- | --- |
| `observations.parquet` | 观测来源、检索区间、候选影像数量、无候选状态 |
| `candidate_scenes.parquet` | 观测—影像配对、场景和产品标识、获取时刻、时差、原生 CRS 和仿射变换、元数据 |
| `native_pixels.parquet` | 每个配对有 9 行，包括缺失格。保存原生行列、中心坐标、距离、原始 DN、转换后 SR、QA 和 MNDWI |
| `selection.parquet` | 用规则筛选时，每个配对分别写入中心格与 3×3 最近合格格的结果。仅提取时保留空表及字段结构 |

每批自动核对九格数及 Parquet 回读，并在 `run_manifest.json` 记录规模、参数、处理耗时和文件哈希。首批真实影像应抽查岸边、开阔水面和 Landsat 7 缺失格的原生行列、DN、QA，完成后再运行对照批次。

每个阶段跑齐后，运行 `python -B -X utf8 finalize_phase.py diagnostic` 或 `python -B -X utf8 finalize_phase.py comparison`。脚本逐批校验输入和哈希，按阶段合并四张 Parquet 表，并在相同像元上比较 QA Water 和 QA Water 加 MNDWI ≥ 0 两套试验规则。该阈值用于本次对照。运行 `python -B -X utf8 export_results_csv.py` 可生成一份 `results/匹配结果.csv`，同一观测每景一行，无候选影像的观测单独保留一行。合并表和 CSV 都有回读核验。

重抽样运行 `python -B -X utf8 extract_samples.py`。可用 `--output` 输出到独立目录作复现核验。

## 互动分析

浏览器直接打开 `results/匹配规则交互分析.html`，可调整 QA 排除条件、水体规则、MNDWI 阈值和时间窗口，比较中心格和 3×3 最近合格像元。时间条件可按时差区间相交、全区间落入或仅精确时差计算。网页使用已提取的候选影像，可以离线运行。更新两阶段合并表后，运行 `python -B -X utf8 build_rule_explorer.py` 重建网页。
