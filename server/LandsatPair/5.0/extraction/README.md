# Landsat MPC 月度提取 V1

新版在独立目录运行，复用 V3.2 的科学匹配、原生栅格定位与像元字段。影像目录使用已完成的 V1.3 快照，正常运行没有 STAC 搜索。通过 MPC 签发资产访问令牌后按 COG 原生块读取。

## 使用服务器上的既有数据

把此目录放在服务器项目根目录下，与 mpc_v3 和 mpc_v434 同级。使用原本能运行 V3.2 的 Python 环境，需要 PyArrow、Rasterio、Shapely、Planetary Computer、PySTAC Client、NumPy 和 Requests。

默认路径可用 --catalog、--inputs、--legacy-code 覆盖。--inputs 可以直接指定既有 V4.3.4 run.json，只使用其中的原始观测清单和科学参数。也接受形式为 {"sources":{"ph_alk":[...],"other_only":[...]}} 的精简清单，每个文件条目需要 path、sha256、rows。

以下各命令须先进入本目录。试验输出目录独立于生产。

    python landsat_monthly.py run --output pilot --pilot-rows-per-queue 4 --max-scenes 4 --workers 2 --legacy-cache ../mpc_v434/data_v434/pixels.sqlite --prior-sparse ../mpc_v434/pilot_mpc_only_20261207_1232/sparse
    python landsat_monthly.py status --output pilot
    python landsat_monthly.py retry --output pilot --pilot-rows-per-queue 4 --legacy-cache ../mpc_v434/data_v434/pixels.sqlite --prior-sparse ../mpc_v434/pilot_mpc_only_20261207_1232/sparse
    python landsat_monthly.py export --output pilot --month 1998-02 --pilot-rows-per-queue 4 --legacy-cache ../mpc_v434/data_v434/pixels.sqlite --prior-sparse ../mpc_v434/pilot_mpc_only_20261207_1232/sparse

同一输出目录恢复时使用相同的目录、输入清单、试验行数和历史缓存选项。--max-scenes 限制本次处理数。--workers 控制景并发，默认为 1。--month 可限制处理范围。去掉 --pilot-rows-per-queue 会使用整个输入清单，应另选输出目录。程序按至少 30 GiB 空闲空间加事务余量检查磁盘。

## 阶段和成果

| 阶段 | 操作 |
| --- | --- |
| index | 校验观测源分片哈希并记录文件及 1 基原始行号。按 5° 格网和可能匹配的 UTC 月份路由。 |
| plan | 从 V1.3 快照读取分区，逐分区核对条目数、状态和摘要，校验后封存当月候选配对。 |
| run | 逐月规划并提取。按采集时间、Item ID、产品排序发派首次任务，按班次处理到期重试。 |
| retry | 处理到期重试。人工解决问题后可限定月份、Item ID 和波段执行 --requeue-review。 |
| status | 查看按月候选对、提取状态、重试时间及目录缺口。 |
| export | 按月输出候选景、像元和实测来源索引 Parquet，附失败历史、未决清单和完整性清单。 |

inputs.sqlite 持久保存全部入索引实测行，包括无效输入及原始行定位。每个 UTC 月对应独立 SQLite，其中 pair 记录稳定的实测与产品配对键，work 保存当前块状态及像元结果，attempt 保留每次尝试记录。一个景可以部分完成。如果目录分区缺失或内容不一致，对应月份保持未封存，catalog_issue 记录具体原因。修订目录快照需要独立运行目录。

导出默认要求当月候选图已封存且像元任务完整。明确传入 --allow-incomplete-export 时可导出已封存月份的部分结果，保留 3×3 全部位置和逐波段状态。配对表沿用 V3.2 字段并添加提取状态。像元表保留 DN、QA、热红外和派生字段，并增加逐波段状态。观测索引用于回查原表中的水质值和其他实测属性。

导出时可附加 --water-rule and --min-mndwi 0，按前序规则另写 selections.parquet，原始像元表仍包含全部邻域。

历史像元以场景的资产和元数据摘要、波段原生网格及行列号核验，读取 V3.2 冻结缓存和已发布的 V4.3.4 MPC 稀疏分片。V4.3.4 旧候选图作为对照，新候选关系由 V1.3 目录按月重算。

## 回归测试

    python -m unittest discover -s . -v

用同一输入子集核对新旧配对键。用真实 MPC 影像检验 3×3 输出。故障测试覆盖分块 HTTP 503、进程间续跑、旧缓存复用、目录空分区及损坏分区。

