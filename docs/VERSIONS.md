# 版本与入口索引

索引依据为收集到的源码、各版本原有说明和 2026-12-23 的只读进程观察。“当前运行”只适用于下表标明的 2019 年版本；其余项目表示保留的历史代码，不代表本次逐一核实过其生产运行记录。

| 版本或阶段 | 位置 | 主要入口与用途 |
| --- | --- | --- |
| 当前 2019 年 USGS 版本 | [5.0_2019_usgs](../server/LandsatPair/5.0_2019_usgs/) | `run_2019.py`、`landsatpair.py`；USGS 版本选择、MPC/GEE 独立调度、月度提取与接续核查 |
| 2023 年 USGS 版本 | [5.0_2023_usgs](../server/LandsatPair/5.0_2023_usgs/) | `run_2023.py`、`landsatpair.py`；2023 年流程，2019 年启动器检查其接续条件 |
| 其他 5.0 副本 | [5.0](../server/LandsatPair/5.0/)、[5.0_2023](../server/LandsatPair/5.0_2023/)、[5.0_2023_independent](../server/LandsatPair/5.0_2023_independent/)、[暂停副本](../server/LandsatPair/5.0_2023_batch_paused_20261212_194852/) | 各自的 `landsatpair.py`；保留对应的目录、提取、GEE 和 legacy 模块 |
| MPC 月度 V1 | [mpc_monthly_v1](../server/LandsatPair/mpc_monthly_v1/) | `landsat_monthly.py`；月度索引、规划、提取、重试、状态和导出 |
| MPC V4.3.4 | [mpc_v434](../server/LandsatPair/mpc_v434/) | `landsat_mpc_v434_complete.py`、`dispatch_v434.py`；同时保留构建脚本、工作进程、原有回归测试与运行参数 |
| MPC V4.3.1–V4.3.3 | [mpc_v431](../server/LandsatPair/mpc_v431/)、[mpc_v432](../server/LandsatPair/mpc_v432/)、[mpc_v433](../server/LandsatPair/mpc_v433/) | 各目录中对应的 `*_complete.py` 与 `dispatch_*.py`；保留基础模块依赖 |
| MPC V4–V4.3 | [mpc_v4](../server/LandsatPair/mpc_v4/)、[mpc_v41](../server/LandsatPair/mpc_v41/)、[mpc_v411](../server/LandsatPair/mpc_v411/)、[mpc_v42](../server/LandsatPair/mpc_v42/)、[mpc_v43](../server/LandsatPair/mpc_v43/) | 各自的 `landsat_mpc_*_complete.py`；全局候选图、稀疏提取、恢复与导出等历史实现 |
| MPC V3、V3.1、V3.2 | [mpc_v3](../server/LandsatPair/mpc_v3/) | 三个对应的 `*_complete.py`；内嵌可读模块的独立包。V3.2 也作为 5.0 的固定 legacy 模块保存 |
| 早期 MPC 与优化版 | [服务器项目根目录](../server/LandsatPair/) | `landsat_mpc_pipeline.py`、`landsat_mpc_scene_reuse.py`、`landsat_mpc_optimized.py`、`landsat_mpc_optimized_io.py`、`landsat_mpc_postprocess.py`；启动器及当时的源码备份也保留 |
| 目录构建 | [目录项目](../server/landsat_catalog_v1_1_20261205/) | `landsat_mpc_catalog.py`、`catalog_snapshot.py`、`geoparquet_inventory.py`；含 V1.2、V1.3 调度副本和 PowerShell 入口 |
| GEE 早期试验 | [gee_matching](../experiments/gee_matching/) | `match_landsat.py`、`extract_samples.py`、`rescreen.py`、批处理、导出与检查脚本；`试跑区` 保留当时布局 |
| MPC 早期试跑 | [mpc_pilot_20261126](../experiments/mpc_pilot_20261126/) | `match_planetary_computer.py`、`landsat_common.py`、`compare_pilot.py`、`check_integrated_pipeline.py` |
| 输入准备 | [input_preparation_20261202](../experiments/input_preparation_20261202/) | 小时表、坐标表准备脚本、旧 GEE 匹配和启动脚本 |
| 性能与复用分析 | [性能基准](../server/LandsatPair/mpc_optimization_20261203/)、[复用估算](../experiments/reuse_estimation/) | `benchmark_mpc.py` 与 `estimate_landsat_reuse_20261126.py` |
| 2023 年核查脚本 | [validation_2023_20261211](../server/LandsatPair/validation_2023_20261211/) | 原生网格、QA、填充值、产品与结果对照脚本；相应结果数据未入库 |

历史脚本中的路径、并发值、查询窗、退出条件和续跑契约按原样保留。不要把旧版参数直接套到当前任务；先阅读对应 README，并在独立输出目录验证。部分版本没有单独的 README，可从源码的命令行解析和相邻版本说明核查入口，不能假定接口完全相同。
