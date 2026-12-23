# LandsatPair

将淡水实测记录与 Landsat 影像配对，并按影像原生网格提取邻域像元。本仓库保存截至 **2026-12-23** 收集到的当前代码、历史版本、试验脚本和运行说明。此副本仅对云项目标识、机器名、本地绝对路径及生产运行元数据等信息脱敏；来源清单中的字节数和散列对应脱敏后的文件。

当前生产入口是 [`server/LandsatPair/5.0_2019_usgs`](server/LandsatPair/5.0_2019_usgs/)。同目录的 `run_2019.py` 负责年度接续和逐月运行，`landsatpair.py` 提供命令行入口，`extraction/` 保存匹配与提取逻辑。服务器运行状态、具体生产进度及精确巡检时间已脱敏；后续进度以服务器账本为准。

原始实测表、影像目录快照、像元缓存、生产账本及结果仍保留在原服务器，未上传到仓库。**克隆代码不能直接恢复正式生产任务**；需要另行提供原输入、快照、配置与断点。本次整理没有改动或停启服务器上的匹配任务。

## 从哪里开始

| 用途 | 位置 |
| --- | --- |
| 当前 2019 年生产版本 | [5.0_2019_usgs](server/LandsatPair/5.0_2019_usgs/README.md) |
| 2023 年 USGS 版本 | [5.0_2023_usgs](server/LandsatPair/5.0_2023_usgs/README.md) |
| 版本、入口与历史用途 | [版本索引](docs/VERSIONS.md) |
| 新环境配置、输入依赖和验证 | [运行指南](docs/RUNNING.md) |
| 本次收集范围与来源 | [整理说明](docs/COLLECTION.md) |
| 实际验证结果和限制 | [验证记录](docs/VALIDATION.md) |

## 目录组织

```text
server/
  LandsatPair/                         服务器项目内层目录的代码副本
    5.0_2019_usgs/                     当前生产版本
    5.0_2023_usgs/                     2023 年生产版本
    5.0*/                             其他保留的 5.0 版本
    mpc_v3/ ... mpc_v434/              V3、V4 系列历史代码
    mpc_monthly_v1/                    月度提取版本
    mpc_optimization_20261203/         优化基准与当时说明
  landsat_catalog_v1_1_20261205/        目录构建及 V1.2、V1.3 调度代码
experiments/                          本地 GEE、MPC 试跑与输入准备脚本
docs/                                 版本索引、来源清单和验证记录
tools/verify_snapshot.py               来源散列、语法及常见凭据模式检查
```

`server/` 下保留原有相对目录关系，历史代码除信息脱敏外逐字节保存；部分旧脚本仍含当时的服务器路径，应结合对应说明使用。目录名表示发现的版本或运行副本，不能据此认定每个文件都曾投入生产。

## 快速验证

在仓库根目录用 Python 3.13 或兼容环境执行：

```powershell
python -B tools/verify_snapshot.py
```

该命令不执行匹配代码，只检查来源校验值、Python（含内嵌模块）语法、JSON 及常见凭据模式。当前版本的依赖安装、44 项回归测试和入口检查见[运行指南](docs/RUNNING.md)。
