# 当前代码的环境、输入与验证

当前入口在 `server/LandsatPair/5.0_2019_usgs/`。本次只在独立代码副本上检查语法、现有回归测试和命令行帮助，没有在新位置执行正式匹配或更改原服务器任务。

## 安装依赖

本次验证使用 Windows、Python 3.13.12 及已有依赖环境；观察到的服务器生产解释器是 Python 3.15。源码使用 `itertools.batched`，Python 至少需要 3.12。依赖以版本目录的原有 requirements 文件为准，当前未保存完整的跨平台锁文件。

以下命令在仓库根目录执行，安装到独立虚拟环境：

```powershell
python -m venv .venv
$python = (Resolve-Path '.\.venv\Scripts\python.exe').Path
& $python -m pip install -r .\server\LandsatPair\5.0_2019_usgs\requirements.txt
& $python -m pip install -r .\server\LandsatPair\5.0_2019_usgs\gee\requirements.txt
& $python -B .\server\LandsatPair\5.0_2019_usgs\landsatpair.py --version
& $python -B .\server\LandsatPair\5.0_2019_usgs\landsatpair.py --help
```

核心依赖包括 NumPy、PyArrow、Rasterio、Shapely、Requests、PySTAC Client 和 Planetary Computer。GEE 工作进程另外需要 earthengine-api。新环境安装步骤是根据已有依赖文件给出的操作指引，本次未重新联网安装所有包。

## 运行前必须具备的外部内容

| 内容 | 代码中的位置或参数 | 作用 |
| --- | --- | --- |
| 原始实测 Parquet 和源清单 | 默认 `server/LandsatPair/mpc_v434/data_v434/run.json`，可用 `--inputs` 指定 | 源文件路径、行数、散列和原始行身份；源数据未入库 |
| 已封存的影像目录 | 默认 `server/landsat_catalog_v1_1_20261205/catalog_run`，可用 `--catalog` 指定 | 月份、空间范围、产品、资产与原生网格候选信息 |
| 2019 年 USGS 版本索引 | 版本目录下 `runs/usgs_snapshot/` | `version_probes.py` 校验固定快照并选择产品版本 |
| GEE 本地配置及既有认证 | `--gee-config`；年度启动器使用 `config/gee_2019.json` | 项目、并发、接口及工作进程解释器；认证在 Git 之外配置 |
| 正式运行断点与控制文件 | `runs/production_2019/`、`runs/production_2019_control/` | 输入绑定、月度账本、启用状态、锁和进度 |
| 2023 年接续证据 | 相邻 `5.0_2023_usgs/runs/` 内的原有账本与清单 | 年度启动器校验 2023 年完整导出及接续条件 |

这些内容不是代码附件，均未上传。原有目录索引和生产断点与输入、配置、代码摘要相绑定，不能仅通过修改路径或复制空目录恢复。

2019 年的 [gee_2019.example.json](../server/LandsatPair/5.0_2019_usgs/config/gee_2019.example.json) 是新增的配置格式示例，含占位项目名。需要使用者自行填写有权限的项目、核对工作进程解释器并另存为机器专用配置；示例没有认证材料，也不是原生产配置副本。

`landsatpair.py` 支持 `--inputs`、`--catalog`、`--gee-config`、`--output` 等显式路径。保留的 `run_2019.py` 是原服务器年度启动器，包含固定年份、接续条件和控制文件检查，不适合作为没有数据的新环境中的首次试跑入口。原服务器的恢复步骤见其原 README；任何正式恢复前应确认现有进程和锁状态。

## 运行现有回归测试

在仓库根目录设置好 `$python` 后：

```powershell
& $python -B tools/verify_snapshot.py
Push-Location .\server\LandsatPair\5.0_2019_usgs
& $python -B -m unittest discover -s extraction -v
& $python -B -c "import validate_handoff; validate_handoff.simulated()"
Pop-Location
```

提取测试使用临时目录、合成夹具及替代客户端，检查中断恢复、GEE 路由、写入、网络冷却与产品选择等行为。上面的接续测试只调用原脚本中的 `simulated()`，覆盖 9 项临时夹具检查；直接执行完整 `validate_handoff.py` 还会核查原服务器的真实导出，因此不列入无数据副本的验证命令。

这些检查不能证明当前在线资产可读或正式输出已经完整。未重新运行每个历史版本的联网任务。
