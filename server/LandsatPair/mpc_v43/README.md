# V4.3 第一阶段：MPC 候选匹配 + GEE 本地像元提取
2026-12-04。开发中的候选模块，尚未完成正式双后端调度及统一库写入。旧版 V4.2 完整文件的独立固定哈希副本 v42_base.py（SHA256 a540d5e0771ce7bbb9b4f76a7072ce023ddae2c44142eff98b55f8067026100b）。原版及生产进程未修改。

范围：只使用 MPC 全局候选关系，不做 GEE 独立时空目录检索，不下载整景，不主动重采样，不使用 Drive 或 Cloud Storage 批量导出。GEE 调用 computePixels（指定小窗口原生仿射网格，显式 DN 和 mask），响应为 NumPy 结构化数组。仅保留所需原生行列号与值，本地 SQLite 事务写入独立验证库。旧版科学逻辑保持。当前仅验证用途，canonical_write_authorized 始终为 false；不把未经真实验证的 GEE 数据写入正式稀疏库。

文件：
- gee_worker.py：在现有 .venv_gee（API 1.7.55）运行，单进程固定项目，JSON IPC，不传认证材料，不写数据库，产品ID、波段、CRS/仿射、维度、请求窗口及数组核查。非零 origin 暂拒绝，不能默认同网格。
- gee_local.py：MPC Python 环境下控制 GEE 子进程及并发验证任务，配置热读取、排空切换、禁用、超时关闭、失败停止新任务准入、事务保存及续传。每个验证任务单独启动一个子进程，尚未优化为持久执行池。输出仅允许 mpc_v43 下独立验证 SQLite（专用 application_id，拒绝使用其他数据库）。同一个共享研究工作负载仅一个 active_project；可配置多个项目并手动切换，在合规额度内并发，不在额度不足时自动轮换项目。
- runtime_config.json：默认关闭 GEE，无虚构 ID，无凭据。配置示例 {"gee_enabled":true,"active_project":"YOUR_REAL_PROJECT_ID","projects":[{"project_id":"YOUR_REAL_PROJECT_ID","enabled":true,"workers":4,"endpoint":"highvolume","timeout_seconds":90}]}。将示例 ID 替换为实际获授权项目；多个保存项目可切换。停用 active_project 或 gee_enabled=false 停止新增任务，已领取任务正常结束。配置写入应使用临时文件原子替换。重新开启后再次执行验证命令可继续。项目额度必须遵守官方规则，不以多个非商业项目叠加共享研究任务额度。
- prepare_validation.py：仅只读 MPC 本地历史候选图与 V3.2 像元缓存，生成 validation_jobs.json；真实 LT04/LT05/LE07/LC08/LC09 各2景，120景-波段任务，1080已知值，其中81零值，尚无已知实际掩膜null样本。样本仅本地生成，未发送给 GEE；不包含实测水质值或原始请求ID。
- test_gee_offline.py：模拟响应，实际本地 SQLite 和子进程IPC；DN=0、mask空值、非二值mask/错误网格拒绝、数据不一致检测、热切换、关闭排空、续传及后端失败停止均测试通过。没有进行真实 GEE 网络调用、认证、项目配额或跨平台一致性验证。

下一步在明确授权后用实际认证和项目ID运行独立验证：
python -B -X utf8 -u gee_local.py --jobs validation_jobs.json --output validation/gee_checks.sqlite --execute
运行该命令会将场景ID、目标原生网格及局部窗口请求发送到 Earth Engine，响应在本地，不上传水质观测值。实际 GEE asset ID、版本、掩膜、边缘与 SLC-off 区域需要联网验证。零值与已知掩膜区别必须有真实对照证据。验证库不等于正式结果。

尚未实现：统一 V4.2 全局景队列的 MPC/GEE 生产级任务分配、源证据与检查点的原子合并、正式稀疏库的按波段/像元来源追溯、跨后端补取和独立停启控制的生产集成。后续接入时应保持单一主调度器、独立执行池、唯一本地写入端、已完成任务不重复分配，来源元数据随原子事务提交。当前不声称 V4.3 第一阶段已经完成，也未启动生产匹配。
